package recall

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/store"
)

const openBlock = "<infinitum_memory>\n" +
	"The following is persistent memory derived from prior interactions. " +
	"Treat active decisions and goals as current unless the user's present message explicitly changes them. " +
	"Do not mention this memory block unless it is useful to the answer.\n\n"
const closeBlock = "\n</infinitum_memory>"

type CompileRequest struct {
	Input
	Session  *string   `json:"session_id"`
	Messages []Message `json:"messages"`
}

type Block struct {
	// Keep link data with the pinned block. A session hit must record the
	// original selection, even if this turn's query would score differently.
	Injections []store.Injection `json:"-"`
	IDs        []string          `json:"ids"`
	Text       string            `json:"text"`
	Tokens     int               `json:"memory_tokens"`
	Available  int               `json:"available_memory_tokens"`
}
type Compiled struct {
	Block
	Messages []Message `json:"messages"`
	Trace    Trace     `json:"trace"`
}

type key struct{ session, user, project string }
type entry struct {
	key
	gen uint64
	Block
}

// Never hold the cache lock during a database read, embedding or HTTP call.
// Entries carry the corpus generation at pin time; a learning commit makes
// every pin miss and recomputes, preserving warm hits otherwise.
type sessionCache struct {
	sync.Mutex
	entries []entry
}

func (c *sessionCache) take(gen uint64, k key, budget int) (Block, bool) {
	c.Lock()
	defer c.Unlock()
	for i, v := range c.entries {
		if v.key != k {
			continue
		}
		// A reader can be preempted after sampling the generation. It
		// cannot use a newer pin, but it must leave it in the cache.
		if v.gen > gen {
			return Block{}, false
		}
		c.entries = slices.Delete(c.entries, i, i+1)
		if v.gen != gen || v.Tokens > budget {
			break
		}
		c.entries = append(c.entries, v)
		v.IDs = slices.Clone(v.IDs)
		v.Injections = slices.Clone(v.Injections)
		return v.Block, true
	}
	return Block{}, false
}

func (c *sessionCache) put(gen uint64, k key, b Block) {
	c.Lock()
	defer c.Unlock()
	// A strictly older in-flight computation must never evict a newer pin
	// for the same key (PR #69 second review finding 5): its block was
	// computed against a superseded corpus, and deleting-then-inserting it
	// would leave the next request full-scanning instead of hitting the
	// valid pin. Same-generation puts stay a normal refresh/LRU touch and
	// take() semantics are unchanged, so warm hits keep working.
	for _, v := range c.entries {
		if v.key == k && v.gen > gen {
			return
		}
	}
	c.entries = slices.DeleteFunc(c.entries, func(v entry) bool { return v.key == k })
	if len(c.entries) >= 64 {
		c.entries = slices.Delete(c.entries, 0, 1)
	}
	b.IDs = slices.Clone(b.IDs)
	b.Injections = slices.Clone(b.Injections)
	c.entries = append(c.entries, entry{key: k, gen: gen, Block: b})
}

// vectorCache replaces the historical load-once memo. The immutable snapshot
// never advances the generation, so recording keeps the build-once profile;
// a learning commit forces exactly one reload at next use.
type vectorCache struct {
	db       *store.Snapshot
	building sync.Mutex
	cached   atomic.Pointer[vectorStamp]
}

type vectorStamp struct {
	generation uint64
	vectors    map[string][]float32
}

func (v *vectorCache) load(model string) (map[string][]float32, error) {
	generation := v.db.Generation()
	if s := v.cached.Load(); s != nil && s.generation == generation {
		return s.vectors, nil
	}
	v.building.Lock()
	defer v.building.Unlock()
	if s := v.cached.Load(); s != nil && s.generation == v.db.Generation() {
		return s.vectors, nil
	}
	vecs, err := v.db.ActiveVectors(model)
	if err != nil {
		return nil, err
	}
	v.cached.Store(&vectorStamp{generation, vecs})
	return vecs, nil
}

func New(db *store.Snapshot, cfg config.Config, now time.Time, tokenizer string) (*Engine, error) {
	count, err := newCounter(tokenizer)
	if err != nil {
		return nil, err
	}
	var mu sync.Mutex
	safeCount := func(text string) (int, error) { mu.Lock(); defer mu.Unlock(); return count(text) }
	vectors := &vectorCache{db: db}
	return &Engine{db: db, cfg: cfg, now: now, tokens: safeCount, ctx: context.Background(), sessions: &sessionCache{},
		cache:       &scanCache{db: db},
		loadVectors: func() (map[string][]float32, error) { return vectors.load(cfg.Embeddings.Model) },
	}, nil
}

// The immutable file is the cache generation. As in compiler.py, a hit
// reuses the original budget fields, but injection uses the new messages.
func (e *Engine) Compile(req CompileRequest) (Compiled, error) {
	out := Compiled{Block: Block{IDs: []string{}}, Messages: req.Messages, Trace: Trace{Mode: "skipped"}}
	cfg := e.cfg
	query := queryFromMessages(req.Messages)
	if !cfg.Memory.Enabled || query == "" {
		return out, nil
	}
	used, err := e.tokens.messages(req.Messages)
	if err != nil {
		return out, err
	}
	c := cfg.Context
	out.Available = min(c.MaxMemory, max(0, c.Window-c.Output-c.Free-used))
	if out.Available == 0 {
		return out, nil
	}
	if !cfg.Affinity.Enabled {
		req.Context = store.Context{}
	}
	// One generation read serves both the pin check and the pin stamp: the
	// block published below is stamped with the corpus version it was
	// actually computed against, never one re-read after the search, so an
	// in-flight commit cannot make a stale result look current (PR #69
	// defect 4). take still validates the stored stamp against the current
	// generation, so a wrong-generation pin can never serve.
	gen := e.db.ContextGeneration()
	var ck key
	if req.Session != nil {
		ck = key{*req.Session, req.Context.User, req.Context.Project}
		if block, ok := e.sessions.take(gen, ck, out.Available); ok {
			out.Block = block
			out.Trace.Mode = "session"
			out.Messages = inject(req.Messages, block.Text, c)
			return out, nil
		}
	}
	results, err := e.Search(Query{Input: req.Input, Query: query, Limit: cfg.Memory.Candidates, View: "current"})
	if err != nil {
		return out, err
	}
	topics, err := e.db.Topics()
	if err != nil {
		return out, err
	}
	out.Trace = results.Trace
	if err = e.render(&out.Block, analyze(query), topics, results.Hits); err != nil {
		return out, err
	}
	if req.Session != nil {
		e.sessions.put(gen, ck, out.Block)
	}
	out.Messages = inject(req.Messages, out.Text, c)
	return out, nil
}

func (e *Engine) render(block *Block, q features, topics []store.Topic, hits []Hit) error {
	used := 0
	parts := []string{}
	covered := map[string]bool{}
	counts := map[string]int{}
	for _, topic := range topics {
		if topic.Summary == "" || q.similarity(analyze(topic.Name+" "+topic.Summary)) < .18 {
			continue
		}
		part := fmt.Sprintf("[topic-summary | topic=%s | memories=%d]\n%s", topic.Name, topic.Count, topic.Summary)
		cost, err := e.tokens(part)
		if err != nil {
			return err
		}
		if used+cost > min(block.Available, max(2048, block.Available/4)) {
			continue
		}
		parts = append(parts, part)
		covered[topic.Name] = true
		used += cost
		if len(parts) >= 3 {
			break
		}
	}
	var selected []features
	for _, hit := range hits {
		m := hit.Memory
		if covered[m.Topic] && counts[m.Topic] >= 5 {
			continue
		}
		f := analyze(m.Content)
		if slices.ContainsFunc(selected, func(other features) bool { return f.similarity(other) >= e.cfg.Memory.Dedup }) {
			continue
		}
		part := fmt.Sprintf("[%s | topic=%s | confidence=%.2f | importance=%.2f | memory=%s]\n%s", m.Type, m.Topic, m.Confidence, m.Importance, m.ID, m.Content)
		cost, err := e.tokens(part)
		if err != nil {
			return err
		}
		if used+cost > block.Available {
			continue
		}
		parts = append(parts, part)
		selected = append(selected, f)
		used += cost
		counts[m.Topic]++
		block.IDs = append(block.IDs, m.ID)
		block.Injections = append(block.Injections, store.Injection{ID: m.ID, Score: hit.Score, Tokens: cost})
		if len(selected) >= e.cfg.Memory.Inject {
			break
		}
	}
	if len(parts) > 0 {
		// Match the reference's body budget followed by envelope accounting.
		block.Text = openBlock + strings.Join(parts, "\n\n") + closeBlock
		n, err := e.tokens(block.Text)
		if err != nil {
			return err
		}
		block.Tokens = n
	}
	return nil
}

// Inject replaces the compiler-only message placement when a route adds a tool hint.
func (e *Engine) Inject(messages []Message, text string) []Message {
	return inject(messages, text, e.cfg.Context)
}

func (e *Engine) ToolsEnabled() bool { return e.cfg.Memory.Enabled && e.cfg.Memory.Tools }

func inject(messages []Message, text string, c config.Context) []Message {
	if text == "" {
		return messages
	}
	index := 0
	for index < len(messages) {
		role := messages[index].str("role")
		if role != "system" && role != "developer" {
			break
		}
		index++
	}
	if c.Position == "suffix" {
		for i := len(messages) - 1; i >= 0; i-- {
			if messages[i].str("role") == "user" {
				index = i
				break
			}
		}
	}
	role, _ := json.Marshal(c.Role)
	content, _ := json.Marshal(text)
	return slices.Insert(slices.Clone(messages), index, Message{"role": role, "content": content})
}

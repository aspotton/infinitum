package recall

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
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
	IDs       []string `json:"ids"`
	Text      string   `json:"text"`
	Tokens    int      `json:"memory_tokens"`
	Available int      `json:"available_memory_tokens"`
}
type Compiled struct {
	Block
	Messages []Message `json:"messages"`
	Trace    Trace     `json:"trace"`
}

type key struct{ session, user, project string }
type entry struct {
	key
	Block
}

func New(db *store.Snapshot, cfg config.Config, now time.Time, tokenizer string) (*Engine, error) {
	count, err := newCounter(tokenizer)
	if err != nil {
		return nil, err
	}
	return &Engine{db: db, cfg: cfg, now: now, tokens: count}, nil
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
	var ck key
	if req.Session != nil {
		ck = key{*req.Session, req.Context.User, req.Context.Project}
		for i, cached := range e.sessions {
			if cached.key != ck {
				continue
			}
			e.sessions = slices.Delete(e.sessions, i, i+1)
			if cached.Tokens <= out.Available {
				e.sessions = append(e.sessions, cached)
				out.Block = cached.Block
				out.IDs = slices.Clone(cached.IDs)
				out.Trace.Mode = "session"
				out.Messages = inject(req.Messages, out.Text, c)
				return out, nil
			}
			break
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
		cached := out.Block
		cached.IDs = slices.Clone(out.IDs)
		if len(e.sessions) == 64 {
			e.sessions = slices.Delete(e.sessions, 0, 1)
		}
		e.sessions = append(e.sessions, entry{ck, cached})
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

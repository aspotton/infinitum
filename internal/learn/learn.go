// Package learn extracts durable memories from one completed interaction
// and creates genuinely new memories. It is the --learn-new phase of the Go
// worker: the create branch of MemoryLearner in src/infinitum/learning.py,
// with reinforcement, refine, supersession, archival, topic summaries and
// consolidation deliberately out of scope. Operation hints from the model
// are proposals only; every mutation passes the deterministic gates here.
package learn

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/recall"
	"github.com/aspotton/infinitum/internal/store"
)

// Learner is the background extractor. All model and embedding HTTP happens
// before any transaction opens, so a slow learner never holds SQLite, cache
// locks or the foreground response (invariant 5).
type Learner struct {
	engine *recall.Engine
	cfg    config.Config
	db     *store.Snapshot
	http   *http.Client
	now    func() time.Time

	// Per-process outcome counters. Queue counts are the SQL-derived source
	// of truth across restarts; these reset to zero with each process.
	created, empty, invalid, duplicate, unsupported atomic.Uint64
	noModel, noAssistant, emptyFinal, degraded      atomic.Uint64
	episodicSkips, lostClaims                       atomic.Uint64
}

type Counters struct {
	Created, Empty, Invalid, Duplicate, Unsupported uint64
	NoModel, NoAssistant, EmptyFinal, Degraded      uint64
	EpisodicSkips, LostClaims                       uint64
}

func (l *Learner) Counters() Counters {
	return Counters{Created: l.created.Load(), Empty: l.empty.Load(), Invalid: l.invalid.Load(),
		Duplicate: l.duplicate.Load(), Unsupported: l.unsupported.Load(), NoModel: l.noModel.Load(),
		NoAssistant: l.noAssistant.Load(), EmptyFinal: l.emptyFinal.Load(), Degraded: l.degraded.Load(),
		EpisodicSkips: l.episodicSkips.Load(), LostClaims: l.lostClaims.Load()}
}

func (l *Learner) LostClaim() { l.lostClaims.Add(1) }

// New builds a learner with a dedicated retrieval engine. A frozen clock
// pins the per-request engines like the foreground proxy; otherwise search
// freshness tracks the wall clock, as the Python learner does.
func New(db *store.Snapshot, cfg config.Config, now time.Time, client *http.Client) (*Learner, error) {
	if cfg.Learning.BaseURL != "" {
		if err := ValidateBaseURL(cfg.Learning.BaseURL); err != nil {
			return nil, err
		}
	}
	engine, err := recall.New(db, cfg, time.Now().UTC(), "fallback")
	if err != nil {
		return nil, err
	}
	l := &Learner{engine: engine, cfg: cfg, db: db, http: client, now: time.Now}
	if !now.IsZero() {
		l.now = func() time.Time { return now }
		engine.Freeze()
	}
	return l, nil
}

// Result reports the accepted write-set. The worker owns the terminal job
// transition so it stays fenced with the writes in one transaction; an
// empty write-set still ends the job done, never pending.
type Result struct {
	Writes []store.MemoryRow
}

type requestContext struct {
	User, Project, CWD string
	Derived            bool
}

func (r requestContext) store() store.Context {
	return store.Context{User: r.User, Project: r.Project, CWD: r.CWD}
}

func (r requestContext) lines() string {
	var out []string
	for _, pair := range [][2]string{{"user_id=", r.User}, {"project_id=", r.Project}, {"cwd=", r.CWD}} {
		if pair[1] != "" {
			out = append(out, pair[0]+pair[1])
		}
	}
	return strings.Join(out, "\n")
}

func (r requestContext) compact() originContext {
	return originContext{User: r.User, Project: r.Project, CWD: r.CWD, Derived: r.Derived}
}

// Learn follows MemoryLearner.learn. Payload provenance was validated when
// the job published, so the sanitized recorded texts, session, compact
// request context and capped tool results are the only inputs. Injected
// memory blocks never reach here: they are stripped at record time, and the
// unfiltered request.received archive is never consulted.
func (l *Learner) Learn(ctx context.Context, payload []byte) (Result, error) {
	var p struct {
		Model          string   `json:"model"`
		SessionID      string   `json:"session_id"`
		UserText       string   `json:"user_text"`
		AssistantText  string   `json:"assistant_text"`
		ToolResults    string   `json:"tool_results"`
		SourceEventIDs []string `json:"source_event_ids"`
		RequestContext struct {
			UserID    *string `json:"user_id"`
			ProjectID *string `json:"project_id"`
			CWD       *string `json:"cwd"`
			Derived   bool    `json:"project_derived_from_cwd"`
		} `json:"request_context"`
	}
	if err := json.Unmarshal(payload, &p); err != nil {
		return Result{}, errors.New("invalid learn payload")
	}
	model := p.Model
	if l.cfg.Learning.Model != "" {
		model = l.cfg.Learning.Model
	}
	if model == "" {
		l.noModel.Add(1)
		log.Printf("learning request skipped: missing model")
		return Result{}, nil
	}
	if strings.TrimSpace(p.AssistantText) == "" {
		l.noAssistant.Add(1)
		return Result{}, nil
	}
	var session *string
	if p.SessionID != "" {
		session = &p.SessionID
	}
	rc := requestContext{Derived: p.RequestContext.Derived}
	if p.RequestContext.UserID != nil {
		rc.User = *p.RequestContext.UserID
	}
	if p.RequestContext.ProjectID != nil {
		rc.Project = *p.RequestContext.ProjectID
	}
	if p.RequestContext.CWD != nil {
		rc.CWD = *p.RequestContext.CWD
	}
	sources := []string{}
	for _, id := range p.SourceEventIDs {
		if id != "" {
			sources = append(sources, id)
		}
	}

	nearby, err := l.search(ctx, rc, p.UserText+"\n"+p.AssistantText)
	if err != nil {
		return Result{}, err
	}
	// One topic-count snapshot feeds both the prompt's reusable-topic list
	// and canonicalization, so the model is steered onto the slugs the
	// deterministic gate would canonicalize onto.
	topicCounts, err := l.db.TopicCounts()
	if err != nil {
		return Result{}, err
	}
	shown := map[string]bool{}
	for _, hit := range nearby {
		shown[hit.Memory.Topic] = true
	}
	var listed []string
	if l.cfg.Memory.PromptTopics > 0 {
		for _, t := range topicCounts {
			if len(listed) >= l.cfg.Memory.PromptTopics {
				break
			}
			if !shown[t.Topic] {
				listed = append(listed, t.Topic)
			}
		}
	}
	prompt := extractionPrompt(nearby, listed, rc, p.UserText, p.AssistantText, p.ToolResults)

	body, err := l.chatCompletion(ctx, model, prompt)
	if err != nil {
		return Result{}, err
	}
	raw, meta := extractAssistant(body)
	var obj map[string]any
	if strings.TrimSpace(raw) != "" {
		obj = parseJSON(raw)
	} else {
		// Schema-shaped function arguments are another output transport,
		// never an executed call.
		obj = payloadFromToolCalls(meta)
		if obj != nil {
			log.Printf("memory extraction used schema-shaped tool-call arguments")
		} else {
			l.emptyFinal.Add(1)
			log.Printf("memory extraction model returned no usable final content (%s)", responseDiagnostics(body))
			return Result{}, nil
		}
	}
	if obj == nil {
		l.invalid.Add(1)
		return Result{}, nil
	}
	var items []any
	if obj["memories"] != nil {
		items, _ = obj["memories"].([]any)
		if items == nil {
			l.invalid.Add(1)
			return Result{}, nil
		}
	}

	var writes []store.MemoryRow
	for _, item := range items {
		candidate, ok := l.validateCandidate(item, topicCounts)
		if !ok {
			l.empty.Add(1)
			continue
		}
		if candidate.Hint != "new" || candidate.Explicit || candidate.Reinforces != nil || len(candidate.Supersedes) > 0 {
			// Hints are proposals. Corrections, named updates, reinforcements
			// and supersessions never create a row in this milestone.
			l.unsupported.Add(1)
			continue
		}
		dup, err := l.isDuplicate(ctx, rc, candidate, writes)
		if err != nil {
			return Result{}, err
		}
		if dup {
			l.duplicate.Add(1)
			continue
		}
		writes = append(writes, l.buildRow(candidate, sources, session, rc))
	}
	if len(writes) > 0 {
		l.created.Add(uint64(len(writes)))
	}
	return Result{Writes: writes}, nil
}

func (l *Learner) search(ctx context.Context, rc requestContext, text string) ([]recall.Hit, error) {
	result, err := l.engine.ForRequest(ctx, l.embed, nil).Search(recall.Query{
		Input: recall.Input{Context: rc.store()}, Query: text, Limit: 12, View: "all",
	})
	if err != nil {
		return nil, err
	}
	return result.Hits, nil
}

// duplicate is the deterministic compatible-match plus episodic
// duplicate-skip guard from _apply. Because the write-set commits as one
// transaction, candidates already accepted in this same result are compared
// in-memory instead of via the database (cross-retry and competing-worker
// overlap stays gated by the commit fence plus this same search).
func (l *Learner) isDuplicate(ctx context.Context, rc requestContext, c candidate, pending []store.MemoryRow) (bool, error) {
	for _, prior := range pending {
		if prior.Topic == c.Topic && prior.Type == c.Type &&
			recall.LexicalSimilarity(c.Content, prior.Content) >= l.cfg.Memory.Reinforce {
			return true, nil
		}
	}
	matches, err := l.search(ctx, rc, c.Content)
	if err != nil {
		return false, err
	}
	// The compatible-match arm is type-agnostic in the reference: an exact
	// type and topic neighbor above the equivalence thresholds makes a
	// labeled-new candidate a duplicate, never a second row.
	for _, hit := range matches {
		if hit.Memory.Topic != c.Topic || hit.Memory.Type != c.Type {
			continue
		}
		if recall.LexicalSimilarity(c.Content, hit.Memory.Content) >= l.cfg.Memory.Reinforce ||
			hit.Semantic >= l.cfg.Memory.ReinforceSemantic {
			return true, nil
		}
	}
	// The episodic arm additionally skips a near-verbatim still-live twin
	// regardless of topic, with recency deliberately matching the reference
	// retirement window (updated_at or last_accessed_at inside it).
	if c.Type == "episodic" {
		cutoff := l.now().Add(-time.Duration(l.cfg.Memory.EpisodicDays * float64(24*time.Hour)))
		for _, hit := range matches {
			if hit.Memory.Type == "episodic" && recent(hit.Memory, cutoff) &&
				recall.LexicalSimilarity(c.Content, hit.Memory.Content) >= l.cfg.Memory.Dedup {
				l.episodicSkips.Add(1)
				l.incrementMeta("episodic_skips_total")
				return true, nil
			}
		}
	}
	return false, nil
}

// recent mirrors the reference retirement check: a memory counts as recent
// when either valid timestamp meets the cutoff. Missing (SQL NULL), empty and
// unparsable values are three independent not-recent cases; last_accessed_at
// is *string and must never be dereferenced unguarded (PR #69 defect 1).
func recent(m store.Memory, cutoff time.Time) bool {
	for _, value := range []*string{&m.Updated, m.Accessed} {
		if value == nil || *value == "" {
			continue
		}
		if t, ok := parseISO(*value); ok && !t.Before(cutoff) {
			return true
		}
	}
	return false
}

func (l *Learner) incrementMeta(key string) {
	if err := l.db.IncrementLearnerMeta(context.WithoutCancel(context.Background()), key); err != nil {
		log.Printf("learning diagnostic counter unavailable")
	}
}

// buildRow finalizes one accepted candidate. A failed, absent or malformed
// embedding leaves a usable lexical memory with a degradation counter; the
// row is never recreated to retry an embedding.
func (l *Learner) buildRow(c candidate, sources []string, session *string, rc requestContext) store.MemoryRow {
	row := store.MemoryRow{
		Type: c.Type, Topic: c.Topic, Content: c.Content,
		Meta: memoryMeta(c.Reason, rc.compact()), Importance: c.Importance,
		Confidence: c.Confidence, From: c.From, Until: c.Until,
		Sources: slices.Clip(sources), Session: session,
	}
	if l.cfg.Embeddings.Enabled {
		if vector := l.embed(c.Content); allFinite(vector) {
			row.Vector = vector
			row.VectorModel = l.cfg.Embeddings.Model
		} else {
			l.degraded.Add(1)
		}
	}
	return row
}

// canonicalTopic mirrors MemoryLearner._canonical_topic: floor-matched
// existing topics take their representative by active count DESC, earliest
// created ASC, then topic ASC; a candidate matching nothing keeps its slug.
func canonicalTopic(topic string, counts []store.TopicCount, floor float64) string {
	var best *store.TopicCount
	for i, t := range counts {
		if recall.TopicSlugSimilarity(topic, t.Topic) < floor {
			continue
		}
		if best == nil || t.Count > best.Count ||
			(t.Count == best.Count && (t.Earliest < best.Earliest ||
				(t.Earliest == best.Earliest && t.Topic < best.Topic))) {
			best = &counts[i]
		}
	}
	if best != nil {
		return best.Topic
	}
	return topic
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func allFinite(vector []float32) bool {
	if len(vector) == 0 {
		return false
	}
	for _, x := range vector {
		if !finite(x) {
			return false
		}
	}
	return true
}

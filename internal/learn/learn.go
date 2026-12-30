// Package learn derives proposals from recorded turns. The default learning
// mode only creates memories. Evolution separately gates every proposed edit.
package learn

import (
	"context"
	"database/sql"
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

	// gate, when set by a test, runs after this Learn call has finished all
	// decide-time duplicate checks and before it returns, giving the
	// true-overlap regression a deterministic interleaving point. Product
	// code never sets it.
	gate func()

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

// Created counts memories the worker actually committed. The counter moves
// at the commit site, never at proposal acceptance, so /status can never
// report a rolled-back or superseded write as created (PR #69 defect 8).
func (l *Learner) Created(n int) { l.created.Add(uint64(n)) }

// New builds a learner with a dedicated retrieval engine. A frozen clock
// pins the per-request engines like the foreground proxy; otherwise search
// freshness tracks the wall clock, as the Python learner does. The supplied
// instant must reach recall.New itself: initializing the engine from wall
// time and only freezing it afterwards let a pinned learner's recency and
// freshness scoring drift from its own l.now (PR #69 second review finding
// 4). Worker lease/stamp clocks are deliberately unaffected.
func New(db *store.Snapshot, cfg config.Config, now time.Time, client *http.Client, tokenizer string) (*Learner, error) {
	if cfg.Learning.BaseURL != "" {
		if err := ValidateBaseURL(cfg.Learning.BaseURL); err != nil {
			return nil, err
		}
	}
	instant := now
	if instant.IsZero() {
		instant = time.Now().UTC()
	}
	engine, err := recall.New(db, cfg, instant.UTC(), tokenizer)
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
// empty write-set still ends the job done, never pending. Generation is the
// corpus version the duplicate decisions were made against: if it advanced
// before commit, the worker's fenced commit re-runs the content duplicate
// guards against fresh state (PR #69 defect 2).
type Result struct {
	Writes     []store.MemoryRow
	Generation uint64
	// Evolution reuses the extraction across optimistic commit retries.
	Evolution func(context.Context) (store.EvolutionPlan, error)
}

type requestContext struct {
	User, Project, CWD string
	Derived            bool
}

// ErrProvenance marks a durable learn payload whose evidence does not hold
// up against the recorded events (PR #69 defect 3). It is data corruption,
// not a transport failure: the worker ends the job terminal with a fixed,
// content-free reason instead of entering a retry loop, and never
// reconstructs the payload from the events.
var ErrProvenance = errors.New("learn payload provenance failed")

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

// learnPayload is one durable learn_interaction payload as prepare wrote
// it. On a restored store the payload is untrusted data: every field is
// checked against the recorded events before anything is asked or written.
type learnPayload struct {
	Model          string   `json:"model"`
	RequestID      string   `json:"request_id"`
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

func (p learnPayload) context() requestContext {
	return requestContext{User: deref(p.RequestContext.UserID), Project: deref(p.RequestContext.ProjectID),
		CWD: deref(p.RequestContext.CWD), Derived: p.RequestContext.Derived}
}

// Learn follows MemoryLearner.learn. Every payload field — texts, session,
// model, compact request context and tool results — is validated against
// the authoritative events/requests rows through the shared evidence
// projection before the first outbound call, so injected memory blocks
// never reach here: they are stripped at record time, and the unfiltered
// request.received archive is read only for this check, never prompted.
func (l *Learner) Learn(ctx context.Context, payload []byte) (Result, error) {
	return l.LearnEnrolled(ctx, payload, "")
}

// LearnEnrolled also checks the request bound to the original evolution
// enrollment. Swapping two otherwise authentic payloads is not a valid replay.
func (l *Learner) LearnEnrolled(ctx context.Context, payload []byte, request string) (Result, error) {
	var p learnPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return Result{}, errors.New("invalid learn payload")
	}
	if l.cfg.Learning.Evolve && (request == "" || request != p.RequestID || len(p.SourceEventIDs) != 2) {
		return Result{}, ErrProvenance
	}
	sources := []string{}
	for _, id := range p.SourceEventIDs {
		if id != "" {
			sources = append(sources, id)
		}
	}
	// The corpus version is captured before the first corpus read, so a
	// commit that lands during this decision (search, model HTTP, embedding)
	// is what the commit-time guard will notice and re-evaluate (defect 2).
	decided := l.db.Generation()
	// Fail closed on any evidence that does not hold up against the
	// authoritative events/requests rows, on every path including after a
	// restart-requeue, and before any outbound model or embedding call so a
	// static malformed row never self-heals via retry (PR #69 defect 3).
	// Model fallback selection deliberately runs only after this gate: a
	// payload-supplied model is validated against the recorded request
	// archive first, and the configured learning.model override is applied
	// separately on top of an already-authentic projection (second review
	// finding 3).
	proj, err := l.validateProvenance(ctx, p, sources)
	if err != nil {
		return Result{}, err
	}
	model := proj.Model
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
	rc := proj.Context

	limit := nearbyLimit
	if l.cfg.Learning.TopicSelection == "relevance" {
		limit = selectionLimit(l.cfg.Memory)
	}
	hits, err := l.searchLimit(ctx, rc, p.UserText+"\n"+p.AssistantText, limit)
	if err != nil {
		return Result{}, err
	}
	nearby := hits[:min(len(hits), nearbyLimit)]

	// The list steers the prompt only. Deterministic application always
	// checks the complete active inventory, even when suggestions are off.
	topicCounts, err := l.db.TopicCounts()
	if err != nil {
		return Result{}, err
	}
	listed := frequencyNames(topicCounts, nearby, l.cfg.Memory.PromptTopics)
	render := func(names []string) string {
		return extractionPrompt(nearby, names, rc, p.UserText, p.AssistantText, p.ToolResults)
	}
	if l.cfg.Learning.TopicSelection == "relevance" {
		ranked := rankedNames(l.cfg.Memory, topicCounts, hits, p.UserText, listed)
		listed = fitNames(l.engine, render, listed, ranked)
	}
	prompt := render(listed)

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

	if l.cfg.Learning.Evolve {
		return l.evolutionResult(p.RequestID, model, items, topicCounts, nearby, rc, sources, session), nil
	}
	var writes []store.MemoryRow
	for _, item := range items {
		if err := ctx.Err(); err != nil {
			// Cancellation stops further work immediately; the claim stays
			// running for the existing startup requeue to recover.
			return Result{}, err
		}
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
		writes = append(writes, l.buildRow(ctx, candidate, sources, session, rc))
	}
	if err := ctx.Err(); err != nil {
		// A cancel that raced the last embedding still ends the call as
		// cancelled: nothing is committed under a dead claim.
		return Result{}, err
	}
	// Created counts committed rows, not accepted proposals: the worker
	// increments it after the fenced commit succeeds (PR #69 defect 8).
	if l.gate != nil {
		l.gate()
	}
	return Result{Writes: writes, Generation: decided}, nil
}

// validateProvenance checks a durable payload against the recorded events
// and requests rows (PR #69 defect 3, hardened by the second review's
// finding 3). The published payload is written by prepare through the same
// shared projection, so this is the recovery and integrity gate for a store
// whose rows were copied, restored or crafted — not a reconstruction step:
// mismatches are rejected, never repaired, with zero outbound calls and
// zero derived rows. The source set must resolve to exactly one
// message.user plus one message.assistant of the cited request: a
// request.received archive or any other event type appended to the list
// fails closed, and the payload's model, request-context triple, derived
// flag and tool results must equal what the projection derives from the
// recorded turn. Every rule fails closed with ErrProvenance before any HTTP
// leaves the process, and ownership itself continues to come only from the
// namespaced meta join at claim time, never from timestamps, IDs, status or
// shape.
func (l *Learner) validateProvenance(ctx context.Context, p learnPayload, sources []string) (Projection, error) {
	if p.RequestID == "" || len(sources) != 2 {
		return Projection{}, ErrProvenance // the terminal pair is the whole evidence set
	}
	seen := make(map[string]bool, len(sources))
	for _, id := range sources {
		if seen[id] {
			return Projection{}, ErrProvenance // a source id listed twice is not a distinct evidence set
		}
		seen[id] = true
	}
	events, err := l.db.EventsByIDs(ctx, sources)
	if err != nil {
		return Projection{}, err
	}
	if len(events) != len(sources) {
		return Projection{}, ErrProvenance // a referenced event does not exist
	}
	users, assistants, user, answer := 0, 0, store.Event{}, store.Event{}
	for _, e := range events {
		if e.RequestID == nil || *e.RequestID != p.RequestID || e.SessionID != p.SessionID {
			return Projection{}, ErrProvenance // evidence spans requests or sessions
		}
		switch e.Type {
		case "message.user":
			users++
			user = e
			if e.Content != p.UserText {
				return Projection{}, ErrProvenance // payload text differs from the sanitized record
			}
		case "message.assistant":
			assistants++
			answer = e
			if e.Content != p.AssistantText {
				return Projection{}, ErrProvenance
			}
		default:
			// request.received or anything else is not citable evidence
			// (second review finding 3): the unfiltered archive stays out
			// of every source-linked memory.
			return Projection{}, ErrProvenance
		}
	}
	if users != 1 || assistants != 1 {
		return Projection{}, ErrProvenance // the user and terminal assistant events must be present exactly once
	}
	recorded, terminal, exists, err := l.db.RequestEvidence(ctx, p.RequestID)
	if err != nil {
		return Projection{}, err
	}
	if !exists || recorded != p.SessionID || terminal != answer.ID {
		return Projection{}, ErrProvenance // the shared request is missing or its terminal answer was not cited
	}
	received, err := l.db.RequestReceived(ctx, p.RequestID)
	if err != nil {
		return Projection{}, err
	}
	if len(received) != 1 {
		return Projection{}, ErrProvenance // one recorded turn has exactly one request archive
	}
	proj, err := ProjectEvidence(p.RequestID, TurnEvidence{Received: received[0], User: user, Answer: answer})
	if err != nil {
		return Projection{}, ErrProvenance
	}
	if p.SessionID != proj.SessionID || p.Model != proj.Model ||
		p.ToolResults != proj.ToolResults || p.context() != proj.Context {
		return Projection{}, ErrProvenance // a payload field drifted from the authoritative turn
	}
	return proj, nil
}

// lexicalDuplicate is shared by pending, stored and commit-time checks.
// Keep the conflict veto after the threshold on the transaction path.
func lexicalDuplicate(a, b string, floor float64) bool {
	return recall.LexicalSimilarity(a, b) >= floor && !factsConflict(a, b)
}

// CommitGuard is the commit-boundary arm of the duplicate guards: it re-runs
// exactly the decide-time content rules - the same recent() and the same
// lexical thresholds over ConflictingActive's loaded rows, so decide-time and
// commit-time duplicate semantics cannot drift (PR #69 defect 2). The
// semantic-score arm needs an embedding call and is deliberately absent: no
// model or embedding HTTP happens inside a transaction. The residual window
// for a pure-paraphrase semantic duplicate is documented in docs/GO_PORT.md.
func (l *Learner) CommitGuard() store.CommitGuard {
	cutoff := l.now().Add(-time.Duration(l.cfg.Memory.EpisodicDays * float64(24*time.Hour)))
	reinforce, dedup := l.cfg.Memory.Reinforce, l.cfg.Memory.Dedup
	return func(ctx context.Context, tx *sql.Tx, row store.MemoryRow) (bool, error) {
		active, err := store.ConflictingActive(ctx, tx, row.Type, row.Topic)
		if err != nil {
			return false, err
		}
		for _, m := range active {
			if m.Type == row.Type && m.Topic == row.Topic &&
				lexicalDuplicate(row.Content, m.Content, reinforce) {
				return true, nil
			}
			if row.Type == "episodic" && m.Type == "episodic" && recent(m, cutoff) &&
				lexicalDuplicate(row.Content, m.Content, dedup) {
				return true, nil
			}
		}
		return false, nil
	}
}

// Duplicates records rows the commit-time revalidation skipped as active
// duplicates: they are counted exactly like decide-time duplicates.
func (l *Learner) Duplicates(n int) { l.duplicate.Add(uint64(n)) }

func (l *Learner) search(ctx context.Context, rc requestContext, text string) ([]recall.Hit, error) {
	return l.searchLimit(ctx, rc, text, nearbyLimit)
}

func (l *Learner) searchLimit(ctx context.Context, rc requestContext, text string, limit int) ([]recall.Hit, error) {
	// The embedding callback stays the recall.Engine contract func(string)
	// []float32; context threading lives in this closure so cancellation and
	// shutdown reach the search embeds without widening the engine surface
	// (PR #69 defect 5).
	result, err := l.engine.ForRequest(ctx, func(text string) []float32 {
		return l.Embed(ctx, text)
	}, nil).Search(recall.Query{
		Input: recall.Input{Context: rc.store()}, Query: text, Limit: limit, View: "all",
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
			lexicalDuplicate(c.Content, prior.Content, l.cfg.Memory.Reinforce) {
			return true, nil
		}
	}
	// The episodic retention rule applies to pending siblings exactly as it
	// does to persisted rows, across topics (PR #69 second review finding
	// 2): one extraction returning the same near-verbatim episode under two
	// slugs must create one row, not two. A pending sibling is trivially
	// recent — its updated_at is this same write-set's commit stamp — so
	// recency needs no timestamp parse, and the skip counts exactly what
	// the database arm would have counted on a split-across-turns twin.
	if c.Type == "episodic" {
		for _, prior := range pending {
			if prior.Type == "episodic" &&
				lexicalDuplicate(c.Content, prior.Content, l.cfg.Memory.Dedup) {
				l.episodicSkips.Add(1)
				l.incrementMeta("episodic_skips_total")
				return true, nil
			}
		}
	}
	matches, err := l.search(ctx, rc, c.Content)
	if err != nil {
		return false, err
	}
	// After a conflicting match, accept only a verbatim repeat. A weaker
	// semantic match must not suppress the new fact instead.
	vetoed := false
	for _, hit := range matches {
		if hit.Memory.Topic != c.Topic || hit.Memory.Type != c.Type {
			continue
		}
		if vetoed && c.Content != hit.Memory.Content {
			continue
		}
		if recall.LexicalSimilarity(c.Content, hit.Memory.Content) >= l.cfg.Memory.Reinforce ||
			hit.Semantic >= l.cfg.Memory.ReinforceSemantic {
			if !factsConflict(c.Content, hit.Memory.Content) {
				return true, nil
			}
			vetoed = true
		}
	}
	// The episodic arm additionally skips a near-verbatim still-live twin
	// regardless of topic, with recency deliberately matching the reference
	// retirement window (updated_at or last_accessed_at inside it).
	if c.Type == "episodic" {
		cutoff := l.now().Add(-time.Duration(l.cfg.Memory.EpisodicDays * float64(24*time.Hour)))
		for _, hit := range matches {
			if hit.Memory.Type == "episodic" && recent(hit.Memory, cutoff) &&
				lexicalDuplicate(c.Content, hit.Memory.Content, l.cfg.Memory.Dedup) {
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
// row is never recreated to retry an embedding. A vector whose dimension no
// active memory of the configured embedding model carries is a mismatch, not
// a fresh coverage start — same gate the foreground applies (PR #69 defect 6).
func (l *Learner) buildRow(ctx context.Context, c candidate, sources []string, session *string, rc requestContext) store.MemoryRow {
	return l.embedRow(ctx, baseRow(c, sources, session, rc))
}

func baseRow(c candidate, sources []string, session *string, rc requestContext) store.MemoryRow {
	return store.MemoryRow{
		Type: c.Type, Topic: c.Topic, Content: c.Content,
		Meta: memoryMeta(c.Reason, rc.compact()), Importance: c.Importance,
		Confidence: c.Confidence, From: c.From, Until: c.Until,
		Sources: slices.Clip(sources), Session: session,
	}
}

func (l *Learner) embedRow(ctx context.Context, row store.MemoryRow) store.MemoryRow {
	if l.cfg.Embeddings.Enabled {
		vector := l.Embed(ctx, row.Content)
		switch {
		case ctx.Err() != nil:
			// A cancellation is not an embedding outage: it never counts as
			// degradation, and the claim recovers via the startup requeue.
		case allFinite(vector) && l.dimensionAccepted(vector):
			row.Vector = vector
			row.VectorModel = l.cfg.Embeddings.Model
		default:
			l.degraded.Add(1)
		}
	}
	return row
}

// dimensionAccepted mirrors the foreground dimension gate best-effort: no
// active vectors of the model means first coverage, and a failed coverage
// read never blocks a create.
func (l *Learner) dimensionAccepted(vector []float32) bool {
	dims, err := l.db.ActiveEmbeddingDimensions(l.cfg.Embeddings.Model)
	if err != nil || len(dims) == 0 {
		return true
	}
	return dims[len(vector)] != 0
}

// canonicalTopic retains the reference ordering. Eligible floor-matched
// existing topics take their representative by active count DESC, earliest
// created ASC, then topic ASC; a candidate matching nothing keeps its slug.
func canonicalTopic(topic string, counts []store.TopicCount, floor float64) string {
	var best *store.TopicCount
	for i, t := range counts {
		if !recall.CompareTopicSlugs(topic, t.Topic).Matches(floor) {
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

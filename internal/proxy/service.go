// Package proxy serves chat completions against a fixed memory corpus.
// A dedicated recorder can optionally queue learning inputs in the background.
package proxy

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/jobs"
	"github.com/aspotton/infinitum/internal/learn"
	"github.com/aspotton/infinitum/internal/recall"
	"github.com/aspotton/infinitum/internal/store"
)

const maxBody = 64 << 20

type object = map[string]json.RawMessage
type fields = map[string]any

type Server struct {
	mcpStatus                                  fields
	admin                                      *store.Admin
	jobs                                       *jobs.Pool
	jobSequence                                atomic.Uint64
	skipOff, skipSubsession                    atomic.Uint64
	skipStream, skipNoMessage                  atomic.Uint64
	learning                                   bool
	dimensions                                 *dimensionCache
	cfg                                        config.Config
	db                                         *store.Snapshot
	base                                       *recall.Engine
	http                                       *http.Client
	mux                                        *http.ServeMux
	timings                                    bool
	tokenizer, version                         string
	fixed                                      *time.Time
	chatSequence, probeSequence                atomic.Uint64
	eventSequence, sessionSequence             atomic.Uint64
	recorded, answers, recordFailures          atomic.Uint64
	recordedEvents, recordedLinks              atomic.Uint64
	testIDs                                    bool
	active                                     atomic.Int64
	completed, scans, fallbacks, embedFailures atomic.Uint64
}

func validate(base string, seconds float64) error {
	u, err := url.Parse(base)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https") {
		return errors.New("expected an HTTP(S) base URL without credentials, query or fragment")
	}
	if !(seconds > 0 && seconds <= 86400) {
		return errors.New("invalid timeout_seconds")
	}
	return nil
}

// ValidateSettings checks provider settings without opening a database.
func ValidateSettings(cfg config.Config) error {
	if err := validate(cfg.Upstream.BaseURL, cfg.Upstream.Timeout); err != nil {
		return fmt.Errorf("upstream: %w", err)
	}
	if cfg.Embeddings.Enabled {
		if err := validate(cfg.Embeddings.BaseURL, cfg.Embeddings.Timeout); err != nil {
			return fmt.Errorf("embeddings: %w", err)
		}
		if cfg.Embeddings.MaxInput < 0 || cfg.Embeddings.Model == "" {
			return errors.New("invalid embedding model or input limit")
		}
	}
	if cfg.Memory.StreamReasoning != "live" && cfg.Memory.StreamReasoning != "buffered" {
		return errors.New("invalid stream_reasoning")
	}
	return nil
}

// New builds the chat proxy. A non-zero now pins the retrieval clock
// and response timestamps. Deterministic IDs require a pinned clock.
func New(db *store.Snapshot, cfg config.Config, tokenizer, version string, timings bool, now time.Time, testIDs bool) (*Server, error) {
	if testIDs && now.IsZero() {
		return nil, errors.New("test IDs require a non-zero frozen clock")
	}
	if err := ValidateSettings(cfg); err != nil {
		return nil, err
	}
	clock := now
	if clock.IsZero() {
		clock = time.Now()
	} else {
		clock = clock.UTC()
	}
	base, err := recall.New(db, cfg, clock, tokenizer)
	if err != nil {
		return nil, err
	}
	pin := &clock
	if now.IsZero() {
		pin = nil
	} else {
		base.Freeze()
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	s := &Server{db: db, cfg: cfg, base: base, timings: timings, tokenizer: tokenizer, version: version,
		fixed: pin, testIDs: testIDs,
		http: &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		mux:  http.NewServeMux()}
	if cfg.Embeddings.Enabled {
		dims, err := db.ActiveEmbeddingDimensions(cfg.Embeddings.Model)
		if err != nil {
			return nil, fmt.Errorf("embedding coverage check: %w", err)
		}
		s.dimensions = &dimensionCache{db: db, model: cfg.Embeddings.Model}
		s.dimensions.cached.Store(&dimensionStamp{db.Generation(), dims})
	}
	s.mux.HandleFunc("GET /health", s.health)
	s.mux.HandleFunc("GET /status", s.health)
	s.mux.HandleFunc("GET /memory", s.list)
	s.mux.HandleFunc("GET /topics", s.list)
	s.mux.HandleFunc("GET /events", s.list)
	s.mux.HandleFunc("GET /request-context", s.requestContext)
	s.mux.HandleFunc("GET /memory/{id}", s.memory)
	s.mux.HandleFunc("POST /memory/search", s.search)
	s.mux.HandleFunc("GET /v1/models", s.models)
	s.mux.HandleFunc("POST /v1/chat/completions", s.completion)
	return s, nil
}

// StartJobs runs after binding the listener and before accepting requests.
// With learning enabled, the same worker pool consumes Go-enrolled
// learn_interaction jobs after preparation; a second service never exists.
func (s *Server) StartJobs(ctx context.Context, n int, learning bool) error {
	if s.jobs != nil {
		return errors.New("workers already running")
	}
	var learner *learn.Learner
	if learning {
		now := time.Time{}
		if s.fixed != nil {
			now = *s.fixed
		}
		var err error
		if learner, err = learn.New(s.db, s.cfg, now, s.http, s.tokenizer); err != nil {
			return err
		}
	}
	pool, err := jobs.Start(ctx, s.db, s.cfg, n, s.fixed, func() bool { return s.active.Load() > 0 }, learner)
	if err != nil {
		return err
	}
	s.jobs, s.learning = pool, learning
	return nil
}

func (s *Server) StopClaiming() {
	if s.jobs != nil {
		s.jobs.StopClaiming()
	}
}

func (s *Server) Close() {
	if s.jobs != nil {
		s.jobs.Close()
	}
	s.http.CloseIdleConnections()
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	mode := "snapshot"
	if s.db.Recording() {
		mode = "record"
	}
	w.Header().Set("X-Infinitum-Mode", mode)
	if s.admin == nil && (r.Method == "POST" || r.Method == "DELETE" || r.Method == "PATCH" || r.Method == "PUT") {
		if r.URL.Path == "/memory" || strings.HasPrefix(r.URL.Path, "/memory/") && r.URL.Path != "/memory/search" {
			problem(w, 405, "memory management is read-only")
			return
		}
	}
	s.mux.ServeHTTP(w, r)
}

// writeJSON marshals to a buffer before committing status and headers, so
// an unencodable value can never surface as an empty 200 with a discarded
// Encode error after WriteHeader (PR #69 second review finding 1, research
// claim r4; defense in depth behind the score-assembly finiteness gate). The
// fallback body is content-free: nothing about the failed value leaks.
func writeJSON(w http.ResponseWriter, status int, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		data = []byte(`{"error":{"message":"response encoding failed","type":"infinitum_error"}}`)
		status = http.StatusInternalServerError
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

func problem(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, fields{"error": fields{"message": msg, "type": "infinitum_error"}})
}

func readJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	var large *http.MaxBytesError
	switch {
	case errors.As(err, &large):
		problem(w, 413, "request exceeds 64 MiB")
	case err != nil || json.Unmarshal(data, v) != nil:
		problem(w, 400, "invalid JSON request")
	default:
		return true
	}
	return false
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	h := fields{"status": "ok", "version": s.version, "runtime": "go", "read_only": !s.db.Recording(), "recording_enabled": s.db.Recording(), "learning_enabled": s.learning, "fts_enabled": s.db.FTS,
		"embeddings_enabled": s.cfg.Embeddings.Enabled, "tokenizer": s.tokenizer}
	h["active_requests"] = s.active.Load()
	h["memory_enabled"] = s.cfg.Memory.Enabled
	h["admin_writes_enabled"] = s.admin != nil
	h["mcp_enabled"] = s.mcpStatus != nil
	if s.mcpStatus != nil && r.URL.Path == "/status" {
		h["mcp"] = s.mcpStatus
	}
	if r.URL.Path == "/status" {
		h["topic_selection"] = s.cfg.Learning.TopicSelection
		now := s.stamp()
		stats, counts, skips, err := s.db.Statistics(r.Context(), now)
		if err != nil {
			problem(w, 500, "snapshot query failed")
			return
		}
		h["active_memories"] = stats.Total
		h["store"] = stats
		h["skips"] = fields{"episodic_total": skips}
		week, err := s.db.ConsolidationWeek(r.Context(), now)
		if err != nil {
			problem(w, 500, "consolidation status unavailable")
			return
		}
		h["consolidation_7d"] = week
		if s.cfg.Embeddings.Enabled {
			h["active_vectors_by_dimension"] = s.activeDimensions()
		}
		h["jobs_enabled"] = s.jobs != nil
		if s.jobs != nil {
			stats, err := s.jobs.Status(r.Context())
			if err != nil {
				problem(w, 500, "job status unavailable")
				return
			}
			for k, v := range stats {
				counts[k] = v
			}
		}
		h["jobs"] = counts
		h["finished_requests"] = s.completed.Load()
		h["full_scans"] = s.scans.Load()
		h["retrieval_fallbacks"] = s.fallbacks.Load()
		h["embedding_failures"] = s.embedFailures.Load()
		if s.db.Recording() {
			h["recorded_requests"] = s.recorded.Load()
			h["recorded_assistant_events"] = s.answers.Load()
			h["recorded_events"] = s.recordedEvents.Load()
			h["recorded_injections"] = s.recordedLinks.Load()
			h["recording_failures"] = s.recordFailures.Load()
			if s.jobs != nil {
				// Mutually exclusive per chat: exactly one reason wins by
				// precedence. Per-process counters, zero on restart.
				if s.cfg.Learning.Evolve {
					h["evolution_enabled"] = true
					h["topic_summaries_enabled"] = s.cfg.Learning.Summary.Run
					h["maintenance_enabled"] = s.cfg.Learning.Maintenance
					h["consolidation_enabled"] = s.cfg.Learning.Consolidation.Run
				}
				h["learning_skips"] = map[string]uint64{
					"learning_off": s.skipOff.Load(), "subsession_suppressed": s.skipSubsession.Load(),
					"stream_incomplete": s.skipStream.Load(), "no_terminal_message": s.skipNoMessage.Load(),
				}
			}
		}
	}
	writeJSON(w, 200, h)
}

func (s *Server) memory(w http.ResponseWriter, r *http.Request) {
	m, err := s.db.Detail(r.PathValue("id"))
	if errors.Is(err, sql.ErrNoRows) {
		writeJSON(w, 404, fields{"detail": "memory not found"})
		return
	}
	if err != nil {
		problem(w, 500, "snapshot query failed")
		return
	}
	writeJSON(w, 200, m)
}

func (s *Server) search(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Query *string `json:"query"`
		Limit int     `json:"limit"`
		View  string  `json:"temporal_view"`
		AsOf  string  `json:"as_of"`
	}
	req.Limit, req.View = 20, "current"
	if !readJSON(w, r, &req) {
		return
	}
	if req.Query == nil || req.Limit < 1 || req.Limit > 200 {
		problem(w, 400, "query and limit 1-200 required")
		return
	}
	t := s.start(w, r)
	defer t.end()
	result, err := t.engine.Search(recall.Query{Input: recall.Input{Context: t.identity}, Query: *req.Query, Limit: req.Limit, View: req.View, AsOf: req.AsOf})
	if err != nil {
		if strings.Contains(err.Error(), "as_of") || strings.Contains(err.Error(), "temporal_view") {
			problem(w, 400, "invalid temporal_view or as_of")
			return
		}
		problem(w, 500, "memory search failed")
		return
	}
	t.debugHeaders(w.Header())
	writeJSON(w, 200, result.Hits)
}

type turn struct {
	preparation *store.InteractionJob
	skipReason  string
	ordinal     uint64
	*Server
	r                                                  *http.Request
	engine                                             *recall.Engine
	identity                                           store.Context
	derived, debug                                     bool
	id                                                 string
	startTime                                          time.Time
	embedding, retrieval, compile, upstream, firstByte time.Duration
	trace                                              recall.Trace
	embedState                                         string
	rounds, rejected                                   int
	injected                                           []string
	client                                             map[string]bool
	guard                                              bool
	results                                            []string
	streamStarted, chatTracked, jobStaged              bool
	streamWanted                                       bool
}

func (s *Server) start(w http.ResponseWriter, r *http.Request) *turn {
	t := s.begin(r)
	w.Header().Set("X-Infinitum-Request-Id", t.id)
	return t
}

func (s *Server) begin(r *http.Request) *turn {
	s.active.Add(1)
	user, derived := resolve(r.Header, s.cfg.Affinity)
	debug := strings.ToLower(strings.TrimSpace(r.Header.Get("X-Infinitum-Debug")))
	id, ordinal := s.mintID(r.URL.Path)
	t := &turn{
		Server: s, r: r, identity: user, derived: derived,
		id: id, ordinal: ordinal, startTime: time.Now(),
		embedState: "unused", debug: debug == "true" || debug == "on" || debug == "1",
	}
	t.engine = s.base.ForRequest(r.Context(), t.embed, func(tr recall.Trace, elapsed time.Duration) {
		t.retrieval += elapsed
		if t.rounds == 0 {
			t.trace = tr
		}
		if tr.Mode == "full" {
			s.scans.Add(1)
		}
		if tr.Fallback != "" {
			s.fallbacks.Add(1)
		}
	})
	return t
}

func randKey() (key [16]byte) { rand.Read(key[:]); return }

// In parity runs each scripted chat is one turn with one request, matching
// parity.db_diff._Determinism. Search and model probes cannot advance a turn.
func (s *Server) mintID(path string) (string, uint64) {
	if !s.testIDs {
		return fmt.Sprintf("req_%x", randKey()), 0
	}
	if path == "/v1/chat/completions" {
		turn := s.chatSequence.Add(1)
		return fmt.Sprintf("req_%04d_%05d", turn, turn), turn
	}
	return fmt.Sprintf("req_%032x", s.probeSequence.Add(1)-1), 0
}

// stamp is the process clock for comparable artifacts: the frozen --now instant
// when pinned, otherwise the wall clock.
func (s *Server) stamp() time.Time {
	if s.fixed != nil {
		return *s.fixed
	}
	return time.Now()
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func (t *turn) end() {
	if t.jobs != nil {
		t.jobs.ForegroundFinished()
		t.countLearningSkip()
	}
	t.active.Add(-1)
	t.completed.Add(1)
	if t.timings {
		log.Printf("id=%s total_ms=%.2f embedding_ms=%.2f retrieval_ms=%.2f compile_ms=%.2f upstream_ms=%.2f upstream_headers_ms=%.2f mode=%s fallback=%s candidates=%d scan_cache=%s scan_cap_reached=%t embedding=%s tool_rounds=%d rejected=%d canceled=%t",
			t.id, ms(time.Since(t.startTime)), ms(t.embedding), ms(t.retrieval), ms(t.compile), ms(t.upstream), ms(t.firstByte), t.trace.Mode, t.trace.Fallback, t.trace.Candidates, t.trace.Cache, t.trace.Capped, t.embedState, t.rounds, t.rejected, t.r.Context().Err() != nil)
	}
}

func (t *turn) debugHeaders(h http.Header) {
	if !t.debug {
		return
	}
	h.Set("Server-Timing", fmt.Sprintf("embedding;dur=%.2f, retrieval;dur=%.2f, compile;dur=%.2f, upstream_headers;dur=%.2f", ms(t.embedding), ms(t.retrieval), ms(t.compile), ms(t.firstByte)))
	h.Set("X-Infinitum-Embedding", t.embedState)
	h.Set("X-Infinitum-Retrieval", t.trace.Mode)
	h.Set("X-Infinitum-Candidates", strconv.Itoa(t.trace.Candidates))
	h.Set("X-Infinitum-Project-Derived-From-Cwd", strconv.FormatBool(t.derived))
	if t.trace.Cache != "" {
		h.Set("X-Infinitum-Scan-Cache", t.trace.Cache)
	}
	if t.trace.Fallback != "" {
		h.Set("X-Infinitum-Fallback", t.trace.Fallback)
	}
	if t.trace.Capped {
		h.Set("X-Infinitum-Scan-Cap-Reached", "true")
	}
	for k, v := range map[string]string{"User": t.identity.User, "Project": t.identity.Project} {
		if v != "" {
			h.Set("X-Infinitum-Resolved-"+k+"-Id", strings.Map(func(r rune) rune {
				if r < 32 || r > 126 {
					return '?'
				}
				return r
			}, v))
		}
	}
}

func duration(sec float64) time.Duration { return time.Duration(sec * float64(time.Second)) }

func (t *turn) embed(text string) []float32 {
	cfg := t.cfg.Embeddings
	start := time.Now()
	t.embedState = "unavailable"
	defer func() {
		t.embedding += time.Since(start)
		if t.embedState == "unavailable" || t.embedState == "dimension-mismatch" {
			t.embedFailures.Add(1)
		}
	}()
	if cfg.MaxInput > 0 {
		text = clip(text, cfg.MaxInput)
	}
	body, _ := json.Marshal(fields{"model": cfg.Model, "input": text})
	ctx, cancel := context.WithTimeout(t.r.Context(), duration(cfg.Timeout))
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(cfg.BaseURL, "/")+"/embeddings", bytes.NewReader(body))
	if err != nil {
		return []float32{}
	}
	req.Header.Set("Content-Type", "application/json")
	if cfg.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+cfg.APIKey)
	}
	resp, err := t.http.Do(req)
	if err != nil {
		return []float32{}
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return []float32{}
	}
	// The same raw-JSON validator the learner uses: a null or non-numeric
	// component must degrade, never arrive as silent zeros (PR #69 defect 6).
	raw, err := io.ReadAll(io.LimitReader(resp.Body, learn.MaxEmbeddingResponse+1))
	if err != nil || len(raw) > learn.MaxEmbeddingResponse {
		return []float32{}
	}
	v, err := learn.DecodeEmbedding(raw)
	if err != nil {
		return []float32{}
	}
	dims := t.activeDimensions()
	if len(dims) == 0 {
		t.embedState = "no-model-match"
	} else if dims[len(v)] == 0 {
		t.embedState = "dimension-mismatch"
		return []float32{}
	} else {
		t.embedState = "ok"
	}
	return v
}

// countLearningSkip records exactly one reason per tracked chat, by
// precedence: explicit off, suppressed sub-session, then the terminal
// outcome. Diagnostics never carry user content.
func (t *turn) countLearningSkip() {
	if !t.chatTracked || t.jobStaged {
		return
	}
	switch t.skipReason {
	case "learning_off":
		t.skipOff.Add(1)
	case "subsession_suppressed":
		t.skipSubsession.Add(1)
	case "":
		if t.streamWanted && !t.jobStaged {
			t.skipStream.Add(1)
		} else {
			t.skipNoMessage.Add(1)
		}
	}
}

// dimensionCache replaces the historical read-once coverage map so the
// dimension gate and /status coverage stay coherent with learning commits
// (U3). Recording never advances the generation, so a fixed snapshot keeps
// the old zero-cost profile; a commit reloads exactly once at next use.
type dimensionCache struct {
	db       *store.Snapshot
	model    string
	building sync.Mutex
	cached   atomic.Pointer[dimensionStamp]
}

type dimensionStamp struct {
	generation uint64
	dims       map[int]int
}

// activeDimensions is best-effort diagnostics and gating: a failed reload
// keeps the last known coverage rather than failing the request.
func (s *Server) activeDimensions() map[int]int {
	if s.dimensions == nil {
		return nil
	}
	d := s.dimensions
	generation := d.db.Generation()
	if v := d.cached.Load(); v != nil && v.generation == generation {
		return v.dims
	}
	d.building.Lock()
	defer d.building.Unlock()
	if v := d.cached.Load(); v != nil && v.generation == d.db.Generation() {
		return v.dims
	}
	dims, err := d.db.ActiveEmbeddingDimensions(d.model)
	if err != nil {
		if v := d.cached.Load(); v != nil {
			return v.dims
		}
		return nil
	}
	d.cached.Store(&dimensionStamp{generation, dims})
	return dims
}

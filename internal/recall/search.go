package recall

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/store"
)

// One engine per immutable file and replay sequence. A new snapshot always
// starts with empty vector and session caches, even when timestamps match.
type Engine struct {
	db          *store.Snapshot
	cfg         config.Config
	now         time.Time
	pinned      bool
	vectors     map[string][]float32
	tokens      counter
	sessions    *sessionCache
	cache       *scanCache
	loadVectors func() (map[string][]float32, error)
	ctx         context.Context
	embed       func(string) []float32
	observe     func(Trace, time.Duration)
}

// Freeze keeps every derived per-request engine on the constructor instant
// instead of re-reading the wall clock (serve --now). Replay already scores on
// its constructor clock and never calls ForRequest, so only the proxy is pinned.
func (e *Engine) Freeze() { e.pinned = true }

// ForRequest shares only immutable settings, the snapshot and synchronized caches.
// No caller's context, clock, embedding callback or metrics are stored on the parent.
func (e *Engine) ForRequest(ctx context.Context, embed func(string) []float32, observe func(Trace, time.Duration)) *Engine {
	child := *e
	child.ctx = ctx
	if !e.pinned {
		child.now = time.Now().UTC()
	}
	child.embed = embed
	child.observe = observe
	return &child
}

type Input struct {
	Context store.Context `json:"context"`
	Vector  []float32     `json:"vector"`
}

type Query struct {
	Input
	Query string `json:"query"`
	Limit int    `json:"limit"`
	View  string `json:"temporal_view"`
	AsOf  string `json:"as_of"`
}

type Hit struct {
	Memory   store.Memory `json:"memory"`
	Score    float64      `json:"score"`
	Semantic float64      `json:"semantic_score"`
	Lexical  float64      `json:"lexical_score"`
	Topic    float64      `json:"topic_score"`
	Fresh    float64      `json:"freshness_score"`
	User     float64      `json:"user_affinity_score"`
	Project  float64      `json:"project_affinity_score"`
	CWD      float64      `json:"cwd_affinity_score"`
	Bonus    float64      `json:"affinity_bonus"`
	Evidence float64      `json:"evidence_score"`
}

type Trace struct {
	// Cache is a process-local timing diagnostic. Keep offline replay deterministic.
	Cache      string `json:"-"`
	Mode       string `json:"mode"`
	Fallback   string `json:"fallback,omitempty"`
	Capped     bool   `json:"scan_cap_reached,omitempty"`
	Candidates int    `json:"candidates"`
}
type Result struct {
	Hits  []Hit `json:"hits"`
	Trace Trace `json:"trace"`
}

func bound(value *string, end bool) (time.Time, bool) {
	if value == nil {
		return time.Time{}, false
	}
	v := *value
	if len(v) > 10 && v[10] == ' ' {
		v = v[:10] + "T" + v[11:]
	}
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05", "2006-01-02T15:04Z07:00", "2006-01-02T15:04", time.DateOnly, "20060102"} {
		if t, err := time.Parse(layout, v); err == nil {
			if end && len(v) == 10 {
				t = t.Add(24*time.Hour - time.Second)
			}
			return t, true
		}
	}
	return time.Time{}, false
}

func temporal(m store.Memory, view string, asOf, now time.Time) (float64, bool) {
	until, hasEnd := bound(m.Until, true)
	switch view {
	case "as_of":
		from, hasStart := bound(m.From, false)
		if (hasStart && from.After(asOf)) || (hasEnd && !until.After(asOf)) {
			return 0, false
		}
	case "current":
		if hasEnd && until.Before(now) {
			return .70, true
		}
	}
	return 1, true
}

// Accumulate in float64 to avoid drift from a long serial sum of float32
// products. Round the dot, norms, denominator and quotient at the same
// boundaries as NumPy for ranking. The membership pass stays float64.
func cosine[T float32 | float64](a, b []float32) float64 {
	if len(a) != len(b) {
		return 0
	}
	var aa, ab, bb float64
	for i, x := range a {
		ax, bx := float64(x), float64(b[i])
		aa += ax * ax
		ab += ax * bx
		bb += bx * bx
	}
	norm := func(square float64) T { return T(math.Sqrt(float64(T(square)))) }
	denom := norm(aa) * norm(bb)
	if denom == 0 {
		return 0
	}
	return max(0, min(1, float64(T(ab)/denom)))
}

func (e *Engine) shortlist(q Query, f features, limit int) ([]string, Trace, error) {
	tr := Trace{Mode: "full"}
	count, err := e.cache.activeCount()
	if err != nil {
		return nil, tr, err
	}
	m := e.cfg.Memory
	if count <= m.Threshold || m.Relevance < .08 {
		return nil, tr, nil
	}
	ceiling := max(m.Threshold, limit*3)
	terms := maps.Clone(f.tokens)
	for _, part := range strings.Fields(strings.ReplaceAll(q.Query, `"`, " ")) {
		terms[part] = true
	}
	var filters *store.ScanFilters
	if index := e.cache.fresh(); index != nil {
		filters = index.filters
	}
	ids, reason, err := e.db.Shortlist(slices.Sorted(maps.Keys(terms)), string(f.normalized), ceiling, filters)
	if err != nil || reason != "" {
		tr.Fallback = reason
		return nil, tr, nil
	}
	if len(q.Vector) > 0 {
		for id, vec := range e.vectors {
			if cosine[float64](q.Vector, vec) >= m.Relevance-1e-9 {
				ids[id] = true
				if len(ids) > ceiling {
					tr.Fallback = "union-exceeds-ceiling"
					return nil, tr, nil
				}
			}
		}
	}
	tr.Mode = "candidates"
	selected := make([]string, 0, len(ids))
	for id := range ids {
		selected = append(selected, id)
	}
	return selected, tr, nil
}

func (e *Engine) Search(q Query) (Result, error) {
	out := Result{Hits: []Hit{}, Trace: Trace{Mode: "disabled"}}
	var asOf time.Time
	switch q.View {
	case "all", "current":
	case "as_of":
		var ok bool
		if asOf, ok = bound(&q.AsOf, false); !ok {
			return out, errors.New("as_of requires a valid ISO date or timestamp")
		}
	default:
		return out, errors.New("unsupported temporal view")
	}
	cfg := e.cfg
	if !cfg.Memory.Enabled || strings.TrimSpace(q.Query) == "" {
		return out, nil
	}
	if q.Limit < 1 {
		return out, errors.New("limit must be positive")
	}
	if err := e.ctx.Err(); err != nil {
		return out, err
	}
	if cfg.Embeddings.Enabled && q.Vector == nil && e.embed != nil {
		q.Vector = e.embed(q.Query)
		if err := e.ctx.Err(); err != nil {
			return out, err
		}
	}
	if e.observe != nil {
		start := time.Now()
		defer func() { e.observe(out.Trace, time.Since(start)) }()
	}
	if cfg.Embeddings.Enabled && q.Vector == nil {
		return out, errors.New("offline embeddings require a recorded vector or [] for a failed call")
	}
	if !cfg.Embeddings.Enabled && len(q.Vector) > 0 {
		return out, errors.New("vector supplied with embeddings disabled")
	}
	if len(q.Vector) > 0 && e.vectors == nil {
		vecs, err := e.loadVectors()
		if err != nil {
			return out, err
		}
		e.vectors = vecs
	}
	if !cfg.Affinity.Enabled {
		q.Context = store.Context{}
	}
	f := analyze(q.Query)
	limit := max(q.Limit, cfg.Memory.Candidates)
	ids, tr, err := e.shortlist(q, f, limit)
	if err != nil {
		return out, err
	}
	rows, index, err := e.candidates(ids, &tr)
	if err != nil {
		return out, err
	}
	tr.Candidates = len(rows)
	out.Trace = tr
	if len(rows) == 0 {
		return out, nil
	}
	bonus, err := e.db.FTSBonus(q.Query, limit*3)
	if err != nil {
		return out, err
	}
	scorer := newScorer(f, q.Context, index)
	for _, c := range rows {
		if err := e.ctx.Err(); err != nil {
			return out, err
		}
		factor, ok := temporal(c.Memory, q.View, asOf, e.now)
		if !ok {
			continue
		}
		hit, ok, err := e.score(c, scorer, q.Vector, bonus[c.Memory.ID], factor)
		if err != nil {
			return out, err
		}
		if ok {
			out.Hits = append(out.Hits, hit)
		}
	}
	slices.SortFunc(out.Hits, func(a, b Hit) int {
		if a.Score > b.Score {
			return -1
		}
		if a.Score < b.Score {
			return 1
		}
		return strings.Compare(a.Memory.ID, b.Memory.ID)
	})
	out.Hits = slices.Clip(out.Hits[:min(q.Limit, len(out.Hits))])
	if index != nil {
		for i := range out.Hits {
			out.Hits[i].Memory = out.Hits[i].Memory.Clone()
		}
		if e.db.AccessVersion() > 0 && len(out.Hits) > 0 {
			rows := make([]*store.Memory, len(out.Hits))
			for i := range out.Hits {
				rows[i] = &out.Hits[i].Memory
			}
			if err := e.db.RefreshAccess(e.ctx, rows); err != nil {
				return Result{}, err
			}
		}
	}
	return out, nil
}

func (e *Engine) score(c store.Candidate, scorer *queryScorer, vector []float32, fts bool, factor float64) (Hit, bool, error) {
	m, cfg, w := c.Memory, e.cfg, e.cfg.Weights
	h := Hit{Memory: m, Evidence: c.Evidence, Fresh: 1}
	h.Lexical = scorer.content(m)
	if fts {
		h.Lexical = min(1, h.Lexical+.15)
	}
	h.Topic = scorer.topic(m.Topic)
	// Go's min/max propagate NaN, so cosine's clamp is not a finiteness
	// guard: an Inf component in a stored vector yields NaN scores that no
	// JSON encoder can represent (PR #69 second review finding 1, research
	// claim r3). The decode gate keeps such vectors out of the store; this
	// is the score-assembly defense so a poisoned row can never reach an
	// encoder, while the NumPy-boundary rounding for valid inputs stays
	// byte-identical.
	h.Semantic = cosine[float32](vector, e.vectors[m.ID])
	if !isFinite(h.Semantic) {
		h.Semantic = 0
	}
	authority := (m.Type == "goal" || m.Type == "decision") && m.Importance >= .85
	if !authority && max(h.Semantic, h.Lexical, h.Topic) < cfg.Memory.Relevance {
		return h, false, nil
	}
	updated, ok := bound(&m.Updated, false)
	if !ok {
		return h, false, fmt.Errorf("memory %s: invalid updated_at", m.ID)
	}
	if days := e.now.Sub(updated).Hours() / 24; days > 0 {
		h.Fresh = 0
		if cfg.Memory.HalfLife > 0 {
			h.Fresh = math.Exp(-math.Ln2 * days / cfg.Memory.HalfLife)
		}
	}
	base := (w.Semantic*h.Semantic + w.Lexical*h.Lexical + w.Importance*m.Importance +
		w.Confidence*m.Confidence + w.Freshness*h.Fresh + w.Topic*h.Topic + w.Evidence*h.Evidence) / w.Total()
	if authority {
		base += .04
	}
	if base < cfg.Memory.Minimum {
		return h, false, nil
	}
	ctx := scorer.ctx
	if ctx != (store.Context{}) {
		for _, src := range c.Origins {
			if ctx.User != "" && src.User == ctx.User {
				h.User = 1
			}
			if ctx.Project != "" && src.Project == ctx.Project {
				h.Project = 1
			}
			if ctx.CWD != "" && src.CWD == ctx.CWD {
				h.CWD = 1
			}
		}
	}
	h.Bonus = h.User*cfg.Affinity.User + h.Project*cfg.Affinity.Project + h.CWD*cfg.Affinity.CWD
	h.Score = min(1, (base+h.Bonus)*factor)
	if !isFinite(h.Score) || !isFinite(h.Lexical) || !isFinite(h.Topic) || !isFinite(h.Fresh) || !isFinite(h.Evidence) {
		// Defense in depth after the vector decode gate: a candidate whose
		// assembled score is not a representable number (e.g. a corrupt
		// importance column) is dropped rather than encoded (finding 1).
		return h, false, nil
	}
	return h, true, nil
}

// isFinite reports whether a score component is a JSON-encodable number.
func isFinite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }

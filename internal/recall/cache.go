package recall

import (
	"sync"
	"sync/atomic"

	"github.com/aspotton/infinitum/internal/store"
)

// One generation per immutable snapshot and fixed retrieval settings. Only
// a full scan pays to prepare the corpus. A selective first request still
// reads only its own candidates. Publication is all-or-nothing.
type scanCache struct {
	count func() (int, error)
	init  sync.Mutex
	ready atomic.Pointer[scanIndex]
}

type scanIndex struct {
	rows    []store.Candidate
	filters *store.ScanFilters
	byID    map[string]int
	content map[string]features
	topics  map[string]features
	// truncated records that the prepared scan left active rows unread, so a
	// later request reusing this index reports the cap it did not see.
	truncated bool
}

// Bound the amount of raw text expanded into token maps and position lists.
// Anything beyond this budget uses the same scorer without retaining features.
const maxIndexedText = 2 << 20

// candidates fills tr.Capped from the store's own truncation flag: selective
// reads are bounded by the shortlist ceiling, and only a whole-corpus scan can
// stop short of the active set.
func (e *Engine) candidates(ids []string, tr *Trace) ([]store.Candidate, *scanIndex, error) {
	cache := e.cache
	tr.Cache = "hit"
	evidence := e.cfg.Weights.Evidence != 0
	if ids != nil {
		if index := cache.ready.Load(); index != nil && index.byID != nil {
			rows := make([]store.Candidate, 0, len(ids))
			for _, id := range ids {
				if i, ok := index.byID[id]; ok {
					rows = append(rows, index.rows[i])
				}
			}
			return rows, index, nil
		}
		tr.Cache = "bypass"
		rows, _, err := e.db.Candidates(ids, evidence)
		return rows, nil, err
	}
	if index := cache.ready.Load(); index != nil {
		tr.Capped = index.truncated
		return index.rows, index, nil
	}
	cache.init.Lock()
	defer cache.init.Unlock()
	if index := cache.ready.Load(); index != nil {
		tr.Capped = index.truncated
		return index.rows, index, nil
	}
	if err := e.ctx.Err(); err != nil {
		return nil, nil, err
	}
	rows, truncated, err := e.db.Candidates(nil, evidence)
	if err != nil {
		return nil, nil, err
	}
	tr.Capped = truncated
	n, err := cache.count()
	if err != nil {
		return nil, nil, err
	}
	index := &scanIndex{
		rows:      rows,
		truncated: truncated,
		content:   make(map[string]features),
		topics:    make(map[string]features),
	}
	// A capped scan cannot answer a later selective query outside its window.
	if !truncated && n > e.cfg.Memory.Threshold && e.cfg.Memory.Relevance >= .08 && e.db.FTS {
		index.byID = make(map[string]int, n)
		index.filters = store.NewScanFilters(rows)
	}
	remaining := maxIndexedText
	for i, c := range rows {
		if err := e.ctx.Err(); err != nil {
			return nil, nil, err
		}
		m := c.Memory
		if index.byID != nil {
			index.byID[m.ID] = i
		}
		if _, ok := index.topics[m.Topic]; !ok && len(m.Topic) <= remaining {
			index.topics[m.Topic] = prepareText(m.Topic)
			remaining -= len(m.Topic)
		}
		if len(m.Content) <= remaining {
			index.content[m.ID] = prepareText(m.Content)
			remaining -= len(m.Content)
		}
	}
	tr.Cache = "built"
	cache.ready.Store(index)
	return rows, index, nil
}

// Query-derived values never live in the shared index. In particular, two
// searchers may match different sources for the same active memory.
type queryScorer struct {
	query       features
	ctx         store.Context
	index       *scanIndex
	topicScores map[string]float64
	work        matcher
}

func newScorer(query features, ctx store.Context, index *scanIndex) *queryScorer {
	return &queryScorer{query: query, ctx: ctx, index: index, topicScores: make(map[string]float64)}
}

func (s *queryScorer) content(m store.Memory) float64 {
	if s.index != nil {
		if f, ok := s.index.content[m.ID]; ok {
			return s.work.similarity(s.query, f)
		}
	}
	return s.work.similarity(s.query, analyze(m.Content))
}

func (s *queryScorer) topic(name string) float64 {
	if score, ok := s.topicScores[name]; ok {
		return score
	}
	var f features
	if s.index != nil {
		f = s.index.topics[name]
	}
	if f.tokens == nil {
		f = analyze(name)
	}
	score := s.work.similarity(s.query, f)
	s.topicScores[name] = score
	return score
}

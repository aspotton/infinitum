package learn

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/recall"
	"github.com/aspotton/infinitum/internal/store"
)

type promptComparison struct {
	Tokenizer       string `json:"tokenizer"`
	Limit           int    `json:"limit"`
	Probes          int    `json:"probes"`
	VectorQueries   int    `json:"vector_queries"`
	Capped          int    `json:"scan_cap_reached"`
	Nearby          int    `json:"already_nearby"`
	Both            int    `json:"both_lists"`
	Gained          int    `json:"relevance_only"`
	Lost            int    `json:"frequency_only"`
	Neither         int    `json:"neither"`
	Changed         int    `json:"changed_prompts"`
	FrequencyTokens int    `json:"frequency_tokens"`
	RelevanceTokens int    `json:"relevance_tokens"`
}

// comparePrompts is a visibility probe, not a reconstruction of a historical
// interaction. The held-out text and optional stored vector stand in for a
// query. Only the evaluator knows the desired label. Nothing goes on the wire.
func comparePrompts(ctx context.Context, db *store.Snapshot, cfg config.Config, sample []store.TopicSample, o AuditOptions) (*promptComparison, error) {
	result := &promptComparison{Limit: o.ComparePrompts, Tokenizer: o.Tokenizer}
	// Freeze recency to the newest parseable sample date for a repeatable run.
	var clock time.Time
	for _, row := range sample {
		if t, err := time.Parse(time.RFC3339Nano, row.Created); err == nil && t.After(clock) {
			clock = t
		}
	}
	engine, err := recall.New(db, cfg, clock, o.Tokenizer)
	if err != nil {
		return nil, err
	}
	engine.Freeze()
	engine = engine.ForRequest(ctx, nil, nil)
	counts, err := db.TopicCounts()
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	for _, row := range sample {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if result.Probes >= result.Limit {
			break
		}
		if row.Singleton || seen[row.Topic] {
			continue
		}
		seen[row.Topic] = true
		// Search once for both policies. Ask for one spare hit, then drop
		// the query row before the nearby set or any prompt is assembled.
		depth := selectionLimit(cfg.Memory)
		input := recall.Input{Vector: []float32{}}
		if cfg.Embeddings.Enabled && row.Model == cfg.Embeddings.Model && len(row.Vector) > 0 {
			input.Vector = row.Vector
			result.VectorQueries++
		}
		found, err := engine.Search(recall.Query{Input: input, Query: row.Content, View: "all", Limit: depth + 1})
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			// Retrieval errors can contain private row identifiers.
			return nil, errors.New("prompt comparison retrieval failed, check snapshot integrity and embedding settings")
		}
		if found.Trace.Capped {
			result.Capped++
		}
		hits := slices.DeleteFunc(found.Hits, func(h recall.Hit) bool { return h.Memory.ID == row.ID })
		hits = hits[:min(depth, len(hits))]
		nearby := hits[:min(nearbyLimit, len(hits))]
		inventory := withoutProbe(counts, row.Topic)
		base := frequencyNames(inventory, nearby, cfg.Memory.PromptTopics)
		ranked := rankedNames(cfg.Memory, inventory, hits, row.Content, base)
		render := func(names []string) string {
			return extractionPrompt(nearby, names, requestContext{}, row.Content, "", "")
		}
		ranked = fitNames(engine, render, base, ranked)
		a, err := engine.TextTokens(render(base))
		if err != nil {
			return nil, errors.New("cannot measure baseline prompt")
		}
		b, err := engine.TextTokens(render(ranked))
		if err != nil || b > a {
			return nil, errors.New("cannot verify ranked prompt budget")
		}
		result.Probes++
		result.FrequencyTokens += a
		result.RelevanceTokens += b
		if !slices.Equal(base, ranked) {
			result.Changed++
		}
		frequency, relevance := slices.Contains(base, row.Topic), slices.Contains(ranked, row.Topic)
		switch {
		case slices.ContainsFunc(nearby, func(h recall.Hit) bool { return h.Memory.Topic == row.Topic }):
			result.Nearby++
		case frequency && relevance:
			result.Both++
		case relevance:
			result.Gained++
		case frequency:
			result.Lost++
		default:
			result.Neither++
		}
	}
	return result, nil
}

// A held-out memory in a two-row topic must leave a singleton in the
// frequency list. Keep the same count/name ordering as store.TopicCounts.
func withoutProbe(counts []store.TopicCount, topic string) []store.TopicCount {
	out := slices.Clone(counts)
	for i := range out {
		if out[i].Topic == topic {
			out[i].Count--
			break
		}
	}
	slices.SortFunc(out, func(a, b store.TopicCount) int {
		if a.Count != b.Count {
			return cmp.Compare(b.Count, a.Count)
		}
		return cmp.Compare(a.Topic, b.Topic)
	})
	return out
}

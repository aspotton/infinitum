package learn

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/recall"
	"github.com/aspotton/infinitum/internal/store"
)

type AuditOptions struct {
	Since                         *time.Time
	Limit, Review, ComparePrompts int
	Tokenizer                     string
}

type TopicAudit struct {
	Prompts   *promptComparison      `json:"prompt_comparison,omitempty"`
	Active    int                    `json:"active_memories"`
	Unnamed   int                    `json:"unnamed_memories"`
	Topics    int                    `json:"topics"`
	Singleton int                    `json:"singleton_topics"`
	Summaries int                    `json:"topics_with_summary"`
	Sizes     histogram              `json:"topic_sizes"`
	Changes   histogram              `json:"changed_since_checkpoint"`
	ByType    map[string]*typeTotals `json:"by_type"`
	Backfill  bool                   `json:"legacy_backfill_marker"`
	Cohorts   *cohorts               `json:"created,omitempty"`
	Pairs     pairTotals             `json:"cross_topic"`
	Review    []example              `json:"private_review,omitempty"`
}

type typeTotals struct {
	Named     int `json:"named_memories"`
	Topics    int `json:"topics"`
	Singleton int `json:"singleton_topics"`
}

type cohorts struct {
	Since        time.Time `json:"since"`
	Earlier      int       `json:"before"`
	Recent       int       `json:"at_or_after"`
	Unknown      int       `json:"unparsed"`
	OnlyEarlier  int       `json:"topics_only_before"`
	OnlyRecent   int       `json:"topics_only_at_or_after"`
	Both         int       `json:"topics_in_both"`
	Unclassified int       `json:"topics_with_unparsed_dates"`
}

type histogram struct {
	Zero   int `json:"0"`
	One    int `json:"1"`
	Small  int `json:"2-3"`
	Medium int `json:"4-7"`
	Large  int `json:"8+"`
}

func (h *histogram) add(n int) {
	switch {
	case n == 0:
		h.Zero++
	case n == 1:
		h.One++
	case n < 4:
		h.Small++
	case n < 8:
		h.Medium++
	default:
		h.Large++
	}
}

type pairTotals struct {
	Limit         int     `json:"limit"`
	Sampled       int     `json:"sampled"`
	Outside       int     `json:"outside_sample"`
	SkippedText   int     `json:"skipped_text"`
	WithVector    int     `json:"usable_vectors"`
	PromptTopics  int     `json:"prompt_topics"`
	SlugFloor     float64 `json:"slug_floor"`
	LexicalFloor  float64 `json:"lexical_floor"`
	SemanticFloor float64 `json:"semantic_floor"`
	Compared      int     `json:"compared"`
	Comparable    int     `json:"vector_comparable"`
	Exact         int     `json:"exact_text"`
	Lexical       int     `json:"lexical"`
	Semantic      int     `json:"semantic"`
	Candidates    int     `json:"candidates"`
	Singletons    int     `json:"singleton_topics_flagged"`
	Conflicts     int     `json:"conflict_flags"`
	Blocked       int     `json:"topic_vetoes_at_floor"`
	AtFloor       int     `json:"at_slug_floor"`
	OutsideList   int     `json:"older_name_outside_frequency_list"`
}

// Only an explicit local review may include topic names or content.
type example struct {
	OlderTopic  string `json:"older_topic"`
	NewerTopic  string `json:"newer_topic"`
	OlderText   string `json:"older_text"`
	NewerText   string `json:"newer_text"`
	Lexical     bool   `json:"lexical"`
	Semantic    bool   `json:"semantic"`
	Conflict    bool   `json:"conflict_flag"`
	Veto        bool   `json:"topic_veto"`
	AtFloor     bool   `json:"at_slug_floor"`
	OutsideList bool   `json:"older_name_outside_frequency_list"`
}

func (r *TopicAudit) inventory(ctx context.Context, db *store.Snapshot) error {
	var last string
	var size, changed, before, after int
	var summary bool
	types := map[string]int{}
	r.ByType = map[string]*typeTotals{}
	finish := func() {
		if size == 0 {
			return
		}
		r.Topics++
		if size == 1 {
			r.Singleton++
		}
		if summary {
			r.Summaries++
		}
		r.Sizes.add(size)
		r.Changes.add(changed)
		if c := r.Cohorts; c != nil {
			switch {
			case before+after != size:
				c.Unclassified++
			case before == 0:
				c.OnlyRecent++
			case after == 0:
				c.OnlyEarlier++
			default:
				c.Both++
			}
		}
		for kind, n := range types {
			// Preserve exact type boundaries, but never print custom values.
			if !slices.Contains(memoryTypes, kind) {
				kind = "other"
			}
			if r.ByType[kind] == nil {
				r.ByType[kind] = &typeTotals{}
			}
			t := r.ByType[kind]
			t.Named += n
			t.Topics++
			if n == 1 {
				t.Singleton++
			}
		}
		clear(types)
		size, changed, before, after = 0, 0, 0, 0
	}
	marker, err := db.WalkTopicInventory(ctx, func(topic, kind, created string, delta, covered bool) error {
		r.Active++
		if topic == "" {
			r.Unnamed++
			return nil
		}
		if topic != last {
			finish()
			last = topic
		}
		size++
		types[kind]++
		summary = covered
		if delta {
			changed++
		}
		if c := r.Cohorts; c != nil {
			at, err := time.Parse(time.RFC3339Nano, created)
			switch {
			case err != nil:
				c.Unknown++
			case at.Before(c.Since):
				c.Earlier++
				before++
			default:
				c.Recent++
				after++
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	finish()
	r.Backfill = marker
	return nil
}

// AuditTopics is an offline screen for pairs worth human review. Historical
// prompts and proposed names cannot be reconstructed from the final rows.
func AuditTopics(ctx context.Context, db *store.Snapshot, cfg config.Config, options AuditOptions) (*TopicAudit, error) {
	m, since, limit, review := cfg.Memory, options.Since, options.Limit, options.Review
	if options.ComparePrompts < 0 || options.ComparePrompts > 250 {
		return nil, errors.New("--compare-prompts must be between 0 and 250")
	}
	if options.ComparePrompts > 0 && !cfg.Memory.Enabled {
		return nil, errors.New("--compare-prompts needs memory.enabled")
	}
	if review < 0 || review > 50 || limit < 1 || limit > store.TopicSampleLimit {
		return nil, errors.New("topic-audit requires --limit 1..2500 and --review 0..50")
	}
	if !(m.Reinforce > 0 && m.Reinforce <= 1 && m.ReinforceSemantic > 0 && m.ReinforceSemantic <= 1) {
		return nil, errors.New("audit similarity thresholds must be positive and at most one")
	}
	r := &TopicAudit{}
	if since != nil {
		r.Cohorts = &cohorts{Since: since.UTC()}
	}
	if err := r.inventory(ctx, db); err != nil {
		return nil, err
	}
	sample, err := db.RecentTopicSample(ctx, limit, m.PromptTopics)
	if err != nil {
		return nil, err
	}
	p := &r.Pairs
	p.Limit, p.Sampled = limit, len(sample)
	p.Outside = r.Active - r.Unnamed - len(sample)
	p.PromptTopics, p.SlugFloor = m.PromptTopics, m.CanonicalFloor
	p.LexicalFloor, p.SemanticFloor = m.Reinforce, m.ReinforceSemantic
	sample = slices.DeleteFunc(sample, func(row store.TopicSample) bool { return strings.TrimSpace(row.Content) == "" })
	p.SkippedText = p.Sampled - len(sample)
	assertions := make([]assertion, len(sample))
	for i, row := range sample {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		assertions[i] = describeAssertion(row.Content)
		if len(row.Vector) > 0 {
			p.WithVector++
		}
	}
	flagged := map[string]bool{}
	err = recall.CompareTopics(ctx, sample, m.Reinforce, m.ReinforceSemantic, func(i, j int, comparable, lex, sem bool) {
		p.Compared++
		if comparable {
			p.Comparable++
		}
		a, b := sample[i], sample[j]
		exact := a.Content == b.Content
		if !exact && !lex && !sem {
			return
		}
		p.Candidates++
		if a.Singleton {
			flagged[a.Topic] = true
		}
		if b.Singleton {
			flagged[b.Topic] = true
		}
		if exact {
			p.Exact++
		}
		if lex {
			p.Lexical++
		}
		if sem {
			p.Semantic++
		}
		conflict := assertions[i].conflicts(assertions[j])
		comparison := recall.CompareTopicSlugs(a.Topic, b.Topic)
		atFloor := comparison.Score >= m.CanonicalFloor
		if conflict {
			p.Conflicts++
		}
		if atFloor {
			p.AtFloor++
			if comparison.Veto {
				p.Blocked++
			}
		}
		if !b.InFrequencyList {
			p.OutsideList++
		}
		if len(r.Review) < review {
			r.Review = append(r.Review, example{b.Topic, a.Topic, b.Content, a.Content, lex, sem, conflict, comparison.Veto, atFloor, !b.InFrequencyList})
		}
	})
	if err != nil {
		return nil, err
	}
	p.Singletons = len(flagged)
	if options.ComparePrompts > 0 {
		r.Prompts, err = comparePrompts(ctx, db, cfg, sample, options)
		if err != nil {
			return nil, err
		}
	}
	return r, nil
}

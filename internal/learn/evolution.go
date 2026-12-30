package learn

import (
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"time"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/recall"
	"github.com/aspotton/infinitum/internal/store"
)

// Only the original prompt authorizes named edits. In particular a retry may
// discover a new compatible fact, but it cannot expand this set of targets.
func (l *Learner) evolutionResult(request, model string, items []any, topics []store.TopicCount, nearby []recall.Hit, rc requestContext, sources []string, session *string) Result {
	shown := make(map[string]store.Memory, len(nearby))
	for _, h := range nearby {
		shown[h.Memory.ID] = h.Memory
	}
	var candidates []candidate
	for _, item := range items {
		c, ok := l.validateCandidate(item, topics)
		if !ok {
			l.empty.Add(1)
			continue
		}
		candidates = append(candidates, c)
	}
	// Reserve a target for its correction before considering other hints
	// about the same memory from this single extraction.
	priority := func(c candidate) int {
		if c.Explicit {
			return 0
		}
		if c.Hint == "supersede" {
			return 1
		}
		return 2
	}
	slices.SortStableFunc(candidates, func(a, b candidate) int { return priority(a) - priority(b) })
	return Result{Evolution: func(ctx context.Context) (store.EvolutionPlan, error) {
		plan := store.EvolutionPlan{Request: request, SummaryModel: model, Generation: l.db.Generation(), AccessVersion: l.db.AccessVersion()}
		reserved := make(map[string]bool)
		for _, c := range candidates {
			if err := ctx.Err(); err != nil {
				return store.EvolutionPlan{}, err
			}
			matches, err := l.search(ctx, rc, c.Content)
			if err != nil {
				return store.EvolutionPlan{}, err
			}
			change, skip := l.decide(c, matches, shown, rc, sources, session)
			if skip {
				plan.Duplicates++
				plan.EpisodicSkips++
				continue
			}
			conflict := false
			for _, m := range change.Targets {
				conflict = conflict || reserved[m.ID]
			}
			if conflict {
				plan.Duplicates++
				continue
			}
			if change.Kind == store.Create {
				dup, episodic := l.pendingDuplicate(c, plan.Changes)
				if dup {
					plan.Duplicates++
					if episodic {
						plan.EpisodicSkips++
					}
					continue
				}
			}
			for _, m := range change.Targets {
				reserved[m.ID] = true
			}
			if change.Kind != store.Reinforce {
				change.Row = l.embedRow(ctx, change.Row)
			}
			plan.Changes = append(plan.Changes, change)
		}
		return plan, ctx.Err()
	}}
}

// New candidates must also be compared with rows not yet visible in SQLite.
func (l *Learner) pendingDuplicate(c candidate, pending []store.Change) (bool, bool) {
	for _, change := range pending {
		prior := change.Row
		if prior.Type != c.Type || factsConflict(prior.Content, c.Content) {
			continue
		}
		similarity := recall.LexicalSimilarity(prior.Content, c.Content)
		if prior.Topic == c.Topic && similarity >= l.cfg.Memory.Reinforce {
			return true, false
		}
		if c.Type == "episodic" && similarity >= l.cfg.Memory.Dedup {
			return true, true
		}
	}
	return false, false
}

// A failed hint cannot edit its named target. A valid distinct assertion
// can still create a side-by-side fact.
func (l *Learner) decide(c candidate, hits []recall.Hit, shown map[string]store.Memory, rc requestContext, sources []string, session *string) (store.Change, bool) {
	cfg := l.cfg.Memory
	var named string
	var confirmation *store.Memory
	vetoedHint := false
	if c.Reinforces != nil && c.Hint != "supersede" && !c.Explicit {
		if m, ok := shown[*c.Reinforces]; ok && m.Status == "active" {
			confirmation = &m
			if factsConflict(m.Content, c.Content) || recall.CompareTopicSlugs(c.Topic, m.Topic).Veto {
				// Keep the stale-target check, but do not let this hint
				// redirect the assertion to a conflicting memory's topic.
				vetoedHint = true
				c.Reinforces = nil
			} else {
				named = m.ID
				c.Topic = m.Topic
			}
		} else {
			c.Reinforces = nil // A guessed ID cannot be credited as a targeted match.
		}
	}
	change := store.Change{Kind: store.Create, Row: baseRow(c, sources, session, rc), Confirmation: confirmation}
	if c.Hint == "supersede" {
		used := make(map[string]bool)
		for _, id := range c.Supersedes {
			old, ok := shown[id]
			if !ok || used[id] || old.Status != "active" {
				continue
			}
			used[id] = true
			lexical := recall.LexicalSimilarity(old.Content, c.Content)
			if !c.Explicit {
				if old.Type != c.Type || lexical < cfg.SupersedeFloor || (old.Topic != c.Topic && !recall.CompareTopicSlugs(old.Topic, c.Topic).Matches(cfg.CanonicalFloor)) {
					continue
				}
			}
			change.Targets = append(change.Targets, old)
		}
		// Never partially apply an implicit replacement or turn a vetoed
		// group into a one-target refinement. Preserve the new assertion.
		if !c.Explicit && len(change.Targets) > 0 && groupConflict(change.Targets, c.Content) {
			change.Targets = nil
			return change, false
		}
		// Duplicated or invented IDs cannot turn an in-place refinement
		// into a replacement. Count only distinct, eligible predecessors.
		if !c.Explicit && len(change.Targets) == 1 {
			change.Kind = store.Refine
			change.Evidence = evidence("refine", c.Hint, rc, recall.LexicalSimilarity(change.Targets[0].Content, c.Content))
		} else if len(change.Targets) > 0 {
			change.Kind = store.Replace
		}
		return change, false
	}
	if c.Explicit {
		return change, false
	}

	var best, exact *recall.Hit
	for i, h := range hits {
		m := h.Memory
		if m.Status != "active" || m.Type != c.Type || m.Topic != c.Topic {
			continue
		}
		if best == nil || m.ID == named {
			best = &hits[i]
		}
		if exact == nil && m.Content == c.Content {
			exact = &hits[i]
		}
	}
	// A veto must not redirect evidence to an unrelated lower-ranked
	// semantic neighbor. A verbatim repeat can still confirm its own row.
	if vetoedHint || (best != nil && factsConflict(best.Memory.Content, c.Content)) {
		best = exact
	}
	if best != nil {
		lex := recall.LexicalSimilarity(best.Memory.Content, c.Content)
		if method := reinforcementReason(cfg, c, *best, lex); method != "" {
			change.Kind = store.Reinforce
			change.Targets = []store.Memory{best.Memory}
			if best.Memory.ID == named && confirmation != nil {
				change.Targets[0] = *confirmation // Also checks for edits since the prompt.
				change.Confirmation = nil
			}
			change.Evidence = evidence(method, c.Hint, rc, lex)
			change.Evidence["semantic_similarity"] = fourPlaces(best.Semantic)
			change.Evidence["retrieval_score"] = fourPlaces(best.Score)
			return change, false
		}
	}
	if c.Type == "episodic" {
		cutoff := l.now().Add(-time.Duration(cfg.EpisodicDays * float64(24*time.Hour)))
		for _, h := range hits {
			if h.Memory.Type == "episodic" && h.Memory.Status == "active" && recent(h.Memory, cutoff) &&
				lexicalDuplicate(h.Memory.Content, c.Content, cfg.Dedup) {
				return store.Change{}, true
			}
		}
	}
	return change, false
}

func reinforcementReason(cfg config.Memory, c candidate, h recall.Hit, lex float64) string {
	if lex >= cfg.Reinforce {
		return "lexical_equivalence"
	}
	if h.Semantic >= cfg.ReinforceSemantic {
		return "semantic_equivalence"
	}
	if c.Hint == "reinforce" && h.Score >= cfg.HintMinScore && (lex >= cfg.HintMinLexical || h.Semantic >= cfg.HintMinSemantic) {
		if c.Reinforces != nil && *c.Reinforces == h.Memory.ID {
			return "model_targeted_reinforce"
		}
		return "model_reinforce_hint"
	}
	return ""
}

// Keep whole scores as JSON floats, matching round(score, 4) in Python.
func fourPlaces(v float64) json.Number { return json.Number(strconv.FormatFloat(v, 'f', 4, 64)) }

func evidence(method, hint string, rc requestContext, lex float64) map[string]any {
	return map[string]any{"method": method, "operation_hint": hint, "lexical_similarity": fourPlaces(lex), "request_context": rc.compact()}
}

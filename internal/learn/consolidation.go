package learn

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/aspotton/infinitum/internal/recall"
	"github.com/aspotton/infinitum/internal/store"
)

const consolidationSystem = "You are a conservative memory consolidator. Output strict JSON directly in assistant content. Do not call tools or functions."
const maxStatementRunes = 4096

func consolidationPrompt(topic string, clusters [][]store.Memory) string {
	var out strings.Builder
	fmt.Fprintf(&out, `Consolidate the near-duplicate memories in each cluster below into one canonical durable statement.
For each cluster output exactly one entry. survivor_id must be one of that cluster's member ids; canonical_content must merge the durable detail of the members without inventing facts. If members contradict each other, set conflict=true and leave canonical_content empty; never merge contradictions silently.
Return strict JSON directly in assistant content. Do not call tools or functions.

Topic: %s

`, topic)
	for i, g := range clusters {
		fmt.Fprintf(&out, "Cluster %d:\n", i)
		for _, m := range g {
			fmt.Fprintf(&out, "- %s | %s | observation_count=%d | %s\n", m.ID, m.Type, m.Count, m.Content)
		}
	}
	out.WriteString(`
Schema:
{"clusters":[{"cluster_id":0,"survivor_id":"<member id>","canonical_content":"<merged durable statement>","conflict":false}]}
`)
	return out.String()
}

// Consolidate makes at most one bounded call for the entire page. Do not
// let a model rewrite a row from a clipped statement or issue follow-up tools.
func (l *Learner) Consolidate(ctx context.Context, b *store.ConsolidationBatch) (store.ConsolidationPlan, error) {
	var plan store.ConsolidationPlan
	if b.NoOp {
		return plan, nil
	}
	var page []store.Memory
	for _, m := range b.Page {
		if strings.TrimSpace(m.Content) == "" || utf8.RuneCountInString(m.Content) > maxStatementRunes {
			plan.Skipped++
			continue
		}
		page = append(page, m)
	}
	groups, err := recall.BuildClusters(ctx, page, b.Vectors, l.cfg.Memory.Dedup, l.cfg.Memory.ReinforceSemantic)
	if err != nil || len(groups) == 0 {
		return plan, err
	}
	plan.Clusters = len(groups)
	reply, err := l.completion(ctx, b.Model, consolidationSystem, consolidationPrompt(b.Topic, groups), l.cfg.Learning.Consolidation.Tokens)
	if err != nil {
		return plan, err
	}
	entries, ok := consolidationEntries(reply)
	if !ok {
		return plan, errors.New("no usable consolidation proposal")
	}
	selectDecisions(&plan, groups, entries)
	return plan, nil
}

func consolidationEntries(reply *chatResponse) ([]any, bool) {
	raw, meta := assistantParts(reply, true)
	if strings.TrimSpace(raw) != "" {
		list, ok := parseJSON(raw)["clusters"].([]any)
		return list, ok
	}
	for _, v := range toolArguments(meta) {
		if text, ok := v.(string); ok {
			if json.Unmarshal([]byte(text), &v) != nil {
				v = parseJSON(text)
			}
		}
		if list, ok := v.([]any); ok {
			return list, true
		}
		obj, _ := v.(map[string]any)
		if list, ok := obj["clusters"].([]any); ok {
			return list, true
		}
		if _, ok := obj["survivor_id"].(string); ok {
			return []any{obj}, true
		}
	}
	return nil, false
}

// Ambiguous entries fail closed. A valid conflict takes precedence over any
// merge for the same cluster, irrespective of the model's response order.
func selectDecisions(plan *store.ConsolidationPlan, groups [][]store.Memory, entries []any) {
	choices := make([]store.ConsolidationDecision, len(groups))
	counts := make([]int, len(groups))
	for _, v := range entries {
		obj, _ := v.(map[string]any)
		n, ok := obj["cluster_id"].(float64)
		if !ok || n < 0 || n >= float64(len(groups)) || n != float64(int(n)) {
			plan.Skipped++
			continue
		}
		i := int(n)
		counts[i]++
		id, _ := obj["survivor_id"].(string)
		conflict, ok := obj["conflict"].(bool)
		if !ok || !slices.ContainsFunc(groups[i], func(m store.Memory) bool { return m.ID == id }) {
			continue
		}
		content, _ := obj["canonical_content"].(string)
		if !conflict && (strings.TrimSpace(content) == "" || utf8.RuneCountInString(content) > maxStatementRunes) {
			continue
		}
		if choices[i].Conflict {
			continue
		}
		choices[i] = store.ConsolidationDecision{Survivor: id, Content: content, Conflict: conflict}
	}
	for i, d := range choices {
		plan.Skipped += counts[i]
		if d.Survivor == "" || (!d.Conflict && counts[i] != 1) {
			continue
		}
		if !d.Conflict && groupConflict(groups[i], d.Content) {
			// Preserve the original cluster and use the existing audited
			// conflict path even if the model insisted on a merge.
			d.Conflict, d.Content = true, ""
		}
		for _, m := range groups[i] {
			d.Members = append(d.Members, m.ID)
		}
		plan.Decisions = append(plan.Decisions, d)
		plan.Skipped--
	}
}

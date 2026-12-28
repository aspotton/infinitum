package learn

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/recall"
	"github.com/aspotton/infinitum/internal/store"
)

const summarySystem = "Maintain a compact, accurate current-state topic summary from persistent memory. Return plain text directly in assistant content. Do not call tools or functions."

func summaryPrompt(b *store.SummaryBatch, cfg config.Summaries) string {
	var out strings.Builder
	if strings.TrimSpace(b.Current) == "" {
		// A correction can leave an empty topic row. Rebuild from current
		// facts without feeding the superseded wording back to the model.
		sample := b.Active[:min(cfg.Bootstrap, len(b.Active))]
		fmt.Fprintf(&out, `Create a compact current-state persistent-memory summary for this topic.
Preserve meaningful uncertainty or disagreement. Do not invent facts. Prefer current active state over obsolete history.

Topic: %s
Active memory sample (%d of %d active memories):
`, b.Topic, len(sample), b.Count)
		for _, m := range sample {
			fmt.Fprintf(&out, "- [active | %s] %s\n", m.Type, clipRunes(m.Content, 4096))
		}
		return out.String()
	}
	fmt.Fprintf(&out, `Update an existing persistent-memory topic summary using the changed memory records below.
Preserve still-valid information from the current summary. Incorporate new active information. If a changed record is superseded, remove or qualify outdated statements it previously supported. Preserve meaningful uncertainty or disagreement. Do not invent facts. Return only the updated summary text. Do not call tools or functions.

Topic: %s

Current summary:
%s

Changed memory records:
`, b.Topic, clipRunes(b.Current, 16384))
	changed := make(map[string]bool, len(b.Changed))
	for _, m := range b.Changed {
		changed[m.ID] = true
		fmt.Fprintf(&out, "- %s | status=%s | type=%s | %s", m.ID, m.Status, m.Type, clipRunes(m.Content, 4096))
		if m.Successor != "" {
			fmt.Fprintf(&out, " | superseded_by=%s", m.Successor)
		}
		out.WriteByte('\n')
	}
	out.WriteString("\nSmall current-topic context sample:\n")
	n := 0
	for _, m := range b.Active {
		if n >= cfg.Context {
			break
		}
		if changed[m.ID] {
			continue
		}
		fmt.Fprintf(&out, "- [%s] %s\n", m.Type, clipRunes(m.Content, 4096))
		n++
	}
	if n == 0 {
		out.WriteString("(none)\n")
	}
	return out.String()
}

func fallbackSummary(b *store.SummaryBatch, limit int) string {
	sample := b.Active[:min(limit, len(b.Active))]
	header := "Current active memory state"
	if len(sample) < b.Count {
		header += fmt.Sprintf(" (bounded sample of %d of %d active memories)", len(sample), b.Count)
	}
	lines := []string{header + ":"}
	for _, m := range sample {
		lines = append(lines, fmt.Sprintf("- [%s] %s", m.Type, clipRunes(recall.CompactWhitespace(m.Content), 800)))
	}
	return strings.Join(lines, "\n")
}

func summaryText(resp *chatResponse) string {
	raw, meta := assistantParts(resp, true)
	if text := strings.TrimSpace(raw); text != "" {
		return text
	}
	for _, args := range toolArguments(meta) {
		if str, ok := args.(string); ok {
			if json.Unmarshal([]byte(str), &args) != nil {
				continue
			}
		}
		obj, _ := args.(map[string]any)
		for _, key := range []string{"summary", "text", "content"} {
			if text, ok := obj[key].(string); ok && strings.TrimSpace(text) != "" {
				return strings.TrimSpace(text)
			}
		}
	}
	return ""
}

func (l *Learner) Summarize(ctx context.Context, b *store.SummaryBatch) (store.SummaryResult, error) {
	cfg := l.cfg.Learning.Summary
	var result store.SummaryResult
	if len(b.Changed) == 0 {
		return result, nil
	}
	if b.Count < cfg.Min {
		// Empty topics must never inject a cached summary. Small topics
		// need no model call and will become dirty on the next change.
		result.Write = b.Count == 0 && b.Current != ""
		return result, nil
	}
	// Scheduled retirement has no initiating chat. If no model was
	// configured, use the active-only fallback without an HTTP request.
	if model := firstNonEmpty(l.cfg.Learning.Model, b.Model); model != "" {
		resp, err := l.completion(ctx, model, summarySystem, summaryPrompt(b, cfg), cfg.Tokens)
		if err != nil {
			return result, err
		}
		result.Text = summaryText(resp)
	}
	if result.Text == "" {
		result.Text = fallbackSummary(b, cfg.Fallback)
		result.Fallback = true
	} else {
		result.Text = clipRunes(result.Text, 16384)
	}
	normalize := func(s string) string { return recall.Lower(recall.CompactWhitespace(s)) }
	result.Write = normalize(result.Text) != normalize(b.Current)
	return result, nil
}

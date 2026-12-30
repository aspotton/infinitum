package learn

import (
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/recall"
	"github.com/aspotton/infinitum/internal/store"
)

const nearbyLimit = 12

// Keep max(query limit, retrieve_candidates) unchanged. The initial search
// already scores and sorts these hits. Only the first 12 may supply IDs,
// memory text or targets for later edits.
func selectionLimit(m config.Memory) int {
	return max(nearbyLimit, min(m.Candidates, nearbyLimit+m.PromptTopics))
}

func frequencyNames(counts []store.TopicCount, nearby []recall.Hit, limit int) []string {
	shown := make(map[string]bool, len(nearby))
	for _, h := range nearby {
		shown[h.Memory.Topic] = true
	}
	var list []string
	for _, t := range counts {
		if len(list) >= limit {
			break
		}
		if !shown[t.Topic] {
			list = append(list, t.Topic)
		}
	}
	return list
}

// Require the whole multi-word name, with word boundaries. Never infer
// project equivalence from a prefix or from an ID in the request headers.
func phrase(s string) string {
	return strings.Join(strings.FieldsFunc(strings.ToLower(s), func(r rune) bool {
		return unicode.IsSpace(r) || strings.ContainsRune("-_/.,:;!?()", r)
	}), " ")
}

// rankedNames uses the same active inventory as canonicalization. Promote
// explicit mentions first, then names from ranked hits (lexical, semantic,
// topic, context affinity). Frequency fills the remaining positions.
func rankedNames(m config.Memory, counts []store.TopicCount, hits []recall.Hit, user string, baseline []string) []string {
	if len(baseline) == 0 || len(counts) <= len(baseline) {
		return baseline
	}
	shown := map[string]bool{}
	for _, h := range hits[:min(nearbyLimit, len(hits))] {
		shown[h.Memory.Topic] = true
	}
	// Bound both the number of promotions and the work on long interactions.
	slots := (len(baseline) + 3) / 4
	text := " " + phrase(user[:min(len(user), 4096)])
	if len(user) <= 4096 {
		text += " "
	} // A truncated word cannot finish a match.
	active := make(map[string]bool, len(counts))
	var names []string
	for _, t := range counts {
		name := t.Topic
		if shown[name] || len(name) > 256 || strings.IndexFunc(name, unicode.IsControl) >= 0 {
			continue
		}
		key := phrase(name)
		if key == "" {
			continue
		}
		active[name] = true
		if len(names) < slots && strings.Contains(key, " ") && strings.Contains(text, " "+key+" ") {
			names = append(names, name)
			shown[name] = true
		}
	}
	for _, hit := range hits[min(nearbyLimit, len(hits)):] {
		if len(names) >= slots {
			break
		}
		name := hit.Memory.Topic
		// Authority and project affinity alone are insufficient.
		if !shown[name] && active[name] && max(hit.Lexical, hit.Semantic, hit.Topic) >= max(.08, m.Relevance) {
			names = append(names, name)
			shown[name] = true
		}
	}
	if len(names) == 0 {
		return baseline
	}
	for _, name := range baseline {
		if len(names) == len(baseline) {
			break
		}
		if !shown[name] {
			names = append(names, name)
		}
	}
	return names
}

// Charge the complete rendered extraction prompt, including boundaries.
// Trim low-priority names to fit. If a long promotion would cost more than
// a quarter of the list, or counting fails, use the original prompt.
func fitNames(engine *recall.Engine, render func([]string) string, baseline, ranked []string) []string {
	if slices.Equal(baseline, ranked) {
		return baseline
	}
	original := render(baseline)
	budget, err := engine.TextTokens(original)
	if err != nil {
		return baseline
	}
	runes := utf8.RuneCountInString(original)
	lo, hi := max(1, len(baseline)-len(baseline)/4), len(ranked)
	// The usual case fits immediately. Only search shorter prefixes when needed.
	n := hi
	best := baseline
	for lo <= hi {
		text := render(ranked[:n])
		tokens, err := engine.TextTokens(text)
		if err != nil {
			return baseline
		}
		if tokens <= budget && utf8.RuneCountInString(text) <= runes {
			best = ranked[:n]
			lo = n + 1
		} else {
			hi = n - 1
		}
		n = (lo + hi + 1) / 2
	}
	return best
}

package learn

import (
	"regexp"
	"slices"
	"strings"

	"github.com/aspotton/infinitum/internal/store"
)

// These are reasons to keep two assertions separate, never evidence that
// they agree. Do not apply them to retrieval or to an explicit correction.
type assertion struct {
	numbers  []string
	negative bool
	roles    map[string]uint8
}

var (
	assertionDigits = regexp.MustCompile(`\p{Nd}+`)
	assertionWords  = regexp.MustCompile(`[\p{L}\p{Nd}_]+(?:'[\p{L}]+)?|->|<-|→|←`)
)

const (
	source      uint8 = 1
	destination uint8 = 2
)

func describeAssertion(text string) assertion {
	a := assertion{numbers: assertionDigits.FindAllString(text, -1)}
	tokens := assertionWords.FindAllString(strings.ToLower(strings.ReplaceAll(text, "’", "'")), -1)
	from, to := -1, -1
	for i, word := range tokens {
		switch word {
		case "not", "never", "no", "without", "cannot":
			a.negative = true
		case "to", "into", "->", "→":
			to = i
		case "from", "<-", "←":
			from = i
		default:
			if strings.HasSuffix(word, "n't") {
				a.negative = true
			}
		}
	}
	// "from A to B" and "to B from A" state both roles. A single
	// preposition (or arrow) puts the other endpoint on its left.
	var src, dst []string
	switch {
	case from < 0 && to < 0:
		return a
	case from < 0:
		src, dst = tokens[:to], tokens[to+1:]
	case to < 0:
		src, dst = tokens[from+1:], tokens[:from]
	case from < to:
		src, dst = tokens[from+1:to], tokens[to+1:]
	default:
		src, dst = tokens[from+1:], tokens[to+1:from]
	}
	a.roles = make(map[string]uint8)
	for _, w := range src {
		a.roles[w] |= source
	}
	for _, w := range dst {
		a.roles[w] |= destination
	}
	return a
}

func (a assertion) conflicts(b assertion) bool {
	// Keep the order of digits in dates and versions. A statement with
	// no numbers can still be refined to include a new numeric detail.
	if a.negative != b.negative || (len(a.numbers) > 0 && len(b.numbers) > 0 && !slices.Equal(a.numbers, b.numbers)) {
		return true
	}
	// Require two distinct shared tokens that trade roles. Ignore words
	// occurring on both sides of the same relation.
	if a.roles == nil || b.roles == nil {
		return false
	}
	var swapped uint8
	for token, role := range a.roles {
		if role == source && b.roles[token] == destination || role == destination && b.roles[token] == source {
			swapped |= role
			if swapped == source|destination {
				return true
			}
		}
	}
	return false
}

func factsConflict(a, b string) bool {
	return a != b && describeAssertion(a).conflicts(describeAssertion(b))
}

// A neutral paraphrase can connect two incompatible members transitively.
// Check every pair, including the proposed rewrite, before any group edit.
func groupConflict(members []store.Memory, proposed string) bool {
	seen := make([]assertion, 1, len(members)+1)
	seen[0] = describeAssertion(proposed)
	for _, m := range members {
		next := describeAssertion(m.Content)
		for _, prior := range seen {
			if prior.conflicts(next) {
				return true
			}
		}
		seen = append(seen, next)
	}
	return false
}

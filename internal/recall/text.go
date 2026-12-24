// Package recall implements the offline retrieval and context path. It has
// no HTTP, worker, or database write dependencies.
package recall

import (
	"regexp"
	"strings"
	"unicode"

	"golang.org/x/text/cases"
	"golang.org/x/text/language"
)

const phraseLimit = 8192

var word = regexp.MustCompile(`[A-Za-z0-9_][A-Za-z0-9_+.#:/-]*`)

type features struct {
	tokens     map[string]bool
	normalized []rune
}

func analyze(text string) features {
	terms := map[string]bool{}
	for _, w := range word.FindAllString(text, -1) {
		terms[strings.ToLower(w)] = true
	}
	lower := cases.Lower(language.Und).String(text)
	fields := strings.FieldsFunc(lower, func(r rune) bool { return unicode.IsSpace(r) || (r >= 0x1c && r <= 0x1f) })
	return features{terms, []rune(strings.Join(fields, " "))}
}

func (a features) similarity(b features) float64 {
	na, nb := len(a.tokens), len(b.tokens)
	if na == 0 || nb == 0 {
		return 0
	}
	common := 0
	small, large := a.tokens, b.tokens
	if na > nb {
		small, large = large, small
	}
	for term := range small {
		if large[term] {
			common++
		}
	}
	jaccard := float64(common) / float64(na+nb-common)
	containment := float64(common) / float64(min(na, nb))
	x, y := a.normalized, b.normalized
	var phrase float64
	if 0.20*(float64(2*min(len(x), len(y)))/float64(len(x)+len(y))) >= 0.005 {
		phrase = sequenceRatio(x[:min(phraseLimit, len(x))], y[:min(phraseLimit, len(y))])
	}
	return min(1, 0.45*jaccard+0.35*containment+0.20*phrase)
}

// sequenceRatio matches difflib.SequenceMatcher(None, a, b).ratio(), including
// its asymmetric popular-character rule and earliest-start tie breaking.
// Each longest common contiguous block partitions the remaining search.
func sequenceRatio(a, b []rune) float64 {
	if len(a)+len(b) == 0 {
		return 1
	}
	positions := map[rune][]int{}
	for j, r := range b {
		positions[r] = append(positions[r], j)
	}
	if len(b) >= 200 {
		for r, p := range positions {
			if len(p) > len(b)/100+1 {
				delete(positions, r)
			}
		}
	}
	type span struct{ lo, hi, start, end int }
	stack := []span{{0, len(a), 0, len(b)}}
	matches := 0
	// Last row plus one identifies live cells without clearing a length-b
	// array on every character. A new span gets its own row generation.
	sizes, stamp := make([]int, len(b)+1), make([]int, len(b)+1)
	generation := 1
	for len(stack) > 0 {
		s := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		i0, j0, best := s.lo, s.start, 0
		generation++
		for i := s.lo; i < s.hi; i++ {
			generation++
			p := positions[a[i]]
			for k := len(p) - 1; k >= 0; k-- {
				j := p[k]
				if j >= s.end {
					continue
				}
				if j < s.start {
					break
				}
				n := 1
				if stamp[j] == generation-1 {
					n += sizes[j]
				}
				sizes[j+1], stamp[j+1] = n, generation
				// We walk backwards to avoid overwriting the previous row.
				if n > best || (n == best && i-n+1 == i0 && j-n+1 < j0) {
					i0, j0, best = i-n+1, j-n+1, n
				}
			}
		}
		// Popular characters cannot start a match but can extend one.
		for i0 > s.lo && j0 > s.start && a[i0-1] == b[j0-1] {
			i0--
			j0--
			best++
		}
		for i0+best < s.hi && j0+best < s.end && a[i0+best] == b[j0+best] {
			best++
		}
		if best == 0 {
			continue
		}
		matches += best
		if i0 > s.lo && j0 > s.start {
			stack = append(stack, span{s.lo, i0, s.start, j0})
		}
		if i0+best < s.hi && j0+best < s.end {
			stack = append(stack, span{i0 + best, s.hi, j0 + best, s.end})
		}
	}
	return float64(2*matches) / float64(len(a)+len(b))
}

// Package recall implements the offline retrieval and context path. It has
// no HTTP, worker, or database write dependencies.
package recall

import (
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/text/cases"
	"golang.org/x/text/language"
)

const phraseLimit = 8192

var word = regexp.MustCompile(`[A-Za-z0-9_][A-Za-z0-9_+.#:/-]*`)

type features struct {
	tokens     map[string]bool
	normalized []rune
	positions  map[rune][]int
}

func analyze(text string) features {
	terms := map[string]bool{}
	for _, w := range word.FindAllString(text, -1) {
		terms[strings.ToLower(w)] = true
	}
	lower := cases.Lower(language.Und).String(text)
	fields := strings.FieldsFunc(lower, func(r rune) bool { return unicode.IsSpace(r) || (r >= 0x1c && r <= 0x1f) })
	return features{tokens: terms, normalized: []rune(strings.Join(fields, " "))}
}

// LexicalSimilarity mirrors text.py::lexical_similarity for one-off learner
// comparisons; repeated comparisons against prepared right operands should
// reuse analyze plus a matcher.
func LexicalSimilarity(a, b string) float64 {
	var work matcher
	return work.similarity(analyze(a), analyze(b))
}

// CompactWhitespace mirrors text.py::compact_whitespace: every run of
// whitespace collapses to one space, then both ends are trimmed.
func CompactWhitespace(value string) string {
	return strings.Join(strings.FieldsFunc(value, func(r rune) bool {
		return unicode.IsSpace(r) || (r >= 0x1c && r <= 0x1f)
	}), " ")
}

var slugSplit = regexp.MustCompile(`[-_ /]+`)
var digitRun = regexp.MustCompile(`\p{Nd}+`)

// TopicSlugSimilarity mirrors text.py::topic_slug_similarity exactly (fixed
// by the N1 review rounds): digit veto, numeric-token exclusion, greedy
// pairwise prefix equivalence and the deliberate 0.5/0.5 blend. The golden
// fixture is generated from the pinned Python reference.
func TopicSlugSimilarity(a, b string) float64 {
	return CompareTopicSlugs(a, b).Score
}

// SlugComparison keeps the legacy score observable independently of whether
// automatic learning can use it. A score of one can hide a project collision.
type SlugComparison struct {
	Score float64
	Veto  bool
}

func (c SlugComparison) Matches(floor float64) bool {
	return !c.Veto && c.Score >= floor
}

// CompareTopicSlugs applies a symmetric veto before any representative
// choice. Changing the floor must never override a conflicting number or
// an unverified prefix. Do not infer aliases by stemming arbitrary names.
func CompareTopicSlugs(a, b string) SlugComparison {
	slugTokens := func(slug string) []string {
		out := []string{}
		for _, tok := range slugSplit.Split(cases.Lower(language.Und).String(slug), -1) {
			if tok != "" {
				out = append(out, tok)
			}
		}
		return out
	}
	scoring := func(slug string) []string {
		out := []string{}
		for _, tok := range slugTokens(slug) {
			if !isDigits(tok) {
				out = append(out, tok)
			}
		}
		return out
	}
	digitsA, digitsB := digitRun.FindAllString(a, -1), digitRun.FindAllString(b, -1)
	if len(digitsA) > 0 && len(digitsB) > 0 && !slices.Equal(sortedRuns(digitsA), sortedRuns(digitsB)) {
		return SlugComparison{Veto: true}
	}
	tokensA, tokensB := scoring(a), scoring(b)
	if len(tokensA) == 0 || len(tokensB) == 0 {
		return SlugComparison{}
	}
	setA, setB := tokenSet(tokensA), tokenSet(tokensB)
	common := 0
	for tok := range setA {
		if setB[tok] {
			common++
		}
	}
	left := map[string]bool{}
	right := map[string]bool{}
	for tok := range setA {
		if !setB[tok] {
			left[tok] = true
		}
	}
	for tok := range setB {
		if !setA[tok] {
			right[tok] = true
		}
	}
	// Inspect all unmatched prefix pairs, including ones greedy matching
	// would consume in a different order after swapping the operands.
	veto := false
	paired := 0
	others := sortedKeys(right)
	for _, tok := range sortedKeys(left) {
		matched := false
		for _, other := range others {
			if !tokenEquivalent(tok, other) {
				continue
			}
			if !safeTopicVariant(tok, other) {
				veto = true
			}
			if !matched && right[other] {
				delete(right, other)
				paired++
				matched = true
			}
		}
	}
	intersection := common + paired
	union := len(setA) + len(setB) - intersection
	jaccard, containment := 0.0, 0.0
	if union > 0 {
		jaccard = float64(intersection) / float64(union)
	}
	containment = float64(intersection) / float64(max(1, min(len(setA), len(setB))))
	return SlugComparison{Score: 0.5*jaccard + 0.5*containment, Veto: veto}
}

// Allow only demonstrated variants and trailing prose punctuation. A
// generic suffix rule would silently bless unrelated product identifiers.
func safeTopicVariant(a, b string) bool {
	a = strings.TrimRight(a, ".,:;!?")
	b = strings.TrimRight(b, ".,:;!?")
	return a == b || (a == "deploy" && b == "deployment") || (b == "deploy" && a == "deployment")
}

func isDigits(tok string) bool {
	for _, r := range tok {
		if !unicode.IsDigit(r) {
			return false
		}
	}
	return tok != ""
}

func sortedRuns(values []string) []string {
	out := slices.Clone(values)
	slices.Sort(out)
	return out
}

func tokenSet(tokens []string) map[string]bool {
	set := map[string]bool{}
	for _, tok := range tokens {
		set[tok] = true
	}
	return set
}

func sortedKeys(set map[string]bool) []string {
	keys := make([]string, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// tokenEquivalent counts identical tokens, or one a prefix of the other with
// a shared prefix of at least 4 characters, matching Python's rule.
func tokenEquivalent(x, y string) bool {
	if x == y {
		return true
	}
	shorter, longer := x, y
	if len(y) < len(x) {
		shorter, longer = y, x
	}
	return utf8.RuneCountInString(shorter) >= 4 && strings.HasPrefix(longer, shorter)
}

// Prepare only the right operand of a repeated comparison. SequenceMatcher
// handles popular characters asymmetrically, after truncation to phraseLimit.
func prepareText(text string) features {
	f := analyze(text)
	f.positions = phrasePositions(f.normalized[:min(phraseLimit, len(f.normalized))])
	return f
}

func (a features) similarity(b features) float64 {
	var work matcher
	return work.similarity(a, b)
}

func (work *matcher) similarity(a, b features) float64 {
	return work.similarityAbove(a, b, 0)
}

// The phrase term contributes at most 0.20. For threshold-only comparisons
// the offline audit can skip that expensive step without changing membership.
func (work *matcher) similarityAbove(a, b features, floor float64) float64 {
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
	base := 0.45*jaccard + 0.35*containment
	if base+0.20 < floor {
		return 0
	}
	x, y := a.normalized, b.normalized
	var phrase float64
	if 0.20*(float64(2*min(len(x), len(y)))/float64(len(x)+len(y))) >= 0.005 {
		phrase = work.ratio(x[:min(phraseLimit, len(x))], y[:min(phraseLimit, len(y))], b.positions)
	}
	return min(1, base+0.20*phrase)
}

func phrasePositions(b []rune) map[rune][]int {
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
	return positions
}

// One matcher per query. The stamp advances across comparisons so a cell
// from any previous string can never extend a match in the current one.
type matcher struct {
	sizes, stamp []int
	generation   int
}

// ratio matches difflib.SequenceMatcher(None, a, b).ratio(), including
// its asymmetric popular-character rule and earliest-start tie breaking.
func (work *matcher) ratio(a, b []rune, positions map[rune][]int) float64 {
	if len(a)+len(b) == 0 {
		return 1
	}
	if positions == nil {
		positions = phrasePositions(b)
	}
	if len(work.sizes) <= len(b) {
		work.sizes = make([]int, len(b)+1)
		work.stamp = make([]int, len(b)+1)
	}
	type span struct{ lo, hi, start, end int }
	stack := []span{{0, len(a), 0, len(b)}}
	matches := 0
	// Last row plus one identifies live cells without clearing a length-b
	// array on every character. A new span gets its own row generation.
	sizes, stamp := work.sizes, work.stamp
	generation := work.generation + 1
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
	work.generation = generation
	return float64(2*matches) / float64(len(a)+len(b))
}

// Lower applies the full Unicode lowercase mapping, matching str.lower().
func Lower(text string) string { return cases.Lower(language.Und).String(text) }

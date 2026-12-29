package recall

import (
	"context"
	"math"
	"slices"
	"strings"

	"github.com/aspotton/infinitum/internal/store"
)

// BuildClusters computes connected components of a bounded, oldest-first
// topic page. Keep the input order for lexical comparison (like difflib),
// then order both members and components by ID for stable proposal indices.
func BuildClusters(ctx context.Context, page []store.Memory, vectors map[string][]float32, lexical, semantic float64) ([][]store.Memory, error) {
	parent := make([]int, len(page))
	prepared := make([]features, len(page))
	for i, m := range page {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		parent[i] = i
		prepared[i] = prepareText(m.Content)
	}
	root := func(i int) int {
		for i != parent[i] {
			parent[i] = parent[parent[i]]
			i = parent[i]
		}
		return i
	}
	var work matcher
	for i, a := range page {
		for j := i + 1; j < len(page); j++ {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			b := page[j]
			if a.Type != b.Type || a.Topic != b.Topic || root(i) == root(j) {
				continue
			}
			if work.similarity(prepared[i], prepared[j]) >= lexical || semanticEdge(vectors[a.ID], vectors[b.ID], semantic) {
				parent[root(j)] = root(i)
			}
		}
	}
	groups := map[int][]store.Memory{}
	for i, m := range page {
		r := root(i)
		groups[r] = append(groups[r], m)
	}
	var result [][]store.Memory
	for _, group := range groups {
		if len(group) < 2 {
			continue
		}
		slices.SortFunc(group, func(a, b store.Memory) int { return strings.Compare(a.ID, b.ID) })
		result = append(result, group)
	}
	slices.SortFunc(result, func(a, b []store.Memory) int { return strings.Compare(a[0].ID, b[0].ID) })
	return result, nil
}

// Only like-dimensional, nonzero vectors from the selected model can
// authorize a semantic edge. Lexical matches remain available independently.
func semanticEdge(a, b []float32, threshold float64) bool {
	if len(a) == 0 || len(a) != len(b) {
		return false
	}
	var dot, aa, bb float64
	for i, v := range a {
		x, y := float64(v), float64(b[i])
		dot += x * y
		aa += x * x
		bb += y * y
	}
	return aa > 0 && bb > 0 && dot/(math.Sqrt(aa)*math.Sqrt(bb)) >= threshold
}

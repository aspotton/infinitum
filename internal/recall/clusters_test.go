package recall

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/aspotton/infinitum/internal/store"
)

func TestClusterDeterminismAndGuards(t *testing.T) {
	var page []store.Memory
	for _, id := range []string{"z", "y", "c", "b", "a", "f", "x", "g"} {
		page = append(page, store.Memory{ID: id, Type: "fact", Content: "unrelated " + id})
	}
	page[0].Content = page[1].Content
	page[5].Type = "preference"
	page[6].Topic = "other"
	v := map[string][]float32{"a": {1, 0}, "b": {.8, .6}, "c": {.28, .96}, "f": {1, 0}, "g": {1}, "x": {1, 0}}
	for range 2 {
		groups, err := BuildClusters(t.Context(), page, v, .99, .75)
		if err != nil || len(groups) != 2 {
			t.Fatal(groups, err)
		}
		for i, expected := range []string{"abc", "yz"} {
			var ids string
			for _, m := range groups[i] {
				ids += m.ID
			}
			if ids != expected {
				t.Fatal(ids)
			}
		}
		slices.Reverse(page)
	}
	if semanticEdge([]float32{0}, []float32{0}, 0) {
		t.Fatal("zero vector formed edge")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := BuildClusters(ctx, page, v, .5, .5); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

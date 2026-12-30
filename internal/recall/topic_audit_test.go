package recall

import (
	"testing"

	"github.com/aspotton/infinitum/internal/store"
)

func TestCompareTopics(t *testing.T) {
	rows := []store.TopicSample{
		{Type: "fact", Topic: "a", Content: "Test the new system", Model: "m", Vector: []float32{1, 0}},
		{Type: "fact", Topic: "b", Content: "Test the new system.", Model: "other", Vector: []float32{1, 0}},
		{Type: "fact", Topic: "c", Content: "Test the new system", Model: "m", Vector: []float32{1}},
		{Type: "fact", Topic: "a", Content: "Test the new system", Model: "m", Vector: []float32{1, 0}},
		{Type: "goal", Topic: "d", Content: "Test the new system", Model: "m", Vector: []float32{1, 0}},
	}
	for _, floor := range []float64{.01, .65, .86, 1, LexicalSimilarity(rows[0].Content, rows[1].Content)} {
		pairs := 0
		err := CompareTopics(t.Context(), rows, floor, .90, func(i, j int, comparable, lex, sem bool) {
			pairs++
			if i >= j || i == 4 || j == 4 || rows[i].Topic == rows[j].Topic || comparable || sem || lex != (LexicalSimilarity(rows[i].Content, rows[j].Content) >= floor) {
				t.Fatalf("pair %d %d, floor %v", i, j, floor)
			}
		})
		if err != nil || pairs != 5 {
			t.Fatalf("%v, %d pairs", err, pairs)
		}
	}
}

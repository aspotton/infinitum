package recall

import (
	"context"

	"github.com/aspotton/infinitum/internal/store"
)

// CompareTopics visits unordered, same-type, cross-topic pairs once. Keep the
// newer text on the left, as in a new proposal against an existing memory.
// There is no transitive expansion or ranking. Never compare embedding spaces.
func CompareTopics(ctx context.Context, sample []store.TopicSample, lexical, semantic float64, visit func(newer, older int, comparable, lex, sem bool)) error {
	prepared := make([]features, len(sample))
	for i, row := range sample {
		if err := ctx.Err(); err != nil {
			return err
		}
		prepared[i] = prepareText(row.Content)
	}
	var work matcher
	for i, a := range sample {
		for j := i + 1; j < len(sample); j++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			b := sample[j]
			if a.Type != b.Type || a.Topic == b.Topic {
				continue
			}
			vectors := a.Model == b.Model && len(a.Vector) > 0 && len(a.Vector) == len(b.Vector)
			lex := work.similarityAbove(prepared[i], prepared[j], lexical) >= lexical
			sem := vectors && semanticEdge(a.Vector, b.Vector, semantic)
			visit(i, j, vectors, lex, sem)
		}
	}
	return ctx.Err()
}

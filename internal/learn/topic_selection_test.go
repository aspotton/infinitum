package learn

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/recall"
	"github.com/aspotton/infinitum/internal/store"
)

func TestTopicRanking(t *testing.T) {
	cfg := config.Defaults()
	m := cfg.Memory
	if selectionLimit(m) != 50 {
		t.Fatal("ranking changed the search candidate ceiling")
	}
	counts := []store.TopicCount{{Topic: "already-shown", Count: 100}}
	for i := range 40 {
		counts = append(counts, store.TopicCount{Topic: fmt.Sprintf("catalog-%02d", i), Count: 2})
	}
	for _, name := range []string{"juniper-deploy", "rare-name", "other-match", "unrelated"} {
		counts = append(counts, store.TopicCount{Topic: name, Count: 1})
	}
	hits := make([]recall.Hit, nearbyLimit)
	for i := range hits {
		hits[i].Memory.Topic = "already-shown"
	}
	baseline := frequencyNames(counts, hits, 40)
	hits = append(hits,
		recall.Hit{Memory: store.Memory{Topic: "unrelated"}, Score: 1, Project: 1},
		recall.Hit{Memory: store.Memory{Topic: "inactive"}, Lexical: 1},
		recall.Hit{Memory: store.Memory{Topic: "already-shown"}, Lexical: 1},
		recall.Hit{Memory: store.Memory{Topic: "rare-name"}, Semantic: .92},
		recall.Hit{Memory: store.Memory{Topic: "rare-name"}, Lexical: .83},
		recall.Hit{Memory: store.Memory{Topic: "other-match"}, Lexical: .75},
	)
	ranked := rankedNames(m, counts, hits, "Check Juniper deploy.", baseline)
	if !slices.Equal(ranked, append([]string{"juniper-deploy", "rare-name", "other-match"}, baseline[:37]...)) {
		t.Fatalf("wrong ranked list %v", ranked)
	}
	if got := rankedNames(m, counts, hits[:nearbyLimit], "Check JuniperX deploy.", baseline); !slices.Equal(got, baseline) {
		t.Fatalf("matched a partial project name: %v", got)
	}
	m.PromptTopics = 0
	if len(rankedNames(m, counts, hits, "juniper-deploy", nil)) != 0 || selectionLimit(m) != nearbyLimit {
		t.Fatal("disabled list populated")
	}
	for _, tokenizer := range []string{"fallback", "cl100k_base"} {
		engine, err := recall.New(nil, cfg, time.Time{}, tokenizer)
		if err != nil {
			t.Fatal(err)
		}
		render := func(names []string) string {
			return extractionPrompt(nil, names, requestContext{}, "Check Juniper deploy.", "", "")
		}
		selected := fitNames(engine, render, baseline, ranked)
		if len(selected) > 40 || selected[0] != "juniper-deploy" {
			t.Fatal(selected)
		}
		a, _ := engine.TextTokens(render(baseline))
		b, _ := engine.TextTokens(render(selected))
		if b > a {
			t.Fatalf("budget increase %s %d > %d", tokenizer, b, a)
		}
		ranked[0], ranked[1] = strings.Repeat("界", 256), strings.Repeat("Q", 256)
		if got := fitNames(engine, render, baseline, ranked); !slices.Equal(got, baseline) {
			t.Fatal("overlong promotions displaced baseline")
		}
		ranked[0], ranked[1] = "juniper-deploy", "rare-name"
	}
}

func TestRelevancePromptDoesNotAddEmbeddingCalls(t *testing.T) {
	for _, mode := range []string{"frequency", "default"} {
		f := newFixture(t, false, func(fx *fixture, s *scripted) {
			if mode == "frequency" {
				fx.cfg.Learning.TopicSelection = mode
			}
			fx.cfg.Embeddings.Enabled = true
			fx.cfg.Embeddings.Model = "emb"
			fx.cfg.Memory.PromptTopics = 2
			for i, topic := range []string{"catalog-first", "catalog-second", "zen-rollout"} {
				seedMemory(t, fx.db, fmt.Sprint("m", i), "fact", topic, "An unrelated observation.")
			}
		})
		if _, err := f.learner.Learn(t.Context(), f.payload(t, "Zen rollout", "Received.")); err != nil {
			t.Fatal(err)
		}
		body := f.srv.modelBody(t, 1)
		text := fmt.Sprint(body["messages"])
		if !slices.Equal(f.srv.paths, []string{"/v1/embeddings", "/v1/chat/completions"}) {
			t.Fatalf("extra provider calls %v", f.srv.paths)
		}
		if strings.Contains(text, "- zen-rollout\n") != (mode == "default") {
			t.Fatalf("%s: %s", mode, text)
		}
	}
}

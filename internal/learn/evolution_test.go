package learn

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/recall"
	"github.com/aspotton/infinitum/internal/store"
)

func TestEvolutionDecisionGuards(t *testing.T) {
	l := &Learner{cfg: config.Defaults(), now: time.Now}
	old := store.Memory{ID: "a", Status: "active", Topic: "deploy", Type: "fact", Content: "Juniper uses Podman for staging."}
	other := old
	other.ID = "b"
	shown := map[string]store.Memory{"a": old, "b": other}
	base := candidate{Topic: old.Topic, Type: old.Type, Content: old.Content, Hint: "new"}
	hits := []recall.Hit{{Memory: old, Score: .95, Semantic: .99}}
	check := func(c candidate, h []recall.Hit, want store.ChangeKind, method string, n int) {
		t.Helper()
		got, skip := l.decide(c, h, shown, requestContext{}, nil, nil)
		if skip || got.Kind != want || len(got.Targets) != n || (method != "" && got.Evidence["method"] != method) {
			t.Fatalf("unexpected decision %+v skip=%t", got, skip)
		}
	}
	check(base, hits, store.Reinforce, "lexical_equivalence", 1)
	c := base
	c.Content = "For previews the application is shipped as a container."
	check(c, hits, store.Reinforce, "semantic_equivalence", 1)
	c.Type = "preference"
	check(c, hits, store.Create, "", 0)
	c = base
	c.Topic = "other"
	check(c, hits, store.Create, "", 0)
	c.Hint = "reinforce"
	c.Reinforces = &other.ID
	named := append(hits, recall.Hit{Memory: other, Score: .6, Semantic: .75})
	c.Content = "Preview hosts run the app in containers."
	check(c, named, store.Reinforce, "model_targeted_reinforce", 1)
	// The named memory disappeared between extraction and re-matching.
	noMatch, _ := l.decide(c, nil, shown, requestContext{}, nil, nil)
	if noMatch.Kind != store.Create || noMatch.Confirmation == nil || noMatch.Confirmation.ID != other.ID {
		t.Fatal("lost the prompt version when a named fact disappeared")
	}
	changed := other
	changed.Content = "Staging moved."
	updated, _ := l.decide(c, []recall.Hit{{Memory: changed, Semantic: .99}}, shown, requestContext{}, nil, nil)
	if updated.Kind != store.Reinforce || updated.Targets[0].Content != other.Content {
		t.Fatal("checked against the new wording instead of the prompt")
	}
	named[1].Score = .52
	check(c, named, store.Create, "", 0)
	named[1].Score = .95
	named[1].Semantic = .2
	check(c, named, store.Create, "", 0)
	c = base
	c.Hint = "supersede"
	c.Supersedes = []string{old.ID}
	c.Content += " Deployed by CI."
	check(c, hits, store.Refine, "refine", 1)
	c.Supersedes = []string{"a", "a", "never-shown"}
	check(c, hits, store.Refine, "refine", 1)
	c.Supersedes = []string{old.ID}
	c.Topic = "unrelated"
	check(c, hits, store.Create, "", 0)
	c.Explicit = true
	check(c, hits, store.Replace, "", 1)
	c.Supersedes = []string{"not-in-prompt"}
	check(c, hits, store.Create, "", 0)
	c.Type = "preference"
	c.Explicit = false
	c.Topic = old.Topic
	c.Supersedes = []string{"a"}
	check(c, hits, store.Create, "", 0)
	c.Type = old.Type
	c.Supersedes = []string{"a", "b"}
	check(c, hits, store.Replace, "", 2)
	c.Content = "Unrelated music preference."
	check(c, hits, store.Create, "", 0)
	c = base
	c.Explicit = true
	check(c, hits, store.Create, "", 0)
}

func TestEvolutionEnrollmentCannotBeSwapped(t *testing.T) {
	f := newFixture(t, false, func(f *fixture, _ *scripted) { f.cfg.Learning.Evolve = true })
	raw := f.payload(t, "message", "answer")
	_, err := f.learner.LearnEnrolled(t.Context(), raw, "another-request")
	if !errors.Is(err, ErrProvenance) || len(f.srv.paths) != 0 {
		t.Fatal(err, f.srv.paths)
	}
}

func TestEvolutionSameResponseCorrectionWins(t *testing.T) {
	f := newFixture(t, false, func(f *fixture, _ *scripted) { f.cfg.Learning.Evolve = true })
	seedMemory(t, f.db, "a", "fact", "deploy", "Juniper uses Podman on staging.")
	old, err := f.db.Detail("a")
	if err != nil {
		t.Fatal(err)
	}
	proposals := []any{
		map[string]any{"content": old.Content, "topic": "deploy", "operation_hint": "reinforce", "reinforces_memory_id": "a"},
		map[string]any{"content": "Juniper now uses Nomad instead.", "topic": "deploy", "operation_hint": "supersede", "supersedes_memory_ids": []any{"a"}, "explicit_correction": true},
	}
	res := f.learner.evolutionResult("r", "test", proposals, nil, []recall.Hit{{Memory: old.Memory}}, requestContext{}, nil, nil)
	plan, err := res.Evolution(t.Context())
	if err != nil || len(plan.Changes) != 1 || plan.Changes[0].Kind != store.Replace || plan.Duplicates != 1 {
		t.Fatal(plan, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = res.Evolution(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestEvolutionScoreJSON(t *testing.T) {
	raw, err := json.Marshal(evidence("refine", "supersede", requestContext{User: "u"}, 1))
	if err != nil || string(raw) != `{"lexical_similarity":1.0000,"method":"refine","operation_hint":"supersede","request_context":{"user_id":"u"}}` {
		t.Fatal(string(raw), err)
	}
}

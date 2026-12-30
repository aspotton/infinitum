package learn

import (
	"testing"
	"time"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/recall"
	"github.com/aspotton/infinitum/internal/store"
)

func TestTopicPrefixCollision(t *testing.T) {
	for _, pair := range [][2]string{
		{"juniper-deploy", "juniperx-deploy"},
		{"NORTH / Deploy", "northwind_deployment"},
		{"praector-project-build-release-production-deploy-pipeline", "praectorx-project-build-release-production-deploy-pipeline"},
		{"bluejay-v1", "bluejay-v2"},
	} {
		for _, p := range [][2]string{pair, {pair[1], pair[0]}} {
			old, proposal := p[0], p[1]
			counts := []store.TopicCount{{Topic: old, Count: 99}, {Topic: proposal, Count: 1}}
			for _, floor := range []float64{0, .85, 1} {
				if got := canonicalTopic(proposal, counts, floor); got != proposal {
					t.Errorf("%q incorrectly filed under %q at %v", proposal, got, floor)
				}
			}
		}
	}
	// Legitimate variants must still choose by count, then age, then name.
	counts := []store.TopicCount{{Topic: "web-app-deploy", Count: 2, Earliest: "b"},
		{Topic: "web-app-deployment", Count: 2, Earliest: "a"}, {Topic: "app-web-deploy", Count: 2, Earliest: "a"},
		{Topic: "webx-app-deploy", Count: 40, Earliest: "a"}}
	if got := canonicalTopic("web app deployment", counts, .85); got != "app-web-deploy" {
		t.Fatal(got)
	}
}

func TestTopicPrefixHints(t *testing.T) {
	l := &Learner{cfg: config.Defaults(), now: time.Now}
	for _, pair := range [][2]string{{"juniper", "juniperx"}, {"juniperx", "juniper"}} {
		old := store.Memory{ID: "a", Topic: pair[0] + "-deploy", Type: "fact", Content: "Run the staging deployment using Podman", Status: "active"}
		hits := []recall.Hit{{Memory: old, Semantic: 1, Score: 1}}
		shown := map[string]store.Memory{"a": old}
		for _, hint := range []string{"new", "reinforce", "supersede", "correction"} {
			c := candidate{Topic: pair[1] + "-deploy", Type: old.Type, Content: old.Content, Hint: hint}
			want := store.Create
			switch hint {
			case "reinforce":
				c.Reinforces = &old.ID
			case "supersede", "correction":
				c.Hint = "supersede"
				c.Supersedes = []string{old.ID}
				if hint == "correction" {
					c.Explicit = true
					want = store.Replace
				}
			}
			change, skip := l.decide(c, hits, shown, requestContext{}, nil, nil)
			if skip || change.Kind != want || change.Row.Topic != c.Topic {
				t.Errorf("%s from %s to %s: got %+v skip=%t", hint, c.Topic, old.Topic, change, skip)
			}
		}
	}
}

func TestCreateOnlyPrefixCollision(t *testing.T) {
	const text = "The deployment service runs on the staging cluster."
	f := newFixture(t, false, func(fx *fixture, s *scripted) {
		seedMemory(t, fx.db, "mem-a", "fact", "juniper-deploy", text)
		s.chats = []reply{{200, extractionResponse(map[string]any{"topic": "juniperx-deploy", "content": text})}}
	})
	res, err := f.learner.Learn(t.Context(), f.payload(t, text, "Confirmed."))
	if err != nil || len(res.Writes) != 1 || res.Writes[0].Topic != "juniperx-deploy" {
		t.Fatalf("lost a distinct project in create-only mode: %+v %v", res, err)
	}
}

package learn

import (
	"testing"
	"time"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/recall"
	"github.com/aspotton/infinitum/internal/store"
)

const (
	forward = "Forward Twilio calls to Mitel"
	reverse = "Forward Mitel calls to Twilio"
)

func TestConflictDecisions(t *testing.T) {
	l := &Learner{cfg: config.Defaults(), now: time.Now}
	for _, pair := range [][2]string{
		{forward, reverse},
		{"Relay calls from PBX to Gateway.", "Relay calls to PBX from Gateway."},
		{"Staging → Production", "Staging <- Production"},
		{"Use the stable configuration.", "Don't use the stable configuration."},
		{"The system may send messages.", "The system can’t send messages."},
		{"The service has no access.", "The service has access."},
		{"The authorized port is 7412.", "The authorized port is 9635."},
		{"Use v1.2 for production.", "Use v2.1 for production."},
		{"Review on 2026-01-02.", "Review on 2026-02-01."},
	} {
		for i, existing := range pair {
			old := store.Memory{ID: "a", Type: "fact", Topic: "demo", Content: existing, Status: "active"}
			shown := map[string]store.Memory{old.ID: old}
			hits := []recall.Hit{{Memory: old, Score: 1, Semantic: 1}}
			c := candidate{Type: old.Type, Topic: old.Topic, Content: pair[1-i]}
			for _, hint := range []string{"new", "reinforce", "supersede"} {
				c.Hint = hint
				if hint == "reinforce" {
					c.Reinforces = &old.ID
				}
				if hint == "supersede" {
					c.Reinforces = nil
					c.Supersedes = []string{old.ID}
				}
				got, skip := l.decide(c, hits, shown, requestContext{}, nil, nil)
				if skip || got.Kind != store.Create || len(got.Targets) != 0 || got.Row.Content != c.Content {
					t.Errorf("%s %q vs %q: skip=%v change=%+v", hint, old.Content, c.Content, skip, got)
				}
			}
			c.Explicit = true
			got, skip := l.decide(c, hits, shown, requestContext{}, nil, nil)
			if skip || got.Kind != store.Replace || len(got.Targets) != 1 || got.Targets[0].ID != old.ID {
				t.Errorf("lost correction %q: %+v", c.Content, got)
			}
		}
	}
}

func TestConflictKeepsConfirmations(t *testing.T) {
	l := &Learner{cfg: config.Defaults(), now: time.Now}
	for _, pair := range [][2]string{
		{forward, "Mitel receives calls from Twilio."},
		{"Route from east to west.", "Route to west from east."},
		{"Don't deploy to staging.", "Never deploy to staging."},
		{"Use port 7412.", "Port 7412 is in use."},
		{"Deploy on Tuesday.", "Deploy on Tuesday at 09:30."},
	} {
		old := store.Memory{ID: "b", Type: "fact", Topic: "deploy", Content: pair[0], Status: "active"}
		c := candidate{Type: old.Type, Topic: old.Topic, Content: pair[1], Hint: "new"}
		got, skip := l.decide(c, []recall.Hit{{Memory: old, Semantic: .99}}, nil, requestContext{}, nil, nil)
		if skip || got.Kind != store.Reinforce {
			t.Errorf("lost positive %q: %+v", pair, got)
		}
	}
	wrong := store.Memory{ID: "a", Type: "fact", Topic: "calls", Status: "active", Content: reverse}
	right := wrong
	right.ID, right.Content = "b", forward
	c := candidate{Type: wrong.Type, Topic: wrong.Topic, Content: forward, Hint: "reinforce", Reinforces: &wrong.ID}
	hits := []recall.Hit{{Memory: wrong, Score: 1, Semantic: 1}, {Memory: right}}
	shown := map[string]store.Memory{"a": wrong, "b": right}
	got, skip := l.decide(c, hits, shown, requestContext{}, nil, nil)
	if skip || got.Kind != store.Reinforce || len(got.Targets) != 1 || got.Targets[0].ID != "b" {
		t.Fatal("conflicting hint hid exact confirmation", got)
	}
	other := right
	other.Content = "The switchboard has a backup power supply."
	ambiguous := []recall.Hit{hits[0], {Memory: other, Score: .99, Semantic: 1}}
	for _, named := range []*string{nil, &wrong.ID} {
		c.Reinforces = named
		got, skip = l.decide(c, ambiguous, shown, requestContext{}, nil, nil)
		if skip || got.Kind != store.Create {
			t.Fatal("veto redirected evidence to an unrelated fact", got)
		}
	}
	c.Topic = "other"
	got, skip = l.decide(c, hits, shown, requestContext{}, nil, nil)
	if skip || got.Kind != store.Create || got.Row.Topic != "other" || got.Confirmation == nil {
		t.Fatal("conflicting hint redirected topic or lost stale-target check", got)
	}
	c.Topic, c.Hint, c.Reinforces, c.Supersedes = "calls", "supersede", nil, []string{"a", "b"}
	got, skip = l.decide(c, hits, shown, requestContext{}, nil, nil)
	if skip || got.Kind != store.Create || len(got.Targets) > 0 {
		t.Fatal("implicit group edited partially", got)
	}
}

func TestConflictDuplicateChecks(t *testing.T) {
	for _, kind := range []string{"fact", "episodic"} {
		f := newFixture(t, false, nil)
		prior := store.MemoryRow{Type: kind, Topic: "routing", Content: forward}
		c := candidate{Type: kind, Topic: "routing", Content: reverse, Hint: "new"}
		if kind == "episodic" {
			c.Topic = "other"
		}
		dup, err := f.learner.isDuplicate(t.Context(), requestContext{}, c, []store.MemoryRow{prior})
		if err != nil || dup {
			t.Fatalf("new %s pending: duplicate=%v err=%v", kind, dup, err)
		}
		if dup, episode := f.learner.pendingDuplicate(c, []store.Change{{Row: prior}}); dup || episode {
			t.Fatalf("evolve %s pending: duplicate=%v episode=%v", kind, dup, episode)
		}
		if kind == "episodic" {
			m := store.Memory{ID: "a", Status: "active", Type: kind, Topic: prior.Topic, Content: forward, Updated: store.ISOTime(f.now)}
			if got, skip := f.learner.decide(c, []recall.Hit{{Memory: m}}, nil, requestContext{}, nil, nil); skip || got.Kind != store.Create {
				t.Fatal("conflicting recent episode suppressed", got)
			}
		}
	}
}

func TestConflictConsolidation(t *testing.T) {
	for _, tc := range []struct {
		first, last, proposed string
		want                  bool
	}{
		{"Cedar listens on 7412.", "Cedar listens on 9635.", "Cedar uses TCP.", true},
		{"Cedar listens on 7412.", "Cedar uses port 7412.", "Cedar uses port 9635.", true},
		{forward, reverse, "Call forwarding is enabled.", true},
		{forward, forward, reverse, true},
		{forward, forward, "Mitel receives calls from Twilio.", false},
	} {
		// The middle member can bridge endpoints with no direct lexical edge.
		groups := [][]store.Memory{{{ID: "a", Content: tc.first}, {ID: "b", Content: "Related details."}, {ID: "c", Content: tc.last}}}
		var plan store.ConsolidationPlan
		selectDecisions(&plan, groups, []any{map[string]any{"cluster_id": float64(0), "survivor_id": "b", "canonical_content": tc.proposed, "conflict": false}})
		if len(plan.Decisions) != 1 || plan.Decisions[0].Conflict != tc.want || (tc.want && plan.Decisions[0].Content != "") {
			t.Errorf("cluster %+v: %+v", tc, plan)
		}
	}
}

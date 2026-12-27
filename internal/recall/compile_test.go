package recall

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/store"
)

func TestMessageOrderAndTools(t *testing.T) {
	var msgs []Message
	err := json.Unmarshal([]byte(`[{"role":"system","content":"ignore"},{"role":"user","content":["a",{"type":"input_text","text":"b"},{"type":"image","text":"ignore"}]},{"role":"assistant","tool_calls":[{"id":"a","function":{"name":"x","arguments":"{}"}}]},{"role":"tool","content":"c"},{"role":"user","content":"d"}]`), &msgs)
	if err != nil {
		t.Fatal(err)
	}
	if s := queryFromMessages(msgs); s != "a\nb\nc\nd" {
		t.Fatal(s)
	}
	cost, err := counter(approximate).messages(msgs)
	repr := "[{'id': 'a', 'function': {'name': 'x', 'arguments': '{}'}}]"
	if err != nil || cost != 30+2+1+1+1+(len(repr)+2)/3 {
		t.Fatalf("tool budget %d: %v", cost, err)
	}
	cfg := config.Defaults().Context
	if injected := inject(msgs, "block", cfg); injected[4].str("content") != "block" {
		t.Fatal("suffix not before final user")
	}
	cfg.Position = "prefix"
	if injected := inject(msgs, "block", cfg); injected[1].str("content") != "block" {
		t.Fatal("prefix not after system")
	}
	if msgs[4].str("content") != "d" {
		t.Fatal("mutated caller messages")
	}
}

func TestTemporalEdges(t *testing.T) {
	date := "2024-03-02"
	m := store.Memory{Until: &date}
	end := time.Date(2024, 3, 2, 23, 59, 59, 0, time.UTC)
	if factor, _ := temporal(m, "current", end, end); factor != 1 {
		t.Fatal("demoted at equality")
	}
	if factor, _ := temporal(m, "current", end, end.Add(time.Second)); factor != .70 {
		t.Fatal("missing demotion")
	}
	if _, ok := temporal(m, "as_of", end, end); ok {
		t.Fatal("upper bound must be exclusive")
	}
}

func TestNoAffinityEligibility(t *testing.T) {
	m := store.Memory{ID: "a", Content: "xyz", Topic: "zzz", Updated: "2026-01-01", Confidence: 1, Importance: 1}
	e := Engine{cfg: config.Defaults(), now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	c := store.Candidate{Memory: m, Origins: []store.Context{{Project: "p", User: "u", CWD: "d"}}, Evidence: 1}
	scorer := newScorer(analyze("alpha"), c.Origins[0], nil)
	if _, ok, err := e.score(c, scorer, nil, false, 1); err != nil || ok {
		t.Fatalf("unsupported memory passed relevance: %v", err)
	}
	c.Memory.Type = "goal"
	if _, ok, err := e.score(c, scorer, nil, false, 1); err != nil || !ok {
		t.Fatalf("authority failed: %v", err)
	}
}

func TestSessionCacheIsolation(t *testing.T) {
	c := new(sessionCache)
	k := key{"chat", "adam", "one"}
	b := Block{IDs: []string{"mem1"}, Tokens: 10}
	c.put(0, k, b)
	b.IDs[0] = "other"
	if _, ok := c.take(0, key{"chat", "adam", "two"}, 10); ok {
		t.Fatal("cross-project cache hit")
	}
	got, ok := c.take(0, k, 10)
	if !ok || got.IDs[0] != "mem1" {
		t.Fatal("lost session")
	}
	if _, ok = c.take(0, k, 9); ok {
		t.Fatal("cached block exceeds budget")
	}
	if _, ok = c.take(0, k, 10); ok {
		t.Fatal("over-budget block retained")
	}
}

func TestRecordingFields(t *testing.T) {
	var messages []Message
	if err := json.Unmarshal([]byte(`[{"role":"user","content":"first"},{"role":"user","content":[{"type":"text","text":"latest<infinitum_memory>hidden</infinitum_memory>"},"next",{"type":"image","text":"omit"}]},{"role":"tool","content":"result"}]`), &messages); err != nil {
		t.Fatal(err)
	}
	if got := LatestUser(messages); got != "latest\nnext" {
		t.Fatal(got)
	}
	if LatestUser(messages[2:]) != "" {
		t.Fatal("used a tool as user text")
	}
	footer := "\n\nDeeper detail is available via the a and b tools using the memory ids above. Never invent another memory tool name."
	if got := StripMemoryBlock("answer" + footer + openBlock + "truncated"); got != "answer" {
		t.Fatal(got)
	}
	if got := StripMemoryBlock("literal <infinitum_memory>"); got != "literal <infinitum_memory>" {
		t.Fatal(got)
	}

	scorer := Engine{cfg: config.Defaults(), tokens: approximate}
	b := Block{Available: 1000}
	hit := Hit{Score: .67, Memory: store.Memory{ID: "a", Type: "fact", Topic: "t", Content: "abc", Confidence: .6, Importance: .8}}
	if err := scorer.render(&b, analyze("abc"), nil, []Hit{hit, hit}); err != nil {
		t.Fatal(err)
	}
	tokens, _ := approximate("[fact | topic=t | confidence=0.60 | importance=0.80 | memory=a]\nabc")
	expected := store.Injection{ID: "a", Score: .67, Tokens: tokens}
	var cache sessionCache
	cache.put(0, key{}, b)
	if len(b.Injections) != 1 || b.Injections[0] != expected {
		t.Fatal(b.Injections)
	}
	b.Injections[0].ID = "mutated"
	for range 2 {
		got, ok := cache.take(0, key{}, 1000)
		if !ok || len(got.Injections) != 1 || got.Injections[0] != expected {
			t.Fatal(got)
		}
		got.Injections[0].Tokens = 0
	}
}

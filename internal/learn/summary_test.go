package learn

import (
	"errors"
	"strings"
	"testing"

	"github.com/aspotton/infinitum/internal/store"
)

func TestSummaryPromptAndFallback(t *testing.T) {
	f := newFixture(t, false, func(f *fixture, s *scripted) {
		cfg := &f.cfg.Learning.Summary
		cfg.Min = 2
		cfg.Bootstrap = 2
		cfg.Context = 1
		cfg.Fallback = 2
		cfg.Tokens = 123
		s.chats = []reply{
			{200, contentResponse("First text")},
			{200, contentResponse(" FIRST \n text ")},
			{200, `{"choices":[{"message":{"content":null,"reasoning_content":"hidden","tool_calls":[{"function":{"arguments":"{\"other\":true}"}}]}}]}`},
			{200, `{"choices":[{"message":{"content":[{"type":"reasoning","text":"hidden"},{"type":"text","text":"visible"}]}}]}`},
			{200, `{"choices":[{"message":{"tool_calls":[{"function":{"name":"unused","arguments":"{\"summary\":\"via args\"}"}}]}}]}`},
			{200, `{"choices":[{"message":{"function_call":{"arguments":{"text":"legacy"}}}}]}`},
			{400, "max_tokens"},
		}
	})
	m := store.SummaryMemory{ID: "x", Type: "fact", Status: "active", Content: "new    version"}
	b := &store.SummaryBatch{Topic: "staging", Model: "original", Count: 3, Changed: []store.SummaryMemory{m},
		Active: []store.SummaryMemory{m, {ID: "y", Type: "fact", Content: "second"}, {ID: "z", Type: "fact", Content: "excluded"}}}
	check := func(text string, write, fallback bool) {
		t.Helper()
		got, err := f.learner.Summarize(t.Context(), b)
		if err != nil || got.Text != text || got.Write != write || got.Fallback != fallback {
			t.Fatalf("%+v %v", got, err)
		}
	}
	check("First text", true, false)
	body := f.srv.modelBody(t, 0)
	prompt := mustJSON(body["messages"])
	if body["max_tokens"] != float64(123) || body["model"] != "extract-model" || body["stream"] != false ||
		!strings.Contains(prompt, "2 of 3") || strings.Contains(prompt, "excluded") {
		t.Fatal(body)
	}
	b.Current = "First text"
	check("FIRST \n text", false, false)
	prompt = mustJSON(f.srv.modelBody(t, 1)["messages"])
	if strings.Count(prompt, "new    version") != 1 || !strings.Contains(prompt, "First text") || !strings.Contains(prompt, "second") || strings.Contains(prompt, "excluded") {
		t.Fatal(prompt)
	}
	check("Current active memory state (bounded sample of 2 of 3 active memories):\n- [fact] new version\n- [fact] second", true, true)
	check("visible", true, false)
	check("via args", true, false)
	check("legacy", true, false)
	if _, err := f.learner.Summarize(t.Context(), b); !errors.Is(err, ErrConfig) {
		t.Fatal(err)
	}
	b.Count = 1
	check("", false, false)
	b.Count = 0
	check("", true, false)
	b.Changed = nil
	check("", false, false)
	if len(f.srv.paths) != 7 {
		t.Fatal(f.srv.paths)
	}
}

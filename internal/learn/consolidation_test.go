package learn

import (
	"encoding/json"
	"testing"

	"github.com/aspotton/infinitum/internal/store"
)

func TestConsolidationProposals(t *testing.T) {
	groups := [][]store.Memory{{{ID: "a"}, {ID: "b"}}, {{ID: "x"}, {ID: "y"}}}
	valid := `{"cluster_id":0,"survivor_id":"a","conflict":false,"canonical_content":"combined","members":["x"]}`
	conflict := `{"cluster_id":0,"survivor_id":"b","conflict":true}`
	for _, tc := range []struct {
		entries                    string
		merged, conflicts, skipped int
	}{
		{valid, 1, 0, 0},
		{valid + "," + conflict, 0, 1, 1},
		{conflict + "," + valid, 0, 1, 1},
		{valid + "," + valid, 0, 0, 2},
		{`{},null,{"cluster_id":0.5},{"cluster_id":false},{"cluster_id":3}`, 0, 0, 5},
		{`{"cluster_id":1,"survivor_id":"a","conflict":false,"canonical_content":"x"}`, 0, 0, 1},
		{`{"cluster_id":0,"survivor_id":"a","canonical_content":"x"}`, 0, 0, 1},
		{`{"cluster_id":0,"survivor_id":"a","conflict":false,"canonical_content":" "}`, 0, 0, 1},
	} {
		var entries []any
		if err := json.Unmarshal([]byte("["+tc.entries+"]"), &entries); err != nil {
			t.Fatal(err)
		}
		var p store.ConsolidationPlan
		selectDecisions(&p, groups, entries)
		if p.Skipped != tc.skipped || len(p.Decisions) != tc.merged+tc.conflicts {
			t.Fatal(tc, p)
		}
		for _, d := range p.Decisions {
			if d.Conflict != (tc.conflicts == 1) || len(d.Members) != 2 || d.Members[1] != "b" {
				t.Fatal(d)
			}
		}
	}
	for _, args := range []string{valid, "[" + valid + "]", `{"clusters":[` + valid + `]}`} {
		var reply chatResponse
		raw, _ := json.Marshal(args)
		if err := json.Unmarshal([]byte(`{"choices":[{"message":{"content":"","function_call":{"arguments":`+string(raw)+`}}}]}`), &reply); err != nil {
			t.Fatal(err)
		}
		if entries, ok := consolidationEntries(&reply); !ok || len(entries) != 1 {
			t.Fatal(args, entries)
		}
	}
}

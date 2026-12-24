package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoad(t *testing.T) {
	t.Setenv("TEST_LIMIT", "42")
	p := filepath.Join(t.TempDir(), "config.yaml")
	for _, tc := range []struct {
		yaml  string
		valid bool
	}{
		{"retrieval_weights: {lexical: -9}", false},
		{"context: {inject_position: middle}", false},
		{"memory: {inject_max_memories: 0}", false},
		{"memory:\n  retrieve_candidates: '\x24{TEST_LIMIT:-12}'\ncontext:\n  memory_message_role: \x24{UNSET_ROLE_471:-developer}\nlearning:\n  enabled: true", true},
	} {
		if err := os.WriteFile(p, []byte(tc.yaml), 0600); err != nil {
			t.Fatal(err)
		}
		c, err := Load(p)
		if tc.valid != (err == nil) {
			t.Fatalf("unexpected config result for %s: %v", tc.yaml, err)
		}
		if tc.valid && (c.Memory.Candidates != 42 || c.Context.Role != "developer" || c.Context.Window != 262144) {
			t.Fatalf("unexpected config %+v", c)
		}
	}
}

package recall

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// The golden fixtures in testdata are generated from the pinned Python
// reference (src/infinitum/text.py). They prove byte-parity of the learner
// primitives before canonicalization is built on top (critic D15).
type slugCase struct {
	A, B  string
	Sim   float64 `json:"sim"`
	C     string  `json:"c"`
}

func TestTopicSlugParity(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("testdata", "topic_slug_golden.json"))
	if err != nil {
		t.Fatal(err)
	}
	var cases []slugCase
	if err := json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) < 500 {
		t.Fatal("golden corpus too small", len(cases))
	}
	for i, c := range cases {
		if got := TopicSlugSimilarity(c.A, c.B); got != c.Sim {
			t.Fatalf("case %d (%q,%q): got %v want %v", i, c.A, c.B, got, c.Sim)
		}
		if got := CompactWhitespace(c.A + "\n \t\v\f\r" + c.B + " x y\x1cz"); got != c.C {
			t.Fatalf("compact case %d: got %q want %q", i, got, c.C)
		}
	}
}

package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/aspotton/infinitum/internal/store"
)

func TestHandoffFlags(t *testing.T) {
	source := filepath.Join(t.TempDir(), "empty.db")
	ctx := t.Context()
	if err := store.Initialize(ctx, source); err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	base := []string{"handoff", "--source", source}
	if err := run(ctx, append(base, "--check"), nil, &b); err != nil {
		t.Fatal(err)
	}
	var p store.HandoffPlan
	if err := json.Unmarshal(b.Bytes(), &p); err != nil || len(p.PlanID) != 64 || p.Selected != 0 {
		t.Fatal(err, b.String())
	}
	dst := source + ".next"
	for _, args := range [][]string{
		{}, {"--check", "extra"}, {"--check", "--out", dst}, {"--check", "--confirm", p.PlanID},
		{"--out", dst}, {"--out", dst, "--confirm", p.PlanID}, {"--check", "--model", "worker"},
		{"--check", "--adopt-summaries"}, {"--check", "--adopt-consolidation", "--model", "  "},
		{"--out", dst, "--confirm", p.PlanID, "--adopt-consolidation", "--model", "worker"},
	} {
		b.Reset()
		if err := run(ctx, append(base, args...), nil, &b); err == nil || b.Len() != 0 {
			t.Fatal(args, err, b.String())
		}
		if _, err := os.Stat(dst); !os.IsNotExist(err) {
			t.Fatal("unexpected output", err)
		}
	}
}

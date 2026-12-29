package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/aspotton/infinitum/internal/store"
)

func TestMigrateCommand(t *testing.T) {
	ctx := t.Context()
	source := filepath.Join(t.TempDir(), "source.db")
	dest := source + ".next"
	if err := store.Initialize(ctx, source); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"--check"}, {"--source", source}, {"--source", source, "--out", dest, "--check"},
		{"--source", source, "--check", "extra"}, {"--source", source, "--out", source},
		{"--source", source, "--out", source + "-journal"},
	} {
		var b bytes.Buffer
		if err := run(ctx, append([]string{"migrate"}, args...), nil, &b); err == nil || b.Len() != 0 {
			t.Fatal(args, err, b.String())
		}
	}
	if _, err := os.Stat(dest); !os.IsNotExist(err) {
		t.Fatal("unexpected output file", err)
	}
	var b bytes.Buffer
	if err := run(ctx, []string{"migrate", "--source", source, "--check"}, nil, &b); err != nil {
		t.Fatal(err)
	}
	var plan store.MigrationPlan
	if err := json.Unmarshal(b.Bytes(), &plan); err != nil || !plan.SourceFTS || len(plan.Rows) != 12 {
		t.Fatal(err, b.String())
	}
	b.Reset()
	if err := run(ctx, []string{"migrate", "--source", source, "--out", dest}, nil, &b); err != nil {
		t.Fatal(err)
	}
	var r store.MigrationReport
	if err := json.Unmarshal(b.Bytes(), &r); err != nil || !r.Plan.SourceFTS || !r.Plan.Attribute {
		t.Fatal(err, b.String())
	}
}

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aspotton/infinitum/internal/learn"
	"github.com/aspotton/infinitum/internal/store"
)

func TestTopicAudit(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	path := filepath.Join(dir, "snapshot.db")
	if err := store.Initialize(ctx, path); err != nil {
		t.Fatal(err)
	}
	writer, err := store.OpenRecorder(path)
	if err != nil {
		t.Fatal(err)
	}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := writer.ExecForTest(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	const old = "2025-12-01T00:00:00+00:00"
	const now = "2026-01-01T00:00:00+00:00"
	for _, row := range [][]string{
		{"a", "fact", "hidden-deploy", "Hidden statement", old},
		{"b", "fact", "hidden-deployment", "Hidden statement", now},
		{"c", "episodic", "hidden-deploy", "Hidden statement", now},
		{"d", "decision", "hidden-version-1", "Hidden port 123", old},
		{"e", "decision", "hidden-version-2", "Hidden port 456", now},
		{"f", "hidden-custom", "hidden-unknown", "Hidden statement", "bad"},
		{"g", "fact", "", "Hidden statement", now},
		{"h", "fact", "hidden-deploy", "Hidden statement", now},
		{"i", "fact", "hidden-long", strings.Repeat("a", 4097), now},
	} {
		exec(`INSERT INTO memories(id,memory_type,topic,content,created_at,updated_at)
           VALUES(?,?,?,?,?,?)`, "hidden-"+row[0], row[1], row[2], row[3], row[4], row[4])
	}
	exec("UPDATE memories SET status='archived' WHERE id='hidden-h'")
	exec("INSERT INTO topics VALUES('hidden-deploy','hidden summary',2,?)", now)
	exec("INSERT INTO meta VALUES('topic_canonicalization_done','hidden'),('consolidation:last:hidden-deploy',?)", now)
	exec(`INSERT INTO memory_embeddings VALUES
        ('hidden-a','hidden',1,x'00000000',?),
        ('hidden-b','hidden',1,x'0000807f',?),
        ('hidden-d','hidden',1,x'0000803f',?),
        ('hidden-e','hidden',1,x'0000803f',?)`, now, now, now, now)
	if err = writer.Close(); err != nil {
		t.Fatal(err)
	}
	config := filepath.Join(dir, "trial.yaml")
	if err = os.WriteFile(config, []byte("memory:\n  topic_canonicalization_prompt_topics: 1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("INFINITUM_CONFIG", filepath.Join(dir, "unreadable.yaml"))
	read := func() []byte {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	before := read()
	args := []string{"topic-audit", "--snapshot", path}
	audit := func(flags ...string) (learn.TopicAudit, string) {
		t.Helper()
		var out bytes.Buffer
		if err := run(ctx, append(args, flags...), nil, &out); err != nil {
			t.Fatal(err)
		}
		var r learn.TopicAudit
		if err := json.Unmarshal(out.Bytes(), &r); err != nil {
			t.Fatal(err)
		}
		return r, out.String()
	}
	r, raw := audit("--since", "2025-12-31T19:00:00-05:00", "--config", config)
	if strings.Contains(strings.ToLower(raw), "hidden") || strings.Contains(raw, "private_review") {
		t.Fatal("private data in aggregate report")
	}
	if r.Active != 8 || r.Unnamed != 1 || r.Topics != 6 || r.Singleton != 5 || r.Sizes.Small != 1 || r.Summaries != 1 || !r.Backfill ||
		r.Changes.Zero != 1 || r.Changes.One != 5 || r.ByType["episodic"].Named != 1 || r.ByType["fact"].Singleton != 3 || r.ByType["other"].Named != 1 {
		t.Fatalf("inventory %+v", r)
	}
	if c := r.Cohorts; c == nil || c.Both != 1 || c.Unknown != 1 || c.Unclassified != 1 || c.Recent != 4 || c.Earlier != 2 || c.OnlyRecent != 3 || c.OnlyEarlier != 1 {
		t.Fatalf("creation groups %+v", c)
	}
	p := r.Pairs
	if p.Sampled != 7 || p.SkippedText != 1 || p.WithVector != 2 || p.Compared != 2 || p.Comparable != 1 ||
		p.Exact != 1 || p.Lexical != 1 || p.Semantic != 1 || p.Candidates != 2 || p.Conflicts != 1 || p.AtFloor != 1 ||
		p.Singletons != 3 || p.OutsideList != 1 || p.PromptTopics != 1 {
		t.Fatalf("pairs %+v", p)
	}
	limited, _ := audit("--limit", "2")
	if limited.Active != 8 || limited.Pairs.Outside != 5 || limited.Pairs.Sampled != 2 || limited.Pairs.PromptTopics != 40 || limited.Cohorts != nil {
		t.Fatal(limited)
	}
	local, s := audit("--review", "1")
	_, again := audit("--review", "1")
	if !strings.Contains(s, "Hidden statement") || len(local.Review) != 1 || s != again {
		t.Fatal("local review not deterministic or bounded")
	}
	for _, extra := range [][]string{{"--limit", "0"}, {"--limit", "2501"}, {"--review", "-1"}, {"--review", "51"}, {"--since", "invalid"}, {"extra"}} {
		if err = run(ctx, append(args, extra...), nil, io.Discard); err == nil {
			t.Fatal("accepted", extra)
		}
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err = run(cancelled, args, nil, io.Discard); err == nil {
		t.Fatal("ignored cancellation")
	}
	if !bytes.Equal(before, read()) {
		t.Fatal("changed snapshot")
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		if err = os.WriteFile(path+suffix, nil, 0600); err != nil {
			t.Fatal(err)
		}
		if err = run(ctx, args, nil, io.Discard); err == nil {
			t.Fatal("accepted sidecar")
		}
		if err = os.Remove(path + suffix); err != nil {
			t.Fatal(err)
		}
	}
}

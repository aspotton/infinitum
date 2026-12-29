package main

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestServeRequiresOneInput(t *testing.T) {
	for _, args := range [][]string{nil, {"--source", "a", "--snapshot", "b"},
		{"--source", "a", "--record-db", "b"}, {"--snapshot", "a", "--record-db", "b"}} {
		if err := serve(t.Context(), args, io.Discard); err == nil || !strings.Contains(err.Error(), "exactly one") {
			t.Fatal("accepted ambiguous or missing database", err)
		}
	}
}

func TestServeTestIDsRequiresNow(t *testing.T) {
	for _, args := range [][]string{{"--snapshot", "unused.db", "--test-ids"}, {"--source", "unused.db", "--test-ids"}} {
		err := serve(t.Context(), args, io.Discard)
		if err == nil || !strings.Contains(err.Error(), "--test-ids requires --now") {
			t.Fatal("accepted --test-ids without --now", err)
		}
	}
	if err := serve(t.Context(), []string{"--snapshot", "unused.db", "--test-ids", "--now", "0001-01-01T00:00:00Z"}, io.Discard); err == nil || !strings.Contains(err.Error(), "zero time") {
		t.Fatal("accepted the unpinned clock sentinel", err)
	}
	if err := serve(t.Context(), []string{"--snapshot", "unused.db", "--now", "not-a-time"}, io.Discard); err == nil {
		t.Fatal("accepted an unparseable --now")
	}
}

func TestTrialUsesPrivateSnapshot(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	t.Setenv("INFINITUM_CONFIG", "")
	file := filepath.Join(dir, "live.db")
	db, err := sql.Open("sqlite", file)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = db.Exec(`
    PRAGMA journal_mode=WAL;
    PRAGMA wal_autocheckpoint=0;
    CREATE TABLE memories(valid_until TEXT,status TEXT,memory_type TEXT DEFAULT 'fact',topic TEXT,created_at TEXT);
    CREATE TABLE events(content_blob BLOB,session_id TEXT,event_type TEXT,metadata_json TEXT,created_at TEXT);
    CREATE TABLE memory_observations(session_id TEXT);
    INSERT INTO memories(status) VALUES ('active');`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(file + "-wal"); err != nil {
		t.Fatal(err)
	}
	logs, w := io.Pipe()
	defer logs.Close()
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, []string{"--source", file, "--listen", "127.0.0.1:0"}, w)
		w.Close()
	}()
	var addr string
	scanner := bufio.NewScanner(logs)
	for scanner.Scan() {
		if strings.Contains(scanner.Text(), "listening on ") {
			addr = strings.Fields(scanner.Text())[4]
			break
		}
	}
	if addr == "" {
		t.Fatal("failed to serve", <-done)
	}
	if _, err := db.Exec("INSERT INTO memories(status) VALUES ('active')"); err != nil {
		t.Fatal(err)
	}
	client := http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get("http://" + addr + "/status")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var state struct {
		Active   int  `json:"active_memories"`
		ReadOnly bool `json:"read_only"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&state); err != nil || state.Active != 1 || !state.ReadOnly {
		t.Fatal(state, err)
	}
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if files, _ := filepath.Glob(filepath.Join(dir, "infinitum-serve-*")); len(files) > 0 {
		t.Fatalf("leftovers %v", files)
	}
	var n int
	if err := db.QueryRow("SELECT count(*) FROM memories").Scan(&n); err != nil || n != 2 {
		t.Fatal("source changed", n, err)
	}
}

func TestWorkersRequireRecorder(t *testing.T) {
	for _, mode := range []string{"--snapshot", "--source"} {
		err := serve(t.Context(), []string{mode, "does-not-exist", "--job-workers", "1"}, io.Discard)
		if err == nil || !strings.Contains(err.Error(), "--job-workers requires --record-db") {
			t.Fatal(mode, err)
		}
	}
}

func TestServeLearnNewValidation(t *testing.T) {
	t.Setenv("INFINITUM_CONFIG", "")
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--learn-new"}, "exactly one"},
		{[]string{"--snapshot", "unused.db", "--learn-evolve"}, "--learn-evolve requires --record-db"},
		{[]string{"--record-db", "unused.db", "--learn-evolve"}, "positive --job-workers"},
		{[]string{"--record-db", "unused.db", "--learn-new", "--learn-evolve"}, "select either"},
		{[]string{"--snapshot", "unused.db", "--learn-new"}, "--learn-new requires --record-db"},
		{[]string{"--source", "unused.db", "--learn-new"}, "--learn-new requires --record-db"},
		{[]string{"--record-db", "unused.db", "--learn-new"}, "positive --job-workers"},
		{[]string{"--record-db", "unused.db", "--job-workers", "0", "--learn-new"}, "positive --job-workers"},
		{[]string{"--record-db", "unused.db", "--job-workers", "-1", "--learn-new"}, "positive --job-workers"},
	} {
		err := serve(t.Context(), tc.args, io.Discard)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%v: %v does not mention %q", tc.args, err, tc.want)
		}
	}
	dir := t.TempDir()
	disabled := filepath.Join(dir, "off.yaml")
	if err := os.WriteFile(disabled, []byte("learning:\n  enabled: false\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("INFINITUM_CONFIG", disabled)
	// An unreadable record path still hits the learning gate first: the
	// rejection provably happens before any database is opened.
	err := serve(t.Context(), []string{"--record-db", filepath.Join(dir, "absent.db"), "--job-workers", "1", "--learn-new"}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "learning.enabled") {
		t.Fatalf("YAML gate: %v", err)
	}
}

func TestServeSummaryGate(t *testing.T) {
	t.Setenv("INFINITUM_CONFIG", "")
	for _, tc := range []struct {
		yaml   string
		evolve bool
		want   string
	}{
		{"", false, "requires --learn-evolve"},
		{"topic_summaries: false", true, "requires learning.topic_summaries"},
		{"topic_summary_max_changed_memories: 0", true, "invalid topic summary"},
		{"topic_summary_debounce_seconds: .nan", true, "invalid topic summary"},
		{"topic_summary_context_memories: -1", true, "invalid topic summary"},
		{"topic_summary_fallback_memories: 257", true, "invalid topic summary"},
	} {
		dir := t.TempDir()
		config := filepath.Join(dir, "cfg.yaml")
		if err := os.WriteFile(config, []byte("learning:\n  enabled: true\n  "+tc.yaml+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
		args := []string{"--config", config, "--record-db", filepath.Join(dir, "absent.db"), "--job-workers", "1", "--topic-summaries"}
		if tc.evolve {
			args = append(args, "--learn-evolve")
		} else {
			args = append(args, "--learn-new")
		}
		if err := serve(t.Context(), args, io.Discard); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatal(tc, err)
		}
	}
}

func TestServeMaintenanceGate(t *testing.T) {
	for _, tc := range []struct{ settings, flag, want string }{
		{"", "--learn-new", "requires --learn-evolve"},
		{"memory:\n  episodic_retention_days: .nan", "--learn-evolve", "episodic_retention_days"},
		{"memory:\n  episodic_retention_days: 106752", "--learn-evolve", "episodic_retention_days"},
		{"embeddings:\n  enabled: true\n  model: ' '", "--learn-evolve", "embeddings.model"},
		{"learning:\n  enabled: false", "--learn-evolve", "learning.enabled"},
	} {
		dir := t.TempDir()
		path := filepath.Join(dir, "cfg.yaml")
		db := filepath.Join(dir, "absent.db")
		if err := os.WriteFile(path, []byte(tc.settings), 0600); err != nil {
			t.Fatal(err)
		}
		args := []string{"--config", path, "--record-db", db, "--job-workers", "1", tc.flag, "--maintenance"}
		if err := serve(t.Context(), args, io.Discard); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatal(tc, err)
		}
		if _, err := os.Stat(db); !os.IsNotExist(err) {
			t.Fatal("database opened", err)
		}
	}
}

func TestConsolidationRequiresExplicitConfig(t *testing.T) {
	for _, tc := range []struct{ settings, flag, want string }{
		{"", "--learn-new", "--learn-evolve"},
		{"", "--learn-evolve", "learning.consolidation"},
		{"consolidation: true", "--learn-evolve", "learning.model"},
		{"consolidation: true\n  model: local\n  consolidation_interval_seconds: .nan", "--learn-evolve", "invalid consolidation"},
		{"consolidation: true\n  model: local\n  consolidation_max_tokens: 0", "--learn-evolve", "invalid consolidation"},
		{"consolidation: true\n  model: local\n  consolidation_max_memories_per_pass: 257", "--learn-evolve", "invalid consolidation"},
		{"consolidation: true\n  model: local\n  consolidation_min_changed_memories: 0", "--learn-evolve", "invalid consolidation"},
		{"consolidation: true\n  model: local\nmemory:\n  enabled: false", "--learn-evolve", "memory.enabled"},
	} {
		dir := t.TempDir()
		path := filepath.Join(dir, "config.yaml")
		db := filepath.Join(dir, "absent.db")
		if err := os.WriteFile(path, []byte("learning:\n  "+tc.settings+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
		args := []string{"--config", path, "--record-db", db, "--job-workers", "1", tc.flag, "--consolidate"}
		if err := serve(t.Context(), args, io.Discard); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatal(tc, err)
		}
		if _, err := os.Stat(db); !os.IsNotExist(err) {
			t.Fatal(err)
		}
	}
}

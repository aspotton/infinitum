package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func serverFile(t *testing.T, body string) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "settings.yaml")
	if err := os.WriteFile(file, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	return file
}

func TestRuntimePriorityAndCheck(t *testing.T) {
	file := serverFile(t, `
runtime:
  profile: full
  record_db: ${TRIAL}
  job_workers: 3
  admin_writes: true
  timings: true
  listen: 127.0.0.1:8888
learning:
  model: local
  consolidation: true
  extra_body: {key: secret-1}
upstream:
  api_key: secret-2
memory:
  tools_enabled: false
`)
	path := filepath.Join(t.TempDir(), "missing.db")
	t.Setenv("TRIAL", path)
	t.Setenv("INFINITUM_CONFIG", file)
	t.Setenv("INFINITUM_LISTEN", "127.0.0.1:1111")
	t.Setenv("INFINITUM_JOB_WORKERS", "2")
	t.Setenv("INFINITUM_MAINTENANCE", "false")
	t.Setenv("INFINITUM_ADMIN_WRITES", "false")
	t.Setenv("INFINITUM_TIMINGS", "true")
	t.Setenv("INFINITUM_TOKENIZER", "invalid-but-overridden")
	var out bytes.Buffer
	err := run(t.Context(), []string{"serve", "--check", "--timings=false", "--listen", "127.0.0.1:4444", "--tokenizer", "cl100k_base"}, nil, &out)
	if err != nil {
		t.Fatal(err)
	}
	var plan map[string]any
	if strings.Contains(out.String(), "secret") || json.Unmarshal(out.Bytes(), &plan) != nil {
		t.Fatal("invalid or unsafe output")
	}
	for key, want := range map[string]any{"job_workers": float64(2), "database": path, "maintenance_enabled": false, "admin_writes_enabled": false, "learning_enabled": true, "topic_summaries_enabled": true, "consolidation_enabled": true, "evolution_enabled": true, "timings": false, "memory_tools_enabled": false, "listen": "127.0.0.1:4444", "tokenizer": "cl100k_base"} {
		if plan[key] != want {
			t.Errorf("%s: %v, want %v", key, plan[key], want)
		}
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("check touched SQLite")
	}
}

func TestRuntimeDatabaseSelection(t *testing.T) {
	file := serverFile(t, "server: {host: 0.0.0.0, port: 8788}\nmemory: {database_path: py.db}\nlearning: {enabled: true, consolidation: true}\n")
	if _, err := parseServe([]string{"--config", file}, io.Discard); err == nil {
		t.Fatal("inherited Python writer")
	}
	t.Setenv("INFINITUM_RECORD_DB", "trial.db")
	t.Setenv("INFINITUM_CONFIG", file)
	o, err := parseServe([]string{"--source", "readonly.db"}, io.Discard)
	if err != nil || o.source != "readonly.db" || o.record != "" || o.workers != 0 || o.listen != "127.0.0.1:8789" || o.learning() {
		t.Fatal("unexpected implicit options", err)
	}
	if _, err = parseServe([]string{"--source", ""}, io.Discard); err == nil {
		t.Fatal("empty path became a writer")
	}
	t.Setenv("INFINITUM_SOURCE", "conflict.db")
	if _, err = parseServe(nil, io.Discard); err == nil {
		t.Fatal("conflicting environment accepted")
	}
	if _, err = parseServe([]string{"--snapshot", "override.db"}, io.Discard); err != nil {
		t.Fatal(err)
	}
}

func TestFullProfileAndGuards(t *testing.T) {
	o, err := parseServe([]string{"--record-db", "trial.db", "--profile", "full"}, io.Discard)
	if err != nil || o.workers != 1 || !o.cfg.Learning.Evolve || !o.cfg.Learning.Maintenance || !o.cfg.Learning.Summary.Run || o.cfg.Learning.Consolidation.Run || o.admin {
		t.Fatal(err)
	}
	file := serverFile(t, "runtime: {profile: full, record_db: trial.db}\nlearning: {topic_summaries: false, consolidation: true}\n")
	if _, err := parseServe([]string{"--config", file}, io.Discard); err == nil {
		t.Fatal("implicit consolidation without model")
	}
	o, err = parseServe([]string{"--config", file, "--learning-model", "test", "--maintenance=false"}, io.Discard)
	if err != nil || o.cfg.Learning.Maintenance || o.cfg.Learning.Summary.Run || !o.cfg.Learning.Consolidation.Run {
		t.Fatal(err)
	}
	for _, bad := range []string{"unknown: true", "now: 2026-01-01", "check: true", "job_workers: 17", "timings: no-way", "listen: bad", "profile: bad"} {
		if _, err := parseServe([]string{"--config", serverFile(t, "runtime:\n  record_db: trial.db\n  "+bad)}, io.Discard); err == nil {
			t.Fatal(bad)
		}
	}
	if _, err := parseServe([]string{"--config", serverFile(t, "runtime: {record_db: trial.db, profile: full}\nlearning: {enabled: false}")}, io.Discard); err == nil {
		t.Fatal("ignored disabled learning")
	}
}

func TestFullProfileCannotUpgradeExplicitLearningChoice(t *testing.T) {
	t.Setenv("INFINITUM_LEARN_NEW", "true")
	for _, tc := range []struct {
		arg       string
		wantLearn bool
	}{
		{"--learn-new=false", false}, {"--learn-evolve=false", false}, {"--learn-new", true},
	} {
		o, err := parseServe([]string{"--record-db", "trial.db", "--profile", "full", tc.arg}, io.Discard)
		if err != nil || o.cfg.Learning.Evolve || o.cfg.Learning.Maintenance || o.learning() != tc.wantLearn || (o.workers > 0) != tc.wantLearn {
			t.Fatal(tc.arg, err)
		}
	}
}

func TestMCPOptions(t *testing.T) {
	file := serverFile(t, `
runtime:
  snapshot: trial.db
mcp:
  enabled: true
  listen: 127.0.0.1:8901
  max_results: 5
  path: /tools
  tools: [search]
`)
	t.Setenv("INFINITUM_MCP_TOKEN", "do-not-print")
	t.Setenv("INFINITUM_MCP_MAX_RESULTS", "8")
	t.Setenv("INFINITUM_MCP_LISTEN", "127.0.0.1:8902")
	var output bytes.Buffer
	if err := run(t.Context(), []string{"serve", "--check", "--config", file, "--mcp-max-results", "3"}, nil, &output); err != nil {
		t.Fatal(err)
	}
	data := output.String()
	for _, want := range []string{`"max_results":3`, `"auth_required":true`, `"path":"/tools"`, `"listen":"127.0.0.1:8902"`, `"tools":["infinitum_memory_search"]`} {
		if !strings.Contains(data, want) || strings.Contains(data, "do-not-print") {
			t.Fatal("missing safe MCP settings", want)
		}
	}
	if o, err := parseServe([]string{"--config", file, "--mcp=false"}, io.Discard); err != nil || o.endpoint != nil {
		t.Fatal("override", err)
	}
	for _, arg := range []string{"--mcp-tools=archive", "--mcp-tools=", "--mcp-max-results=51", "--mcp-token-file=", "--mcp-listen=0.0.0.0:8790", "--mcp-path=/../admin"} {
		if _, err := parseServe([]string{"--config", file, arg}, io.Discard); err == nil {
			t.Fatal(arg)
		}
	}
}

// Shell settings for the operator's live service must not affect any CLI
// fixture. Each test may then opt into its own environment via t.Setenv.
func TestMain(m *testing.M) {
	for _, pair := range os.Environ() {
		key, _, _ := strings.Cut(pair, "=")
		if strings.HasPrefix(key, "INFINITUM_") {
			_ = os.Unsetenv(key)
		}
	}
	os.Exit(m.Run())
}

func TestTopicSelectionSettings(t *testing.T) {
	file := serverFile(t, "runtime: {record_db: trial.db, profile: full, topic_selection: frequency}\n")
	check := func(want string, args ...string) {
		t.Helper()
		var out bytes.Buffer
		if err := run(t.Context(), append([]string{"serve", "--check"}, args...), nil, &out); err != nil {
			t.Fatal(err)
		}
		var report map[string]any
		if err := json.Unmarshal(out.Bytes(), &report); err != nil || report["topic_selection"] != want {
			t.Fatalf("want %s: %v, %s", want, err, &out)
		}
	}
	check("relevance", "--record-db", "trial.db", "--profile", "full")
	check("relevance", "--record-db", "trial.db", "--job-workers", "1", "--learn-new")
	check("frequency", "--config", file)
	check("relevance", "--config", file, "--topic-selection", "relevance")
	t.Setenv("INFINITUM_TOPIC_SELECTION", "relevance")
	check("relevance", "--config", file)
	check("frequency", "--config", file, "--topic-selection", "frequency")
	t.Setenv("INFINITUM_TOPIC_SELECTION", "frequency")
	check("frequency", "--record-db", "trial.db")
	if _, err := parseServe([]string{"--config", file, "--topic-selection", "unknown"}, io.Discard); err == nil {
		t.Fatal("unknown topic selection accepted")
	}
}

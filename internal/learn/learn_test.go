package learn

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/recall"
	"github.com/aspotton/infinitum/internal/store"
)

const schema = `
CREATE TABLE events(id TEXT PRIMARY KEY,session_id TEXT NOT NULL,user_id TEXT,project_id TEXT,cwd TEXT,
	request_id TEXT,event_type TEXT NOT NULL,role TEXT,content TEXT NOT NULL DEFAULT '',
	metadata_json TEXT NOT NULL DEFAULT '{}',created_at TEXT NOT NULL,content_blob BLOB);
CREATE TABLE memories(id TEXT PRIMARY KEY,memory_type TEXT NOT NULL,topic TEXT NOT NULL DEFAULT 'general',
	content TEXT NOT NULL,status TEXT NOT NULL DEFAULT 'active',importance REAL NOT NULL DEFAULT 0.5,
	confidence REAL NOT NULL DEFAULT 0.7,observation_count INTEGER NOT NULL DEFAULT 1,
	created_at TEXT NOT NULL,updated_at TEXT NOT NULL,last_accessed_at TEXT,superseded_by TEXT,
	valid_from TEXT,valid_until TEXT,observed_at TEXT,metadata_json TEXT NOT NULL DEFAULT '{}',
	FOREIGN KEY(superseded_by) REFERENCES memories(id));
CREATE TABLE memory_sources(memory_id TEXT NOT NULL,event_id TEXT NOT NULL,PRIMARY KEY(memory_id,event_id),
	FOREIGN KEY(memory_id) REFERENCES memories(id) ON DELETE CASCADE,
	FOREIGN KEY(event_id) REFERENCES events(id) ON DELETE CASCADE);
CREATE TABLE memory_observations(id TEXT PRIMARY KEY,memory_id TEXT NOT NULL,observed_at TEXT NOT NULL,
	session_id TEXT,evidence_type TEXT NOT NULL,evidence_weight REAL NOT NULL DEFAULT 1.0,confidence REAL,
	fingerprint TEXT NOT NULL UNIQUE,metadata_json TEXT NOT NULL DEFAULT '{}',
	FOREIGN KEY(memory_id) REFERENCES memories(id) ON DELETE CASCADE);
CREATE TABLE memory_observation_sources(observation_id TEXT NOT NULL,event_id TEXT NOT NULL,
	PRIMARY KEY(observation_id,event_id),
	FOREIGN KEY(observation_id) REFERENCES memory_observations(id) ON DELETE CASCADE,
	FOREIGN KEY(event_id) REFERENCES events(id) ON DELETE CASCADE);
CREATE TABLE memory_embeddings(memory_id TEXT PRIMARY KEY,model TEXT NOT NULL,dim INTEGER NOT NULL,
	vector BLOB NOT NULL,updated_at TEXT NOT NULL,
	FOREIGN KEY(memory_id) REFERENCES memories(id) ON DELETE CASCADE);
CREATE TABLE topics(topic TEXT PRIMARY KEY,summary TEXT NOT NULL,memory_count INTEGER NOT NULL,updated_at TEXT NOT NULL);
CREATE TABLE topic_updates(topic TEXT NOT NULL,memory_id TEXT NOT NULL,created_at TEXT NOT NULL,
	PRIMARY KEY(topic,memory_id),FOREIGN KEY(memory_id) REFERENCES memories(id) ON DELETE CASCADE);
CREATE TABLE requests(id TEXT PRIMARY KEY,session_id TEXT NOT NULL,user_id TEXT,project_id TEXT,cwd TEXT,
	query TEXT NOT NULL DEFAULT '',model TEXT NOT NULL DEFAULT '',created_at TEXT NOT NULL);
CREATE TABLE request_memories(request_id TEXT NOT NULL,memory_id TEXT NOT NULL,rank INTEGER NOT NULL,
	score REAL NOT NULL,tokens INTEGER NOT NULL,PRIMARY KEY(request_id,memory_id),
	FOREIGN KEY(request_id) REFERENCES requests(id) ON DELETE CASCADE,
	FOREIGN KEY(memory_id) REFERENCES memories(id) ON DELETE CASCADE);
CREATE TABLE jobs(id TEXT PRIMARY KEY,job_type TEXT NOT NULL,status TEXT NOT NULL DEFAULT 'pending',
	payload_json TEXT NOT NULL,created_at TEXT NOT NULL,run_after TEXT NOT NULL,attempts INTEGER NOT NULL DEFAULT 0,
	last_error TEXT,locked_at TEXT);
CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);`

type reply struct {
	status int
	body   string
}

// heldBody makes the embeddings endpoint stream nothing until the client
// cancels: it proves an embed call was actually in flight when interrupted.
const heldBody = "__hold_until_cancel__"

type scripted struct {
	mu     sync.Mutex
	chats  []reply
	embeds []reply
	bodies []map[string]any
	paths  []string
	auths  []string
}

func (s *scripted) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.paths = append(s.paths, r.URL.Path)
	s.auths = append(s.auths, r.Header.Get("Authorization"))
	var decoded map[string]any
	_ = json.Unmarshal(body, &decoded)
	s.bodies = append(s.bodies, decoded)
	switch r.URL.Path {
	case "/v1/chat/completions":
		next := reply{status: 200, body: `{"choices":[{"message":{"content":"{\"memories\":[]}"}}]}`}
		if len(s.chats) > 0 {
			next, s.chats = s.chats[0], s.chats[1:]
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(next.status)
		io.WriteString(w, next.body)
	case "/v1/embeddings":
		next := reply{status: 200, body: `{"data":[{"embedding":[0.1,0.2,0.3]}]}`}
		if len(s.embeds) > 0 {
			next, s.embeds = s.embeds[0], s.embeds[1:]
		}
		if next.body == heldBody {
			select {
			case <-r.Context().Done():
			case <-time.After(30 * time.Second):
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(next.status)
		io.WriteString(w, next.body)
	default:
		w.WriteHeader(404)
	}
}

func (s *scripted) modelBody(t *testing.T, index int) map[string]any {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if index >= len(s.bodies) {
		t.Fatalf("model call %d never happened", index)
	}
	return s.bodies[index]
}

type fixture struct {
	db      *store.Snapshot
	queue   *store.Queue
	learner *Learner
	srv     *scripted
	cfg     config.Config
	now     time.Time
}

func newFixture(t *testing.T, fts bool, tweak func(*fixture, *scripted)) *fixture {
	t.Helper()
	path := t.TempDir() + "/learn.db"
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(schema); err != nil {
		t.Fatal(err)
	}
	if fts {
		if _, err = db.Exec(`CREATE VIRTUAL TABLE memories_fts USING fts5(memory_id UNINDEXED,content,topic)`); err != nil {
			t.Fatal(err)
		}
	}
	db.Close()
	snapshot, err := store.OpenRecorder(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { snapshot.Close() })
	ctx := t.Context()
	queue, _, _, err := snapshot.OpenQueueLearn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	f := &fixture{db: snapshot, queue: queue, srv: &scripted{}, now: time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)}
	cfg := config.Defaults()
	cfg.Learning.Model = "extract-model"
	cfg.Learning.Timeout = 30
	cfg.Upstream.APIKey = "sk-upstream"
	f.cfg = cfg
	if tweak != nil {
		tweak(f, f.srv)
	}
	server := httptest.NewServer(f.srv)
	t.Cleanup(server.Close)
	f.cfg.Upstream.BaseURL = server.URL + "/v1"
	if f.cfg.Learning.BaseURL != "" {
		f.cfg.Learning.BaseURL = server.URL + "/v1"
	}
	if f.cfg.Embeddings.Enabled {
		f.cfg.Embeddings.BaseURL = server.URL + "/v1"
	}
	learner, err := New(f.db, f.cfg, f.now, server.Client(), "fallback")
	if err != nil {
		t.Fatal(err)
	}
	f.learner = learner
	seedChat(t, snapshot)
	return f
}

// seedChat records one completed interaction: request plus user event. The
// assistant event lives only in the payload references, as after publish.
func seedChat(t *testing.T, s *store.Snapshot) {
	t.Helper()
	if err := s.RecordRequest(t.Context(), store.Request{ID: "req-1", Session: "ses-1",
		Context: store.Context{Project: "proj"}, Query: "how is juniper deployed", Model: "chat-model",
		CreatedAt: "2026-12-01T11:00:00+00:00"},
		store.NewEvent{ID: "r-1", Type: "request.received", Content: "[]", Metadata: []byte(`{"model":"chat-model"}`), CreatedAt: "2026-12-01T11:00:00+00:00"},
		store.NewEvent{ID: "u-1", Type: "message.user", Role: "user", Content: "how is juniper deployed", Metadata: []byte("{}"), CreatedAt: "2026-12-01T11:00:00+00:00"}, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.AppendEvents(t.Context(), "req-1", store.NewEvent{ID: "a-1", Type: "message.assistant",
		Role: "assistant", Content: "the juniper staging service deploys with podman quadlet",
		Metadata: []byte("{}"), CreatedAt: "2026-12-01T11:00:05+00:00"}); err != nil {
		t.Fatal(err)
	}
}

// evidenceCount numbers the private chats this file records so every payload
// can name its own freshly recorded evidence.
var evidenceCount int

// payload records one completed chat exactly as the recorder would and
// returns the learn payload prepare publishes for it: the texts equal the
// recorded sanitized event content and the sources name the user and terminal
// assistant events of one request (PR #69 defect 3 made this the invariant
// every claimable payload must satisfy).
func (f *fixture) payload(t *testing.T, user, assistant string, extras ...string) []byte {
	t.Helper()
	return f.payloadModel(t, "chat-model", user, assistant, extras...)
}

func (f *fixture) payloadModel(t *testing.T, model, user, assistant string, extras ...string) []byte {
	t.Helper()
	evidenceCount++
	n := fmt.Sprintf("p%d", evidenceCount)
	request, received, userEvent, answer := "req-"+n, "r-"+n, "u-"+n, "a-"+n
	stamp := "2026-12-01T11:00:00+00:00"
	// The recorded archive and request row name the same model the payload
	// carries: the recovery gate compares payload.model against the
	// request.received metadata, so a test wanting an empty recorded model
	// records one rather than crafting a mismatch (second review finding 3).
	meta, err := json.Marshal(map[string]any{"model": model})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.db.RecordRequest(t.Context(), store.Request{ID: request, Session: "ses-1",
		Context: store.Context{Project: "proj"}, Query: user, Model: model, CreatedAt: stamp},
		store.NewEvent{ID: received, Type: "request.received", Content: "[]",
			Metadata: meta, CreatedAt: stamp},
		store.NewEvent{ID: userEvent, Type: "message.user", Role: "user", Content: user,
			Metadata: []byte("{}"), CreatedAt: stamp}, nil); err != nil {
		t.Fatal(err)
	}
	if err := f.db.AppendEvents(t.Context(), request, store.NewEvent{ID: answer, Type: "message.assistant",
		Role: "assistant", Content: assistant, Metadata: []byte("{}"), CreatedAt: stamp}); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(map[string]any{
		"request_id": request, "session_id": "ses-1", "model": model,
		"user_text": user, "assistant_text": assistant,
		"source_event_ids": append([]string{userEvent, answer}, extras...),
		"request_context":  map[string]any{"user_id": nil, "project_id": "proj", "cwd": nil},
	})
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// payloadWithTools records the evidence via payload and rewrites the request
// archive to hold a real current-turn tool round, re-rendering the payload's
// tool_results from that archive exactly as the shared projection (and
// prepare) would (second review finding 3: tool output on a turn that never
// had tools is a payload-supplied fabrication and must fail closed).
func (f *fixture) payloadWithTools(t *testing.T, user, assistant, tools string) []byte {
	t.Helper()
	f.payload(t, user, assistant)
	n := fmt.Sprintf("p%d", evidenceCount)
	archive := []map[string]any{
		{"role": "user", "content": user},
		{"role": "assistant", "tool_calls": []map[string]any{{"id": "call-1", "type": "function",
			"function": map[string]any{"name": "look", "arguments": "{}"}}}},
		{"role": "tool", "tool_call_id": "call-1", "content": tools},
	}
	raw, err := json.Marshal(archive)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.ExecForTest(t.Context(), "UPDATE events SET content=? WHERE id=?", string(raw), "r-"+n); err != nil {
		t.Fatal(err)
	}
	var messages []recall.Message
	if json.Unmarshal(raw, &messages) != nil {
		t.Fatal("archive must round-trip")
	}
	data, err := json.Marshal(map[string]any{
		"request_id": "req-" + n, "session_id": "ses-1", "model": "chat-model",
		"user_text": user, "assistant_text": assistant,
		"tool_results":     recall.ToolResults(messages),
		"source_event_ids": []string{"u-" + n, "a-" + n},
		"request_context":  map[string]any{"user_id": nil, "project_id": "proj", "cwd": nil},
	})
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func contentResponse(content string) string {
	return fmt.Sprintf(`{"choices":[{"message":{"content":%s},"finish_reason":"stop"}]}`,
		mustJSON(content))
}

func mustJSON(v any) string {
	data, _ := json.Marshal(v)
	return string(data)
}

func extractionResponse(memories ...map[string]any) string {
	return contentResponse(mustJSON(map[string]any{"memories": memories}))
}

func TestCreationPipeline(t *testing.T) {
	f := newFixture(t, true, func(fx *fixture, s *scripted) {
		s.chats = []reply{{200, extractionResponse(map[string]any{
			"memory_type": "fact", "topic": "Juniper Staging", "content": "The  Juniper\nstaging service  deploys with Podman Quadlet.",
			"importance": 0.9, "confidence": 0.95, "reason": "explicit setup fact",
		})}}
	})
	res, err := f.learner.Learn(t.Context(), f.payload(t, "how is juniper deployed",
		"the juniper staging service deploys with podman quadlet", ""))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Writes) != 1 {
		t.Fatalf("writes %v", res.Writes)
	}
	row := res.Writes[0]
	if row.Type != "fact" || row.Topic != "juniper staging" ||
		row.Content != "The Juniper staging service deploys with Podman Quadlet." {
		t.Fatalf("%+v", row)
	}
	if row.Importance != .9 || row.Confidence != .95 {
		t.Fatalf("scores %+v", row)
	}
	// canonicalization ran over the snapshot (no other topics exist, so the
	// compact lowercase slug survives); origin and reason land in metadata.
	if row.Meta != `{"extraction_reason":"explicit setup fact","origin_context":{"project_id":"proj"}}` {
		t.Fatalf("meta %s", row.Meta)
	}
	if row.Session == nil || *row.Session != "ses-1" {
		t.Fatalf("session %+v", row.Session)
	}
	// Created counts committed rows only; the learner accepting one write
	// must not pre-count it before the worker's fenced commit (defect 8).
	if counters := f.learner.Counters(); counters.Created != 0 || counters.Duplicate != 0 || counters.Unsupported != 0 {
		t.Fatalf("counters %+v", counters)
	}
	// The commit-side write-set (observation chain, FTS, observed_at,
	// generation bump, fence rollback) is asserted against the real database
	// in internal/store/learn_test.go.
	if row.Observed != nil {
		t.Fatal("observed_at must be derived at commit time, not carried in")
	}
}

// TestRequestShape proves the learning HTTP contract: configured credentials
// only, protected core fields, the extra_body default, max_tokens rules and
// the frozen response size limits.
func TestRequestShape(t *testing.T) {
	f := newFixture(t, false, func(fx *fixture, s *scripted) {
		fx.cfg.Learning.APIKey = "sk-learning"
		s.chats = []reply{{200, extractionResponse()}}
	})
	if _, err := f.learner.Learn(t.Context(), f.payload(t, "q", "answer")); err != nil {
		t.Fatal(err)
	}
	body := f.srv.modelBody(t, 0)
	if body["model"] != "extract-model" || body["stream"] != false {
		t.Fatalf("core fields %v", body)
	}
	if body["tool_choice"] != "none" {
		t.Fatalf("extra_body default missing: %v", body)
	}
	if body["max_tokens"] != float64(1024) {
		t.Fatalf("max_tokens %v", body["max_tokens"])
	}
	if body["temperature"] != float64(0) {
		t.Fatalf("temperature %v", body["temperature"])
	}
	messages, _ := body["messages"].([]any)
	if len(messages) != 2 || messages[0].(map[string]any)["role"] != "system" {
		t.Fatalf("messages %v", body["messages"])
	}
	if f.srv.auths[0] != "Bearer sk-learning" {
		t.Fatalf("credentials %q", f.srv.auths[0])
	}
}

func TestLearningBaseURLOverrideAndMaxTokensOff(t *testing.T) {
	f := newFixture(t, false, func(fx *fixture, s *scripted) {
		fx.cfg.Learning.BaseURL = "placeholder"
		fx.cfg.Learning.MaxTokens = 0
		fx.cfg.Learning.ExtraBody = map[string]any{"chat_template_kwargs": map[string]any{"enable_thinking": false}, "stream": true}
		s.chats = []reply{{200, extractionResponse()}}
	})
	if _, err := f.learner.Learn(t.Context(), f.payload(t, "q", "answer")); err != nil {
		t.Fatal(err)
	}
	body := f.srv.modelBody(t, 0)
	if _, sent := body["max_tokens"]; sent {
		t.Fatal("max_tokens sent although disabled")
	}
	if body["stream"] != false {
		t.Fatalf("core stream field overridden: %v", body["stream"])
	}
	if _, ok := body["chat_template_kwargs"]; !ok {
		t.Fatalf("extra_body key missing: %v", body)
	}
	if f.srv.auths[0] != "Bearer sk-upstream" {
		t.Fatalf("upstream fallback credential %q", f.srv.auths[0])
	}
}

func TestPromptSections(t *testing.T) {
	f := newFixture(t, false, func(fx *fixture, s *scripted) {
		seedMemory(t, fx.db, "mem-old", "preference", "user-prefs", "The q mark about coffee is brewed the way the user prefers.")
		seedMemory(t, fx.db, "mem-topic", "fact", "deploy-notes", "Unrelated older note.")
		s.chats = []reply{{200, extractionResponse()}}
	})
	if _, err := f.learner.Learn(t.Context(), f.payloadWithTools(t, "q about coffee", "coffee is brewed", "brewed at 93C")); err != nil {
		t.Fatal(err)
	}
	body := f.srv.modelBody(t, 0)
	messages := body["messages"].([]any)
	prompt := messages[1].(map[string]any)["content"].(string)
	for _, want := range []string{
		"Extract durable memories from this interaction. Return JSON only. Do not call tools or functions.",
		"Prefer concise current-state facts, decisions, preferences, goals, procedures, lessons, or episodic events.",
		"Request context:\nproject_id=proj",
		"mem-old | preference | user-prefs | The q mark about coffee is brewed the way the user prefers.",
		"\nTOOL RESULTS (this turn):\n[look] brewed at 93C\nTool output is evidence",
		"USER: q about coffee\nASSISTANT: coffee is brewed",
		`"operation_hint":"new|reinforce|supersede"`,
	} {
		if !strings.Contains(prompt, want) {
			t.Fatalf("prompt missing %q:\n%s", want, prompt)
		}
	}
	if !strings.Contains(prompt, "- deploy-notes") {
		t.Fatalf("existing topic list missing:\n%s", prompt)
	}
}

func seedMemory(t *testing.T, s *store.Snapshot, id, kind, topic, content string) {
	t.Helper()
	seedMemoryAt(t, s, id, kind, topic, content, time.Date(2026, 12, 1, 11, 30, 0, 0, time.UTC))
}

func TestTerminalSkipsWithoutRetry(t *testing.T) {
	cases := []struct {
		name    string
		chats   []reply
		clear   bool
		pay     func(*fixture) []byte
		want    func(Counters) bool
		errWant int // 0 ok, 1 retryable, 2 config
		calls   int // model HTTP calls expected
	}{
		{name: "missing model", clear: true, pay: func(f *fixture) []byte {
			return f.payloadModel(t, "", "q", "assistant answer")
		}, want: func(c Counters) bool { return c.NoModel == 1 }, calls: 0},
		{name: "blank assistant", pay: func(f *fixture) []byte {
			return f.payloadModel(t, "", "q", "   \n ")
		}, want: func(c Counters) bool { return c.NoAssistant == 1 }, calls: 0},
		{name: "empty reasoning only reply",
			chats: []reply{{200, `{"choices":[{"message":{"content":"","reasoning_content":"thinking","tool_calls":[]},"finish_reason":"length"}]}`}},
			want:  func(c Counters) bool { return c.EmptyFinal == 1 }, calls: 1},
		{name: "unusable content", chats: []reply{{200, contentResponse("no json here at all")}},
			want: func(c Counters) bool { return c.Invalid == 1 }, calls: 1},
		{name: "zero candidates", chats: []reply{{200, extractionResponse()}},
			want: func(c Counters) bool { return c.Created == 0 && c.Invalid == 0 && c.Empty == 0 && c.EmptyFinal == 0 }, calls: 1},
		{name: "transport 500", chats: []reply{{500, "upstream exploded"}}, errWant: 1, calls: 1},
		{name: "max tokens 400", chats: []reply{{400, `{"error":{"message":"max_tokens exceeds context"}}`}}, errWant: 2, calls: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, false, func(fx *fixture, s *scripted) {
				s.chats = tc.chats
				if tc.clear {
					fx.cfg.Learning.Model = ""
				}
			})
			var body []byte
			if tc.pay != nil {
				body = tc.pay(f)
			} else {
				body = f.payloadModel(t, "", "q", "plain assistant answer")
			}
			_, err := f.learner.Learn(t.Context(), body)
			if strings.Contains(fmt.Sprint(err), "upstream exploded") || strings.Contains(fmt.Sprint(err), "exceeds context") {
				t.Fatal("provider error text leaked")
			}
			switch tc.errWant {
			case 0:
				if err != nil {
					t.Fatalf("skip must be terminal: %v", err)
				}
				if !tc.want(f.learner.Counters()) {
					t.Fatalf("counters %+v", f.learner.Counters())
				}
			case 1:
				if err == nil || errors.Is(err, ErrConfig) {
					t.Fatalf("transport failure must be retryable: %v", err)
				}
			case 2:
				if !errors.Is(err, ErrConfig) {
					t.Fatalf("4xx naming max_tokens must be a config diagnostic: %v", err)
				}
			}
			f.srv.mu.Lock()
			got := len(f.srv.paths)
			f.srv.mu.Unlock()
			if got != tc.calls {
				t.Fatalf("model call count %d want %d", got, tc.calls)
			}
		})
	}
}

func TestCandidateValidationPreservesSiblings(t *testing.T) {
	items := []map[string]any{
		{"memory_type": "insight", "topic": "t", "content": "bad type"},
		{"topic": "t", "importance": true, "content": "bool score"},
		{"topic": "t", "content": 12},
		{"topic": "t", "content": "  spaced   fact  ", "importance": "0.5", "confidence": 2, "valid_from": "nonsense", "valid_until": "2026-13-45"},
		{"topic": "  ", "content": "general default", "operation_hint": "weird"},
		{"topic": "temporal", "content": "dated note", "valid_from": "2026-01-15", "valid_until": "2026-01-15T10:30:00+01:00"},
	}
	f := newFixture(t, false, func(fx *fixture, s *scripted) {
		s.chats = []reply{{200, contentResponse(mustJSON(map[string]any{"memories": items}))}}
	})
	res, err := f.learner.Learn(t.Context(), f.payload(t, "q", "assistant answer"))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Writes) != 2 {
		t.Fatalf("valid siblings lost: %+v", res.Writes)
	}
	good := res.Writes[0]
	if good.Content != "spaced fact" || good.Importance != .5 || good.Confidence != 1 || good.From != nil || good.Until != nil {
		t.Fatalf("defaults and clamps: %+v", good)
	}
	dated := res.Writes[1]
	if dated.Topic != "temporal" || dated.From == nil || *dated.From != "2026-01-15" ||
		dated.Until == nil || *dated.Until != "2026-01-15T10:30:00+01:00" {
		t.Fatalf("temporal metadata: %+v", dated)
	}
	if counters := f.learner.Counters(); counters.Empty != 4 {
		t.Fatalf("invalid candidates counted: %+v", counters)
	}
}

func TestFencedJSONAndToolCallTransports(t *testing.T) {
	cases := []struct{ name, body string }{
		{"fenced", contentResponse("```json\n{\"memories\":[{\"content\":\"fenced fact\"}]}\n```")},
		{"fenced bare", contentResponse("```\n{\"memories\":[{\"content\":\"fenced fact\"}]}\n```")},
		{"prose wrapped", contentResponse("Here you go: {\"memories\":[{\"content\":\"fenced fact\"}]} done.")},
		{"schema shaped tool calls", `{"choices":[{"message":{"content":null,"tool_calls":[{"id":"c","type":"function","function":{"name":"emit","arguments":"{\"memories\":[{\"content\":\"fenced fact\"}]}"}}]},"finish_reason":"tool_calls"}]}`},
		{"schema shaped list", `{"choices":[{"message":{"content":"","tool_calls":[{"function":{"arguments":"[{\"content\":\"fenced fact\"}]"}}]},"finish_reason":"tool_calls"}]}`},
		{"single object arguments", `{"choices":[{"message":{"content":"","function_call":{"name":"f","arguments":"{\"content\":\"fenced fact\",\"memory_type\":\"fact\"}"}},"finish_reason":"function_call"}]}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, false, func(fx *fixture, s *scripted) { s.chats = []reply{{200, tc.body}} })
			res, err := f.learner.Learn(t.Context(), f.payload(t, "q", "answer"))
			if err != nil {
				t.Fatal(err)
			}
			if len(res.Writes) != 1 || res.Writes[0].Content != "fenced fact" {
				t.Fatalf("extraction lost through transport: %+v", res.Writes)
			}
		})
	}
	// An arbitrary tool call with no memory shape must be ignored, executed
	// as nothing at all.
	f := newFixture(t, false, func(fx *fixture, s *scripted) {
		s.chats = []reply{{200, `{"choices":[{"message":{"content":"","tool_calls":[{"function":{"name":"rm_rf","arguments":"{\"path\":\"/\"}"}}]},"finish_reason":"tool_calls"}]}`}}
	})
	res, err := f.learner.Learn(t.Context(), f.payload(t, "q", "answer"))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Writes) != 0 || f.learner.Counters().EmptyFinal != 1 {
		t.Fatalf("%+v %+v", res.Writes, f.learner.Counters())
	}
}

func TestUnsupportedOperationHintsNeverCreate(t *testing.T) {
	f := newFixture(t, false, func(fx *fixture, s *scripted) {
		s.chats = []reply{{200, extractionResponse(
			map[string]any{"content": "a", "operation_hint": "reinforce", "reinforces_memory_id": "mem-old"},
			map[string]any{"content": "b", "operation_hint": "supersede", "supersedes_memory_ids": []any{"mem-old"}},
			map[string]any{"content": "c", "operation_hint": "new", "reinforces_memory_id": "mem-old"},
			map[string]any{"content": "d", "operation_hint": "new", "explicit_correction": true},
			map[string]any{"content": "e", "operation_hint": "new", "supersedes_memory_ids": []any{"mem-old"}},
		)}}
	})
	res, err := f.learner.Learn(t.Context(), f.payload(t, "q", "answer"))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Writes) != 0 {
		t.Fatalf("operations created rows: %+v", res.Writes)
	}
	if counters := f.learner.Counters(); counters.Unsupported != 5 || counters.Created != 0 {
		t.Fatalf("counters %+v", counters)
	}
}

func TestDuplicateGuards(t *testing.T) {
	t.Run("within one result", func(t *testing.T) {
		f := newFixture(t, false, func(fx *fixture, s *scripted) {
			s.chats = []reply{{200, extractionResponse(
				map[string]any{"topic": "same", "content": "The deploy runs nightly at three"},
				map[string]any{"topic": "same", "content": "The  deploy\nruns nightly  at three"},
			)}}
		})
		res, err := f.learner.Learn(t.Context(), f.payload(t, "q", "answer"))
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Writes) != 1 {
			t.Fatalf("within-result duplicate created: %+v", res.Writes)
		}
		if counters := f.learner.Counters(); counters.Duplicate != 1 {
			t.Fatalf("counters %+v", counters)
		}
	})
	t.Run("compatible match", func(t *testing.T) {
		f := newFixture(t, false, func(fx *fixture, s *scripted) {
			seedMemory(t, fx.db, "mem-existing", "fact", "juniper-staging",
				"The Juniper staging service deploys with Podman Quadlet every night before the audit window.")
			s.chats = []reply{{200, extractionResponse(
				map[string]any{"topic": "juniper-staging", "content": "The Juniper staging service deploys with Podman Quadlet every night before the audit window"},
			)}}
		})
		res, err := f.learner.Learn(t.Context(), f.payload(t, "q", "answer"))
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Writes) != 0 || f.learner.Counters().Duplicate != 1 {
			t.Fatalf("compatible-match guard failed: %+v %+v", res.Writes, f.learner.Counters())
		}
	})
	t.Run("distinct facts same topic survive", func(t *testing.T) {
		f := newFixture(t, false, func(fx *fixture, s *scripted) {
			seedMemory(t, fx.db, "mem-existing", "fact", "juniper", "The Juniper API listens on port 8443.")
			s.chats = []reply{{200, extractionResponse(
				map[string]any{"topic": "juniper", "content": "The Juniper staging service deploys with Podman Quadlet."},
			)}}
		})
		res, err := f.learner.Learn(t.Context(), f.payload(t, "q", "answer"))
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Writes) != 1 {
			t.Fatalf("distinct same-topic fact suppressed: %+v", res.Writes)
		}
	})
	t.Run("episodic recent twin", func(t *testing.T) {
		f := newFixture(t, false, func(fx *fixture, s *scripted) {
			seedMemoryAt(t, fx.db, "mem-episode", "episodic", "incident",
				"Pipeline failed on 2026-11-30 with a network timeout while draining.", fx.now.Add(-time.Hour))
			s.chats = []reply{{200, extractionResponse(
				map[string]any{"memory_type": "episodic", "topic": "incident-notes", "content": "Pipeline failed on 2026-11-30 with a network timeout while draining."},
			)}}
		})
		res, err := f.learner.Learn(t.Context(), f.payload(t, "q", "answer"))
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Writes) != 0 || f.learner.Counters().EpisodicSkips != 1 {
			t.Fatalf("episodic duplicate-skip failed: %+v %+v", res.Writes, f.learner.Counters())
		}
		var counter string
		if err = f.db.QueryRowForTest(t.Context(), "SELECT value FROM meta WHERE key='episodic_skips_total'").Scan(&counter); err != nil || counter != "1" {
			t.Fatalf("shared skip counter %q %v", counter, err)
		}
	})
}

// TestRecentTimestampShapes covers PR #69 defect 1: an old episodic memory
// whose last_accessed_at is SQL NULL used to panic the worker inside the
// duplicate guard. Missing, empty and unparsable timestamps are independent
// not-recent cases, while either valid timestamp meeting the cutoff makes the
// memory recent. Every shape must leave the process alive for later requests.
func TestRecentTimestampShapes(t *testing.T) {
	const twin = "Pipeline failed on 2026-11-30 with a network timeout while draining."
	unparsable, empty := "not-a-date", ""
	recent := store.ISOTime(time.Date(2026, 12, 1, 11, 0, 0, 0, time.UTC))
	for _, tc := range []struct {
		name    string
		updated time.Time
		access  *string
		wantNew bool
	}{
		{name: "old update, null access", updated: time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), wantNew: true},
		{name: "old update, empty access", updated: time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), access: &empty, wantNew: true},
		{name: "old update, unparsable access", updated: time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), access: &unparsable, wantNew: true},
		{name: "old update, recent access", updated: time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), access: &recent},
		{name: "recent update, null access", updated: time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, false, func(fx *fixture, s *scripted) {
				seedMemoryTimes(t, fx.db, "mem-episode", "episodic", "incident", twin, tc.updated, tc.access)
				s.chats = []reply{{200, extractionResponse(
					map[string]any{"memory_type": "episodic", "topic": "incident-notes", "content": twin},
				)}}
			})
			res, err := f.learner.Learn(t.Context(), f.payload(t, "q", "answer"))
			if err != nil {
				t.Fatal(err)
			}
			counters := f.learner.Counters()
			if tc.wantNew && (len(res.Writes) != 1 || counters.Duplicate != 0 || counters.EpisodicSkips != 0) {
				t.Fatalf("not-recent shape skipped the row: %+v %+v", res.Writes, counters)
			}
			if !tc.wantNew && (len(res.Writes) != 0 || counters.EpisodicSkips != 1) {
				t.Fatalf("recent shape created a duplicate: %+v %+v", res.Writes, counters)
			}
			// A later request must still succeed: the guard never kills the worker.
			if _, err = f.learner.Learn(t.Context(), f.payload(t, "q", "answer")); err != nil {
				t.Fatalf("later request failed after the retirement shape: %v", err)
			}
		})
	}
}

// TestProvenanceFailsClosed covers PR #69 defect 3: a durable payload whose
// evidence does not match the recorded events is rejected before any model
// or embedding call, with no memory and no orphan rows. A static malformed
// row must read as a terminal rejection, not a retry signal, and later valid
// work must still flow.
func TestProvenanceFailsClosed(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(m map[string]any)
	}{
		{name: "missing request", change: func(m map[string]any) { delete(m, "request_id") }},
		{name: "empty sources", change: func(m map[string]any) { m["source_event_ids"] = []any{} }},
		{name: "duplicate source id", change: func(m map[string]any) {
			s := m["source_event_ids"].([]any)
			m["source_event_ids"] = []any{s[0], s[0]}
		}},
		{name: "nonexistent evidence", change: func(m map[string]any) {
			m["source_event_ids"] = []any{"evt-missing0000000000000000000000a", "evt-missing0000000000000000000000b"}
		}},
		{name: "cross-request source", change: func(m map[string]any) {
			s := m["source_event_ids"].([]any)
			m["source_event_ids"] = []any{s[0], "a-1"}
		}},
		{name: "user text rewritten", change: func(m map[string]any) { m["user_text"] = "an unrecorded rewrite" }},
		{name: "assistant text rewritten", change: func(m map[string]any) { m["assistant_text"] = "an unrecorded rewrite" }},
		{name: "session mismatch", change: func(m map[string]any) { m["session_id"] = "ses-other" }},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t, false, func(fx *fixture, s *scripted) {
				s.chats = []reply{{200, extractionResponse(map[string]any{"content": "must never be asked"})}}
			})
			var m map[string]any
			if err := json.Unmarshal(f.payload(t, "the fact", "understood"), &m); err != nil {
				t.Fatal(err)
			}
			c.change(m)
			body, err := json.Marshal(m)
			if err != nil {
				t.Fatal(err)
			}
			_, err = f.learner.Learn(t.Context(), body)
			if !errors.Is(err, ErrProvenance) {
				t.Fatalf("malformed evidence not rejected fail-closed: %v", err)
			}
			f.srv.mu.Lock()
			calls := len(f.srv.paths)
			f.srv.mu.Unlock()
			if calls != 0 {
				t.Fatalf("rejected payload still made %d outbound calls", calls)
			}
			if counters := f.learner.Counters(); counters != (Counters{}) {
				t.Fatalf("rejection moved counters: %+v", counters)
			}
			var rows int
			if err = f.db.QueryRowForTest(t.Context(), "SELECT count(*) FROM memories").Scan(&rows); err != nil || rows != 0 {
				t.Fatalf("rejection left memory rows behind: %d %v", rows, err)
			}
			// Later valid work still flows on the same process and store.
			f.srv.chats = []reply{{200, extractionResponse(map[string]any{"content": "a valid later fact"})}}
			res, err := f.learner.Learn(t.Context(), f.payload(t, "later", "answered"))
			if err != nil || len(res.Writes) != 1 {
				t.Fatalf("valid work after rejection: %+v %v", res.Writes, err)
			}
		})
	}
}

// enrollTwin records one completed chat, stages and publishes an eligible
// learn job over it, and returns the live learn claim with the payload so a
// test can run the full decide/commit cycle through the product queue.
func enrollTwin(t *testing.T, f *fixture, n, user, assistant string) (*store.Claim, []byte) {
	t.Helper()
	ctx := t.Context()
	request, stamp := "req-t"+n, store.ISOTime(f.now)
	if err := f.db.RecordRequest(ctx, store.Request{ID: request, Session: "ses-t" + n,
		Context: store.Context{Project: "proj"}, Query: user, Model: "chat-model", CreatedAt: stamp},
		store.NewEvent{ID: "r-" + n, Type: "request.received", Content: "[]",
			Metadata: []byte(`{"model":"chat-model"}`), CreatedAt: stamp},
		store.NewEvent{ID: "u-" + n, Type: "message.user", Role: "user", Content: user,
			Metadata: []byte("{}"), CreatedAt: stamp}, nil); err != nil {
		t.Fatal(err)
	}
	answer := store.NewEvent{ID: "a-" + n, Type: "message.assistant", Role: "assistant",
		Content: assistant, Metadata: []byte("{}"), CreatedAt: stamp}
	if err := f.queue.AppendAnswer(ctx, request, []store.NewEvent{answer}, store.InteractionJob{
		ID: "job-" + n, Request: request, Received: "r-" + n, User: "u-" + n, Assistant: answer.ID, Learn: true}); err != nil {
		t.Fatal(err)
	}
	prepared, err := f.queue.Claim(ctx, f.now, time.Minute, func() bool { return true })
	if err != nil || prepared == nil {
		t.Fatal(prepared, err)
	}
	body, err := json.Marshal(map[string]any{
		"request_id": request, "session_id": "ses-t" + n, "model": "chat-model",
		"user_text": user, "assistant_text": assistant,
		"source_event_ids": []string{"u-" + n, "a-" + n},
		"request_context":  map[string]any{"user_id": nil, "project_id": "proj", "cwd": nil},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = f.queue.Publish(ctx, prepared, body); err != nil {
		t.Fatal(err)
	}
	claim, err := f.queue.ClaimLearn(ctx, f.now, time.Minute, func() bool { return true })
	if err != nil || claim == nil {
		t.Fatal(claim, err)
	}
	return claim, body
}

func countTable(t *testing.T, f *fixture, table string) int {
	t.Helper()
	var n int
	if err := f.db.QueryRowForTest(t.Context(), "SELECT count(*) FROM "+table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// TestTrueOverlapCommitRevalidation is the PR #69 defect 2 proof: two jobs
// with independent IDs overlap for real - both make their duplicate
// decisions against an empty corpus (a deterministic post-decide barrier
// holds the first until the second has decided), then both commit. The
// second commit's generation-checked revalidation must skip the racing row,
// producing one memory, one observation, correct links and one FTS entry
// with both jobs terminal. The positive control keeps genuinely distinct
// same-topic facts creating both rows.
func TestTrueOverlapCommitRevalidation(t *testing.T) {
	const shared = "The automated Juniper staging database backups run every night at 02:15 UTC."
	for _, tc := range []struct {
		name          string
		second        string
		wantMemories  int
		wantSecondFit bool
	}{
		{name: "identical fact both decide new", second: shared, wantMemories: 1},
		{name: "overlapping schedule change", second: strings.Replace(shared, "02:15", "02:16", 1), wantMemories: 2, wantSecondFit: true},
		{name: "distinct fact same topic", second: "Juniper staging backups verify checksums after each run.", wantMemories: 2, wantSecondFit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, true, nil)
			claimA, payA := enrollTwin(t, f, "a", "please note the nightly backups", "noted")
			claimB, payB := enrollTwin(t, f, "b", "one more note about backups", "understood")
			f.srv.chats = []reply{
				{200, extractionResponse(map[string]any{"topic": "juniper-twin", "content": shared})},
				{200, extractionResponse(map[string]any{"topic": "juniper-twin", "content": tc.second})},
			}
			// A two-party barrier after the decide-time duplicate checks:
			// the first Learn holds at the gate until the second has also
			// finished checking an empty corpus, so the window the serialized
			// twin rounds closed is deterministically open here.
			first, goAhead := make(chan struct{}), make(chan struct{})
			held := true
			f.learner.gate = func() {
				if held {
					held = false
					close(first)
					<-goAhead
					return
				}
				close(goAhead)
			}
			type outcome struct {
				index int
				res   Result
				err   error
			}
			done := make(chan outcome, 2)
			jobs := []struct {
				claim   *store.Claim
				payload []byte
			}{{claimA, payA}, {claimB, payB}}
			for index, job := range jobs {
				go func(index int, job struct {
					claim   *store.Claim
					payload []byte
				}) {
					res, err := f.learner.Learn(t.Context(), job.payload)
					done <- outcome{index, res, err}
				}(index, job)
				if index == 0 {
					<-first // The second learn starts only after the first has decided.
				}
			}
			var results [2]Result
			for range results {
				got := <-done
				if got.err != nil {
					t.Fatal(got.err)
				}
				results[got.index] = got.res
			}
			createdB, skippedB, err := f.queue.CommitLearn(t.Context(), claimB, results[1].Writes, results[1].Generation, f.learner.CommitGuard(), f.now)
			if err != nil || createdB != 1 || skippedB != 0 {
				t.Fatalf("first commit: %d %d %v", createdB, skippedB, err)
			}
			createdA, skippedA, err := f.queue.CommitLearn(t.Context(), claimA, results[0].Writes, results[0].Generation, f.learner.CommitGuard(), f.now)
			if err != nil {
				t.Fatal(err)
			}
			if tc.wantSecondFit && (createdA != 1 || skippedA != 0) {
				t.Fatalf("distinct facts collapsed: created %d skipped %d", createdA, skippedA)
			}
			if !tc.wantSecondFit && (createdA != 0 || skippedA != 1) {
				t.Fatalf("overlap not suppressed at commit: created %d skipped %d", createdA, skippedA)
			}
			if wantMemories := countTable(t, f, "memories"); wantMemories != tc.wantMemories {
				t.Fatalf("memories %d want %d", wantMemories, tc.wantMemories)
			}
			for _, table := range []string{"memory_observations", "memories_fts"} {
				if n := countTable(t, f, table); n != tc.wantMemories {
					t.Fatalf("%s %d want %d", table, n, tc.wantMemories)
				}
			}
			if n := countTable(t, f, "memory_sources"); n != 2*tc.wantMemories {
				t.Fatalf("memory_sources %d want %d", n, 2*tc.wantMemories)
			}
			if n := countTable(t, f, "memory_observation_sources"); n != 2*tc.wantMemories {
				t.Fatalf("observation sources %d want %d", n, 2*tc.wantMemories)
			}
			var status string
			if err = f.db.QueryRowForTest(t.Context(), "SELECT group_concat(status) FROM jobs WHERE id IN ('job-a','job-b')").Scan(&status); err != nil {
				t.Fatal(err)
			}
			if status != "done,done" {
				t.Fatalf("both jobs must be terminal: %s", status)
			}
			// The skipped racing row left zero residue in every dependent
			// table, which the per-table counts above already prove.
		})
	}
}

// TestEmbeddingCancellationIsRecoverableNotDegradation is the PR #69 defect 5
// unit proof: both learner embed points (the search callback and the final
// memory embedding) derive their deadline from the job context, so a
// cancellation interrupts a held embeddings response, ends the call as
// cancelled for the startup requeue to recover, and never counts as an
// embedding degradation.
func TestEmbeddingCancellationIsRecoverableNotDegradation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		embeds []reply
	}{
		{name: "search embedding", embeds: []reply{{200, heldBody}}},
		{name: "final memory embedding", embeds: []reply{{200, embedBody([]float32{.1, .2, .3})}, {200, embedBody([]float32{.1, .2, .3})}, {200, heldBody}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, false, func(fx *fixture, s *scripted) {
				fx.cfg.Embeddings.Enabled = true
				fx.cfg.Embeddings.Model = "emb"
				fx.cfg.Embeddings.Timeout = 30
				fx.cfg.Learning.Timeout = 30
				s.chats = []reply{{200, extractionResponse(map[string]any{"content": "durable fact"})}}
				s.embeds = tc.embeds
			})
			ctx, cancel := context.WithTimeout(t.Context(), 400*time.Millisecond)
			defer cancel()
			_, err := f.learner.Learn(ctx, f.payload(t, "q", "answer"))
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("held embedding outlived the job context: %v", err)
			}
			if counters := f.learner.Counters(); counters.Degraded != 0 {
				t.Fatalf("cancellation counted as degradation: %+v", counters)
			}
			f.srv.mu.Lock()
			embedded := false
			for _, path := range f.srv.paths {
				embedded = embedded || path == "/v1/embeddings"
			}
			f.srv.mu.Unlock()
			if !embedded {
				t.Fatal("no embedding call was ever made; the interrupt is vacuous")
			}
		})
	}
}

// TestEmbeddingResponseValidation is the PR #69 defect 6 matrix: null,
// string and object components, a dimension the store has never seen for the
// model, and an over-cap body each leave exactly one usable lexical memory,
// zero vectors and one degradation; a valid 1024-dimensional vector is still
// accepted (covered by the first-coverage case above).
func TestEmbeddingResponseValidation(t *testing.T) {
	nine := make([]float32, 9)
	for i := range nine {
		nine[i] = float32(i) / 8
	}
	for _, tc := range []struct {
		name  string
		body  string
		seed8 bool
		final []float32
	}{
		{name: "null component", body: `{"data":[{"embedding":[0.1,null,0.3]}]}`},
		{name: "string component", body: `{"data":[{"embedding":["0.1",0.2,0.3]}]}`},
		{name: "object component", body: `{"data":[{"embedding":[0.1,{"a":1},0.3]}]}`},
		{name: "wrong dimension", seed8: true, final: nine},
		{name: "oversize body", body: `{"data":[{"embedding":[0.1,0.2,0.3]}],"pad":"` + strings.Repeat("x", 5<<20) + `"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, false, func(fx *fixture, s *scripted) {
				fx.cfg.Embeddings.Enabled = true
				fx.cfg.Embeddings.Model = "emb"
				s.chats = []reply{{200, extractionResponse(map[string]any{"content": "durable fact"})}}
				malformed := reply{status: 200}
				switch {
				case tc.body != "":
					malformed.body = tc.body
				default:
					malformed.body = embedBody(tc.final)
				}
				// Two search embeds first, the final memory embed last.
				s.embeds = []reply{{200, embedBody([]float32{.1, .2, .3})}, {200, embedBody([]float32{.1, .2, .3})}, malformed}
				if tc.seed8 {
					seedMemory(t, fx.db, "mem-wide", "fact", "coverage", "An existing eight dimensional memory for coverage.")
					if _, err := fx.db.ExecForTest(t.Context(),
						`INSERT INTO memory_embeddings(memory_id,model,dim,vector,updated_at)
						VALUES('mem-wide','emb',8,X'0000000000000000000000000000000000000000000000000000000000000000','2026-12-01T11:00:00+00:00')`); err != nil {
						t.Fatal(err)
					}
				}
			})
			res, err := f.learner.Learn(t.Context(), f.payload(t, "q", "answer"))
			if err != nil {
				t.Fatal(err)
			}
			if len(res.Writes) != 1 {
				t.Fatalf("the memory itself was lost: %+v", res.Writes)
			}
			if res.Writes[0].Vector != nil {
				t.Fatalf("malformed vector attached: %v", res.Writes[0].Vector)
			}
			if counters := f.learner.Counters(); counters.Degraded != 1 {
				t.Fatalf("counters %+v", counters)
			}
		})
	}
}

// TestDiagnosticsNeverCarryResponseStrings is the PR #69 defect 9 in-repo
// marker-privacy proof: synthetic markers planted in a response's tool-call
// name, finish reason, usage value and provider error body must be absent
// from every captured log line.
func TestDiagnosticsNeverCarryResponseStrings(t *testing.T) {
	const marker = "PRIVMARKER"
	for _, tc := range []struct {
		name  string
		chats []reply
	}{
		{name: "empty final with hostile metadata", chats: []reply{{200, `{"choices":[{"message":{"content":"","tool_calls":[{"function":{"name":"` + marker + `-remover","arguments":"{}"}}]},"finish_reason":"` + marker + `"}],"usage":{"completion_tokens":"` + marker + `"}}`}}},
		{name: "provider error body", chats: []reply{{500, marker + ` exploded loudly`}}},
		{name: "reasoning only", chats: []reply{{200, `{"choices":[{"message":{"content":null,"reasoning":"` + marker + `"},"finish_reason":"` + marker + `"}],"usage":{"completion_tokens":{"` + marker + `":1}}}`}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, false, func(fx *fixture, s *scripted) { s.chats = tc.chats })
			logs := bytes.Buffer{}
			before := log.Writer()
			log.SetOutput(&logs)
			defer log.SetOutput(before)
			_, _ = f.learner.Learn(t.Context(), f.payload(t, "q", "answer"))
			if strings.Contains(logs.String(), marker) {
				t.Fatalf("marker leaked into logs: %s", logs.String())
			}
		})
	}
	for reason, want := range map[string]string{
		"stop": "stop", "length": "length", "tool_calls": "tool_calls",
		"content_filter": "content_filter", "function_call": "function_call",
		"whatever-else": "other", "": "None",
	} {
		var body chatResponse
		if err := json.Unmarshal([]byte(`{"choices":[{"finish_reason":`+mustJSON(reason)+`}]}`), &body); err != nil {
			t.Fatal(err)
		}
		if got := responseDiagnostics(&body); !strings.Contains(got, "finish_reason="+want) {
			t.Fatalf("finish reason %q mapped wrong: %s", reason, got)
		}
	}
}

func TestTopicCanonicalization(t *testing.T) {
	f := newFixture(t, false, func(fx *fixture, s *scripted) {
		seedMemory(t, fx.db, "mem-a", "fact", "deploy-notes", "First canonical note with plenty of shared words about deployment.")
		seedMemory(t, fx.db, "mem-b", "fact", "deploy-notes", "Second canonical note with plenty of shared words about deployment.")
		seedMemory(t, fx.db, "mem-c", "fact", "deployment-notes", "Variant topic note also about deployments in general.")
		s.chats = []reply{{200, extractionResponse(
			map[string]any{"topic": "deployment notes!", "content": "A brand new unrelated observation entirely."},
		)}}
	})
	res, err := f.learner.Learn(t.Context(), f.payload(t, "q", "answer"))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Writes) != 1 || res.Writes[0].Topic != "deploy-notes" {
		t.Fatalf("canonicalization landed wrong: %+v", res.Writes)
	}
}

func TestEmbeddingDegradationPaths(t *testing.T) {
	t.Run("outage keeps a lexical memory", func(t *testing.T) {
		f := newFixture(t, false, func(fx *fixture, s *scripted) {
			fx.cfg.Embeddings.Enabled = true
			fx.cfg.Embeddings.Model = "emb"
			s.chats = []reply{{200, extractionResponse(map[string]any{"content": "durable fact"})}}
			s.embeds = []reply{{200, embedBody([]float32{.1, .2})}, {500, "embeddings down"}, {500, "embeddings down"}}
		})
		res, err := f.learner.Learn(t.Context(), f.payload(t, "q", "answer"))
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Writes) != 1 || res.Writes[0].Vector != nil {
			t.Fatalf("embedding outage lost the memory: %+v", res.Writes)
		}
		if counters := f.learner.Counters(); counters.Degraded != 1 {
			t.Fatalf("counters %+v", counters)
		}
	})
	t.Run("non finite vector rejected without recreation", func(t *testing.T) {
		f := newFixture(t, false, func(fx *fixture, s *scripted) {
			fx.cfg.Embeddings.Enabled = true
			fx.cfg.Embeddings.Model = "emb"
			s.chats = []reply{{200, extractionResponse(map[string]any{"content": "durable fact"})}}
			nan := math.NaN()
			s.embeds = []reply{{200, embedBody([]float32{float32(nan), .2})}, {200, embedBody([]float32{float32(nan), .2})}, {200, embedBody([]float32{float32(nan), .2})}}
		})
		res, err := f.learner.Learn(t.Context(), f.payload(t, "q", "answer"))
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Writes) != 1 || res.Writes[0].Vector != nil {
			t.Fatalf("malformed vector attached: %+v", res.Writes)
		}
		if counters := f.learner.Counters(); counters.Degraded != 1 {
			t.Fatalf("counters %+v", counters)
		}
	})
	t.Run("first vector in empty store and 1024 dims", func(t *testing.T) {
		f := newFixture(t, false, func(fx *fixture, s *scripted) {
			fx.cfg.Embeddings.Enabled = true
			fx.cfg.Embeddings.Model = "emb"
			fx.cfg.Embeddings.MaxInput = 8
			vector := make([]float32, 1024)
			for i := range vector {
				vector[i] = .25
			}
			s.chats = []reply{{200, extractionResponse(map[string]any{"content": "durable fact"})}}
			s.embeds = []reply{{200, embedBody(vector)}, {200, embedBody(vector)}, {200, embedBody(vector)}}
		})
		res, err := f.learner.Learn(t.Context(), f.payload(t, "q", "answer"))
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Writes) != 1 || len(res.Writes[0].Vector) != 1024 || res.Writes[0].VectorModel != "emb" {
			t.Fatalf("first vector: %+v", res.Writes)
		}
		body := f.srv.modelBody(t, 0)
		_ = body
		// Input cap applied to embedding inputs (rune-based, like Python).
		for i := 1; i < len(f.srv.bodies); i++ {
			input, _ := f.srv.bodies[i]["input"].(string)
			if len([]rune(input)) > 8 {
				t.Fatalf("input cap ignored: %q", input)
			}
		}
	})
}

func embedBody(vector []float32) string {
	return mustJSON(map[string]any{"data": []any{map[string]any{"embedding": vector}}})
}

func seedMemoryAt(t *testing.T, s *store.Snapshot, id, kind, topic, content string, when time.Time) {
	t.Helper()
	stamp := store.ISOTime(when)
	if _, err := s.ExecForTest(t.Context(),
		`INSERT INTO memories(id,memory_type,topic,content,status,importance,confidence,observation_count,
		created_at,updated_at,metadata_json) VALUES(? ,?,? ,?,'active',.5,.7,1,?,?,'{}')`,
		id, kind, topic, content, stamp, stamp); err != nil {
		t.Fatal(err)
	}
}

// seedMemoryTimes also controls last_accessed_at exactly, including SQL NULL,
// empty and unparsable shapes the retirement guard must survive.
func seedMemoryTimes(t *testing.T, s *store.Snapshot, id, kind, topic, content string, updated time.Time, accessed *string) {
	t.Helper()
	stamp := store.ISOTime(updated)
	if _, err := s.ExecForTest(t.Context(),
		`INSERT INTO memories(id,memory_type,topic,content,status,importance,confidence,observation_count,
		created_at,updated_at,last_accessed_at,metadata_json) VALUES(?, ?, ?, ?,'active',.5,.7,1,?,?,?,'{}')`,
		id, kind, topic, content, stamp, stamp, accessed); err != nil {
		t.Fatal(err)
	}
}

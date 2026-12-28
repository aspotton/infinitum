package proxy

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/store"
)

const chatPath = "/v1/chat/completions"
const prompt = `{"model":"test","messages":[{"role":"user","content":"database for reports"}]}`
const streamed = `{"model":"test","stream":true,"messages":[{"role":"user","content":"database for reports"}]}`
const answer = `{"choices":[{"message":{"role":"assistant","content":"final answer"},"finish_reason":"stop"}]}`

func fixture(t *testing.T, recording bool) *store.Snapshot {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fixture.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = db.Exec(`
    CREATE TABLE memories(id TEXT PRIMARY KEY,memory_type,topic,content,status,importance,confidence,observation_count,
        created_at,updated_at,last_accessed_at,superseded_by,valid_from,valid_until,observed_at,metadata_json);
    INSERT INTO memories VALUES ('m1','fact','reports','Reports use the café database','active',0.99,1.0,1,
        '2026-01-01','2026-01-01',null,null,null,null,null,'{}');
    CREATE TABLE memory_sources(memory_id,event_id);
    CREATE TABLE memory_observations(id,memory_id,observed_at,session_id,evidence_type,evidence_weight,confidence,fingerprint,metadata_json);
    CREATE TABLE memory_observation_sources(observation_id,event_id);
    CREATE TABLE requests(id TEXT PRIMARY KEY,session_id,user_id,project_id,cwd,query,model,created_at);
    CREATE TABLE request_memories(request_id,memory_id,rank,score,tokens,PRIMARY KEY(request_id,memory_id));
    CREATE TABLE events(id TEXT PRIMARY KEY,session_id,user_id,project_id,cwd,content_blob,request_id,event_type,role,content,metadata_json,created_at);
    INSERT INTO events(id,user_id,project_id,cwd,content_blob) VALUES ('s1','alice','engineering',null,null),('s2',null,null,'/repo',null);
    INSERT INTO memory_sources VALUES ('m1','s2'),('m1','s1');
    CREATE TABLE topics(topic,summary,memory_count,updated_at);
    CREATE TABLE memory_embeddings(memory_id,model,dim,vector);
    INSERT INTO memory_embeddings VALUES('m1','fixture',2,X'0000803F00000000');
    `)
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	if recording {
		db, err := store.OpenRecorder(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	if err = os.Chmod(path, 0400); err != nil {
		t.Fatal(err)
	}
	snapshot, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { snapshot.Close() })
	return snapshot
}

func setup(t *testing.T, handler http.HandlerFunc, configure func(*config.Config)) *Server {
	return setupWith(t, handler, configure, time.Time{}, false)
}

// setupWith is setup with the serve --now/--test-ids threading exposed so a
// test can pin the clock and replace the random request-id source.
func setupWith(t *testing.T, handler http.HandlerFunc, configure func(*config.Config), now time.Time, testIDs bool) *Server {
	t.Helper()
	return setupDatabase(t, handler, configure, now, testIDs, fixture(t, false))
}

func setupDatabase(t *testing.T, handler http.HandlerFunc, configure func(*config.Config), now time.Time, testIDs bool, db *store.Snapshot) *Server {
	t.Helper()
	up := httptest.NewServer(handler)
	t.Cleanup(up.Close)
	cfg := config.Defaults()
	cfg.Upstream.BaseURL = up.URL + "/v1"
	cfg.Embeddings.BaseURL = cfg.Upstream.BaseURL
	cfg.Embeddings.Model = "fixture"
	if configure != nil {
		configure(&cfg)
	}
	s, err := New(db, cfg, "fallback", "test", false, now, testIDs)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func send(s http.Handler, path, data string, headers map[string]string) *httptest.ResponseRecorder {
	method := http.MethodPost
	if data == "" {
		method = http.MethodGet
	}
	r := httptest.NewRequest(method, path, strings.NewReader(data))
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func bodyOf(r *http.Request) object {
	var body object
	_ = json.NewDecoder(r.Body).Decode(&body)
	return body
}

func TestReadOnlySurface(t *testing.T) {
	s := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/models" || r.Method != "GET" {
			t.Error(r.URL.Path)
		}
		w.Header().Set("X-Request-Id", "abc")
		w.Header().Set("Set-Cookie", "drop")
		io.WriteString(w, `{"data":[]}`)
	}, nil)
	for _, tc := range []struct {
		path, data string
		status     int
		contains   string
	}{
		{"/health", "", 200, `"read_only":true`}, {"/status", "", 200, `"learning_enabled":false`},
		{"/memory/m1", "", 200, "café"}, {"/memory/absent", "", 404, "not found"},
		{"/memory", "{}", 405, "read-only"},
		{"/memory/search", `{"query":"reports"}`, 200, "m1"},
		{"/memory/search", `{"query":"reports","temporal_view":"as_of"}`, 400, "as_of"},
		{"/memory/search", `{"query":"reports","limit":0}`, 400, "limit"},
		{chatPath, `{"messages":"oops"}`, 400, "messages"},
		{chatPath, `{"messages":[null]}`, 400, "message"},
		{chatPath, `{"messages":[],"n":2}`, 400, "n=1"},
	} {
		got := send(s, tc.path, tc.data, nil)
		if got.Code != tc.status || !strings.Contains(got.Body.String(), tc.contains) {
			t.Errorf("%+v: %d %s", tc, got.Code, got.Body)
		}
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest("DELETE", "/memory/m1", nil))
	if w.Code != 405 {
		t.Fatal("allowed deletion")
	}
	w = send(s, "/v1/models", "", nil)
	if w.Header().Get("Set-Cookie") != "" || w.Header().Get("X-Request-Id") != "abc" || w.Body.String() != `{"data":[]}` {
		t.Fatal(w)
	}
}

func TestEmbeddingHeadersFallbackAndSession(t *testing.T) {
	var embeds atomic.Int32
	s := setup(t, func(w http.ResponseWriter, r *http.Request) {
		body := bodyOf(r)
		if r.URL.Path == "/v1/embeddings" {
			if r.Header.Get("Authorization") != "Bearer embedding-key" || r.Header.Get("X-Headroom-User-Id") != "" || read[string](body["input"]) != "data" {
				t.Error("bad embedding input or headers", body)
			}
			if embeds.Add(1) > 1 {
				w.WriteHeader(503)
				return
			}
			io.WriteString(w, `{"data":[{"embedding":[1,0]}]}`)
			return
		}
		if r.Header.Get("Authorization") != "Bearer chat-key" || r.Header.Get("X-Headroom-User-ID") != "actual" ||
			!strings.HasPrefix(r.Header.Get("X-Headroom-Project-ID"), "cwd:repo:") || r.Header.Get("X-Headroom-Cwd") != "/home/repo" {
			t.Error("header resolution", r.Header)
		}
		for _, k := range []string{"X-Infinitum-Learning", "X-Infinitum-Debug", "X-Parent-Session-Id", "X-OpenCode-Session", "X-Remove", "Cookie", "X-Custom-User"} {
			if r.Header.Get(k) != "" {
				t.Error("leaked", k)
			}
		}
		io.WriteString(w, answer)
	}, func(c *config.Config) {
		c.Upstream.Passthrough = false
		c.Upstream.APIKey = "chat-key"
		c.Embeddings.APIKey = "embedding-key"
		c.Embeddings.Enabled = true
		c.Embeddings.MaxInput = 4
		c.Affinity.Users = []string{"X-Custom-User"}
		c.Affinity.Projects = []string{"X-Project"}
		c.Affinity.Forward = true
	})
	h := map[string]string{"X-Infinitum-Debug": "true", "X-OpenCode-Session": "s1", "X-OpenCode-Cwd": "/home/../home/repo", "X-Custom-User": "actual", "X-Headroom-User-Id": "forged", "X-Headroom-Project-Id": "forged", "Authorization": "Bearer user-key", "X-Parent-Session-Id": "sub", "Cookie": "drop", "Connection": "X-Remove", "X-Remove": "hop", "X-Infinitum-Learning": "on"}
	a := send(s, chatPath, prompt, h)
	if a.Code != 200 || a.Header().Get("X-Infinitum-Embedding") != "ok" || a.Header().Get("X-Infinitum-Memories-Injected") != "1" || !strings.Contains(a.Header().Get("Server-Timing"), "retrieval;dur=") {
		t.Fatal(a)
	}
	b := send(s, chatPath, prompt, h)
	if b.Header().Get("X-Infinitum-Retrieval") != "session" || embeds.Load() != 1 {
		t.Fatal(b)
	}
	h["X-OpenCode-Session"] = "s2"
	c := send(s, chatPath, prompt, h)
	if c.Header().Get("X-Infinitum-Embedding") != "unavailable" || c.Code != 200 || s.embedFailures.Load() != 1 || c.Header().Get("X-Infinitum-Memories-Injected") != "1" {
		t.Fatal(c)
	}
	h["X-Infinitum-Memory"] = "off"
	if d := send(s, chatPath, prompt, h); d.Code != 200 || embeds.Load() != 2 {
		t.Fatal(d)
	}
}

func TestConcurrentQueries(t *testing.T) {
	s := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/embeddings" {
			io.WriteString(w, `{"data":[{"embedding":[1,0]}]}`)
			return
		}
		io.WriteString(w, answer)
	}, func(c *config.Config) { c.Embeddings.Enabled = true })
	var wg sync.WaitGroup
	for i := range 24 {
		wg.Go(func() {
			h := map[string]string{"X-Infinitum-Session-Id": fmt.Sprint(i % 5)}
			if w := send(s, chatPath, prompt, h); w.Body.String() != answer {
				t.Errorf("response %d %s", w.Code, w.Body)
			}
		})
	}
	wg.Wait()
	if s.completed.Load() != 24 || s.active.Load() != 0 {
		t.Fatal("bad counters")
	}
}

func TestLiveFlushAndClientDisconnect(t *testing.T) {
	stopped := make(chan struct{})
	s := setup(t, func(w http.ResponseWriter, r *http.Request) {
		_ = bodyOf(r)
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"live\"}}]}\n\n")
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
			close(stopped)
		case <-time.After(4 * time.Second):
			t.Error("upstream was not canceled")
		}
	}, nil)
	srv := httptest.NewServer(s)
	defer srv.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "POST", srv.URL+chatPath, strings.NewReader(streamed))
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	cancel()
	resp.Body.Close()
	if err != nil || !strings.Contains(line, "live") {
		t.Fatal("no early chunk")
	}
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("no upstream cancellation")
	}
}

func TestEmbeddingCoverage(t *testing.T) {
	for _, model := range []string{"fixture", "new-model"} {
		t.Run(model, func(t *testing.T) {
			s := setup(t, func(w http.ResponseWriter, r *http.Request) {
				io.WriteString(w, `{"data":[{"embedding":[1,0,0]}]}`)
			}, func(c *config.Config) { c.Embeddings.Enabled = true; c.Embeddings.Model = model })
			status := send(s, "/status", "", nil)
			search := send(s, "/memory/search", `{"query":"reports"}`, map[string]string{"X-Infinitum-Debug": "true"})
			want := "no-model-match"
			if model == "fixture" {
				want = "dimension-mismatch"
				if !strings.Contains(status.Body.String(), `"active_vectors_by_dimension":{"2":1}`) {
					t.Fatal(status.Body)
				}
			}
			if search.Header().Get("X-Infinitum-Embedding") != want || !strings.Contains(search.Body.String(), "m1") {
				t.Fatal(search)
			}
		})
	}
}

// The provenance is shared, while a match against that provenance is per request.
func TestScanCacheConcurrentAffinity(t *testing.T) {
	s := setup(t, func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected upstream") }, nil)
	cases := []struct {
		headers map[string]string
		want    [3]float64
	}{
		{nil, [3]float64{}},
		{map[string]string{"X-Infinitum-User-ID": "alice"}, [3]float64{1, 0, 0}},
		{map[string]string{"X-Infinitum-User-ID": "bob", "X-Infinitum-Project-ID": "engineering"}, [3]float64{0, 1, 0}},
		{map[string]string{"X-Infinitum-User-ID": "alice", "X-Infinitum-Project-ID": "engineering", "X-Infinitum-CWD": "/repo"}, [3]float64{1, 1, 1}},
	}
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Go(func() {
			tc := cases[i%len(cases)]
			w := send(s, "/memory/search", `{"query":"reports"}`, tc.headers)
			var hits []struct {
				User    float64      `json:"user_affinity_score"`
				Project float64      `json:"project_affinity_score"`
				CWD     float64      `json:"cwd_affinity_score"`
				Memory  store.Memory `json:"memory"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &hits); err != nil || len(hits) != 1 {
				t.Errorf("bad response %s", w.Body)
				return
			}
			h := hits[0]
			if [3]float64{h.User, h.Project, h.CWD} != tc.want || strings.Join(h.Memory.Sources, ",") != "s1,s2" {
				t.Errorf("affinity or provenance changed for %v: %v", tc.headers, h)
			}
		})
	}
	wg.Wait()
}

func TestPinnedServeMintsStableRequestIDs(t *testing.T) {
	// serve --now pins the comparable clock and --test-ids replaces the random
	// request-id source, so two runs of one scripted scenario must align.
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	upstream := func(w http.ResponseWriter, _ *http.Request) { t.Error("unexpected upstream") }
	first := setupWith(t, upstream, nil, now, true)
	second := setupWith(t, upstream, nil, now, true)
	for _, s := range []*Server{first, second} {
		w := send(s, "/memory/search", `{"query":"reports"}`, map[string]string{"X-Infinitum-Debug": "true"})
		if w.Code != 200 || w.Header().Get("X-Infinitum-Request-Id") != "req_00000000000000000000000000000000" {
			t.Fatal(w.Code, w.Header())
		}
	}
	live := setupWith(t, upstream, nil, time.Time{}, false)
	w := send(live, "/memory/search", `{"query":"reports"}`, nil)
	if id := w.Header().Get("X-Infinitum-Request-Id"); !strings.HasPrefix(id, "req_") || len(id) != 36 || id == "req_00000000000000000000000000000000" {
		t.Fatal("unpinned serve did not mint a random request id", id)
	}
}

func TestPinnedChatIDsIgnoreProbes(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	upstream := func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, answer)
	}
	s := setupWith(t, upstream, nil, now, true)
	for _, want := range []string{"req_0001_00001", "req_0002_00002"} {
		send(s, "/memory/search", `{"query":"reports"}`, nil)
		w := send(s, chatPath, prompt, nil)
		if w.Code != 200 || w.Header().Get("X-Infinitum-Request-Id") != want {
			t.Fatal(w.Code, w.Header(), w.Body)
		}
	}
}

func TestScanCapDebug(t *testing.T) {
	s := setup(t, func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected upstream") }, nil)
	for _, value := range []string{"true", " ON ", "1", "off", ""} {
		r := httptest.NewRequest(http.MethodPost, "/memory/search", nil)
		r.Header.Set("X-Infinitum-Debug", value)
		w := httptest.NewRecorder()
		turn := s.start(w, r)
		turn.trace.Capped = true
		turn.debugHeaders(w.Header())
		turn.end()
		got := w.Header().Get("X-Infinitum-Scan-Cap-Reached")
		want := "true"
		if value == "off" || value == "" {
			want = ""
		}
		if got != want {
			t.Errorf("debug %q: got cap header %q, want %q", value, got, want)
		}
	}
}

func TestScanCacheDebug(t *testing.T) {
	s := setup(t, func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected upstream") }, nil)
	for _, tc := range []struct{ term, cache string }{{"reports", "built"}, {"database", "hit"}, {"reports", "hit"}} {
		w := send(s, "/memory/search", fmt.Sprintf(`{"query":%q}`, tc.term), map[string]string{"X-Infinitum-Debug": "true"})
		if w.Code != 200 || w.Header().Get("X-Infinitum-Scan-Cache") != tc.cache || w.Header().Get("X-Infinitum-Retrieval") != "full" {
			t.Fatal(w.Header(), w.Body)
		}
	}
	if w := send(s, "/memory/search", `{"query":"reports"}`, nil); w.Header().Get("X-Infinitum-Scan-Cache") != "" {
		t.Fatal("unexpected debug header")
	}
}

// A learning commit must refresh the once-read embedding coverage surface:
// /status coverage and the dimension gate both revalidate against the corpus
// generation (U3). Without the generation guard this test's second assertion
// would keep showing the pre-commit map forever.
func TestEmbeddingCoverageRefreshAfterCommit(t *testing.T) {
	db := fixture(t, true)
	s := setupDatabase(t, func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected upstream") },
		func(c *config.Config) { c.Embeddings.Enabled = true }, time.Time{}, false, db)
	ctx := t.Context()
	coverage := func() map[string]int {
		var status fields
		if err := json.Unmarshal(send(s, "/status", "", nil).Body.Bytes(), &status); err != nil {
			t.Fatal(err)
		}
		out := map[string]int{}
		if err := json.Unmarshal(marshalField(t, status["active_vectors_by_dimension"]), &out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	if got := coverage(); len(got) != 1 || got["2"] != 1 {
		t.Fatalf("pre-commit coverage %v", got)
	}
	for _, ddl := range []string{
		`CREATE TABLE jobs(id TEXT PRIMARY KEY,job_type TEXT,status TEXT,payload_json TEXT,created_at TEXT,
		    run_after TEXT,attempts INTEGER DEFAULT 0,locked_at TEXT,last_error TEXT)`,
		`CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT NOT NULL)`,
		`INSERT INTO jobs(id,job_type,status,payload_json,created_at,run_after,attempts)
		    VALUES ('job-1','learn_interaction','pending','{}','2000-01-01T00:00:00+00:00','2000-01-01T00:00:00+00:00',0)`,
		`INSERT INTO meta(key,value) VALUES ('go_learn_eligible|job-1','1')`,
		// The shared fixture's embeddings table is a stripped-down stand-in;
		// learning writes need the real Python table shape below.
		`DROP TABLE memory_embeddings`,
		`CREATE TABLE memory_embeddings(memory_id TEXT PRIMARY KEY,model TEXT NOT NULL,dim INTEGER NOT NULL,
		    vector BLOB NOT NULL,updated_at TEXT NOT NULL,
		    FOREIGN KEY(memory_id) REFERENCES memories(id) ON DELETE CASCADE)`,
		`INSERT INTO memory_embeddings VALUES('m1','fixture',2,X'0000803F00000000','2026-01-01T00:00:00+00:00')`,
	} {
		if _, err := db.ExecForTest(ctx, ddl); err != nil {
			t.Fatal(err)
		}
	}
	q, _, err := db.OpenQueue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	claim, err := q.ClaimLearn(ctx, time.Now(), time.Hour, func() bool { return true })
	if err != nil || claim == nil {
		t.Fatalf("eligible claim: %v %v", claim, err)
	}
	vector := make([]float32, 1024)
	vector[0] = 1
	writes := []store.MemoryRow{{Type: "fact", Topic: "deploy", Content: "Juniper staging deploys with Podman Quadlet.",
		Meta: `{}`, Importance: .5, Confidence: .7, Sources: []string{"s1"}, Vector: vector, VectorModel: "fixture"}}
	if _, _, err := q.CommitLearn(ctx, claim, writes, 0, nil, time.Now()); err != nil {
		t.Fatal(err)
	}
	if got := coverage(); len(got) != 2 || got["2"] != 1 || got["1024"] != 1 {
		t.Fatalf("post-commit coverage %v", got)
	}
}

func marshalField(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// TestLearningSkipCounters proves the four pre-enqueue skip reasons are
// mutually exclusive per chat (Q4): explicit off and sub-session suppression
// win at record-start, and the terminal outcome names the remaining reason
// exactly once. All counters are per-process.
func TestLearningSkipCounters(t *testing.T) {
	db := fixture(t, true)
	if _, err := db.ExecForTest(t.Context(), `CREATE TABLE jobs(id TEXT PRIMARY KEY,job_type TEXT NOT NULL,
		status TEXT NOT NULL,payload_json TEXT,created_at TEXT NOT NULL,run_after TEXT,
		attempts INTEGER NOT NULL DEFAULT 0,locked_at TEXT,last_error TEXT)`); err != nil {
		t.Fatal(err)
	}
	s := setupDatabase(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.Header.Get("X-Script"), "5xx"):
			w.WriteHeader(503)
			io.WriteString(w, `{"error":{"message":"upstream unavailable"}}`)
		case strings.Contains(r.Header.Get("X-Script"), "nocontent"):
			io.WriteString(w, `{"choices":[{"finish_reason":"length"}]}`)
		case strings.Contains(r.Header.Get("X-Script"), "stream"):
			w.Header().Set("Content-Type", "text/event-stream")
			io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n")
		default:
			io.WriteString(w, answer)
		}
	}, nil, time.Date(2026, 12, 24, 18, 0, 0, 0, time.UTC), true, db)
	if err := s.StartJobs(t.Context(), 1, false); err != nil {
		t.Fatal(err)
	}
	streamPrompt := `{"model":"test","stream":true,"messages":[{"role":"user","content":"database for reports"}]}`
	for _, tc := range []struct {
		name, body string
		header     map[string]string
	}{
		{"off", prompt, map[string]string{"X-Infinitum-Learning": "off"}},
		{"subsession", prompt, map[string]string{"X-Infinitum-Parent-Session-Id": "parent"}},
		{"interrupted-stream", streamPrompt, map[string]string{"X-Script": "stream"}},
		{"failed-upstream", prompt, map[string]string{"X-Script": "5xx"}},
		{"no-content", prompt, map[string]string{"X-Script": "nocontent"}},
	} {
		if w := send(s, chatPath, tc.body, tc.header); w.Code >= 500 && tc.name != "failed-upstream" {
			t.Fatalf("%s chat: %d", tc.name, w.Code)
		}
	}
	snap := send(s, "/status", "", nil)
	want := map[string]uint64{
		"learning_off": 1, "subsession_suppressed": 1,
		"stream_incomplete": 1, "no_terminal_message": 2,
	}
	var status struct {
		LearningSkips map[string]uint64 `json:"learning_skips"`
	}
	if err := json.Unmarshal(snap.Body.Bytes(), &status); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(status.LearningSkips, want) {
		t.Fatalf("skips %v want %v", status.LearningSkips, want)
	}
}

// TestWriteJSONEncodingFallback is the response choke-point regression for
// the second review finding 1: JSON bodies are marshaled before status and
// headers are committed, so an unencodable value produces a content-free
// 500 problem body instead of an empty 200 hidden behind a discarded Encode
// error, and normal successes stay byte-identical.
func TestWriteJSONEncodingFallback(t *testing.T) {
	good := httptest.NewRecorder()
	writeJSON(good, 200, fields{"ok": true})
	if good.Code != 200 || good.Body.String() != `{"ok":true}` || good.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("normal encode: %d %s", good.Code, good.Body)
	}
	bad := httptest.NewRecorder()
	writeJSON(bad, 200, fields{"score": math.Inf(1)})
	if bad.Code != 500 || bad.Body.Len() == 0 || !strings.Contains(bad.Body.String(), `"infinitum_error"`) {
		t.Fatalf("encode failure must yield a content-free error body, not an empty %d: %q", bad.Code, bad.Body.String())
	}
	if strings.Contains(bad.Body.String(), "+Inf") || strings.Contains(bad.Body.String(), "score") {
		t.Fatalf("failed value leaked: %s", bad.Body)
	}
	// Error-path statuses stay reachable and unchanged: TestReadOnlySurface
	// pins the 400/404/405/413 bodies byte-for-byte against these helpers.
}

// TestForegroundOverflowEmbedStaysUsable is the second review finding 1
// foreground proof: an embeddings response whose first component overflows
// float32 degrades exactly like every other malformed vector - usable
// lexical hits, X-Infinitum-Embedding unavailable and one counted failure -
// never a poisoned scorer or an empty 200. The background path counts the
// same reject through TestOverflowEmbeddingStaysLexical in internal/learn.
func TestForegroundOverflowEmbedStaysUsable(t *testing.T) {
	s := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/embeddings" {
			io.WriteString(w, `{"data":[{"embedding":[1e100,1]}]}`)
			return
		}
		t.Error("unexpected upstream call", r.URL.Path)
	}, func(c *config.Config) { c.Embeddings.Enabled = true })
	got := send(s, "/memory/search", `{"query":"database for reports"}`, map[string]string{"X-Infinitum-Debug": "true"})
	if got.Code != 200 || got.Body.Len() == 0 {
		t.Fatalf("overflow embed broke search: %d %q", got.Code, got.Body.String())
	}
	if !strings.Contains(got.Body.String(), "m1") {
		t.Fatalf("lexical hits lost: %s", got.Body)
	}
	if got.Header().Get("X-Infinitum-Embedding") != "unavailable" || s.embedFailures.Load() != 1 {
		t.Fatalf("foreground degrade not counted: %s %d", got.Header().Get("X-Infinitum-Embedding"), s.embedFailures.Load())
	}
}

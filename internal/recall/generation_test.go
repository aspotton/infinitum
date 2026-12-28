package recall

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/store"
)

const genSchema = `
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

type coherence struct {
	db    *store.Snapshot
	queue *store.Queue
	eng   *Engine
	now   time.Time
}

func newCoherence(t *testing.T) *coherence {
	t.Helper()
	path := t.TempDir() + "/record.db"
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(genSchema); err != nil {
		t.Fatal(err)
	}
	db.Close()
	s, err := store.OpenRecorder(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	eng, err := New(s, config.Defaults(), now, "fallback")
	if err != nil {
		t.Fatal(err)
	}
	eng.Freeze()
	if err = s.RecordRequest(t.Context(), store.Request{ID: "req", Session: "ses", Query: "hello", Model: "m", CreatedAt: store.ISOTime(now)},
		store.NewEvent{ID: "r", Type: "request.received", Content: "[]", Metadata: json.RawMessage(`{}`), CreatedAt: store.ISOTime(now)},
		store.NewEvent{ID: "u", Type: "message.user", Role: "user", Content: "hello", Metadata: json.RawMessage(`{}`), CreatedAt: store.ISOTime(now)}, nil); err != nil {
		t.Fatal(err)
	}
	if err = s.AppendEvents(t.Context(), "req", store.NewEvent{ID: "a", Type: "message.assistant",
		Role: "assistant", Content: "hi", Metadata: json.RawMessage(`{}`), CreatedAt: store.ISOTime(now)}); err != nil {
		t.Fatal(err)
	}
	q, _, _, err := s.OpenQueueLearn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return &coherence{db: s, queue: q, eng: eng, now: now}
}

// enroll stages and publishes one eligible learn job, returning the live
// learn claim so the test can commit a creation write-set through the
// product path.
func (c *coherence) enroll(t *testing.T, jobID string) *store.Claim {
	t.Helper()
	answer := store.NewEvent{ID: "a-" + jobID, Type: "message.assistant", Role: "assistant",
		Content: "ok", Metadata: json.RawMessage(`{}`), CreatedAt: store.ISOTime(c.now)}
	job := store.InteractionJob{ID: jobID, Request: "req", Received: "r", User: "u", Assistant: answer.ID, Learn: true}
	if err := c.queue.AppendAnswer(t.Context(), "req", []store.NewEvent{answer}, job); err != nil {
		t.Fatal(err)
	}
	prepared, err := c.queue.Claim(t.Context(), c.now, time.Minute, func() bool { return true })
	if err != nil || prepared == nil {
		t.Fatal(prepared, err)
	}
	if err = c.queue.Publish(t.Context(), prepared, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	claimed, err := c.queue.ClaimLearn(t.Context(), c.now.Add(time.Second), time.Minute, func() bool { return true })
	if err != nil || claimed == nil {
		t.Fatal(claimed, err)
	}
	return claimed
}

func (c *coherence) commit(t *testing.T, row store.MemoryRow) {
	t.Helper()
	if _, _, err := c.queue.CommitLearn(t.Context(), c.enroll(t, "job-"+row.Topic), []store.MemoryRow{row}, 0, nil, c.now); err != nil {
		t.Fatal(err)
	}
}

func zebraRow() store.MemoryRow {
	return store.MemoryRow{Type: "fact", Topic: "zebra", Content: "The zebra migrations run on sundays",
		Meta: "{}", Importance: .5, Confidence: .7, Sources: []string{"u"}}
}

// TestCommittedMemoryVisibleThroughEverySurface proves fresh-session recall:
// search, candidate shortlist lookups and actual chat injection all see a
// committed memory on a process that already warmed the caches.
func TestCommittedMemoryVisibleThroughEverySurface(t *testing.T) {
	c := newCoherence(t)
	// Warm the scan index and the session pin on the empty corpus.
	if res, err := c.eng.ForRequest(t.Context(), nil, nil).Search(Query{Query: "zebra", Limit: 5, View: "current"}); err != nil || len(res.Hits) != 0 {
		t.Fatal(res.Hits, err)
	}
	session := "ses"
	messages := []Message{{"role": json.RawMessage(`"user"`), "content": json.RawMessage(`"what about zebra migrations"`)}}
	for _, pass := range []string{"", "session"} {
		compiled, err := c.eng.Compile(CompileRequest{Session: &session, Messages: messages})
		if err != nil {
			t.Fatal(err)
		}
		if pass == "session" && compiled.Trace.Mode != "session" {
			t.Fatal("second compile missed the session pin:", compiled.Trace.Mode)
		}
	}
	c.commit(t, zebraRow())
	res, err := c.eng.ForRequest(t.Context(), nil, nil).Search(Query{Query: "zebra", Limit: 5, View: "current"})
	if err != nil || len(res.Hits) != 1 {
		t.Fatalf("warmed engine hid the committed memory: %v %v", res.Hits, err)
	}
	compiled, err := c.eng.Compile(CompileRequest{Session: &session, Messages: messages})
	if err != nil {
		t.Fatal(err)
	}
	if compiled.Trace.Mode == "session" {
		t.Fatal("session pin survived the learning commit")
	}
	if len(compiled.IDs) != 1 {
		t.Fatalf("injection missed the new memory: %+v", compiled.Block)
	}
	// A brand-new engine (fresh session) sees it too, and vector cache
	// regeneration keys off the same generation.
	again, err := c.eng.ForRequest(t.Context(), nil, nil).Search(Query{Query: "zebra", Limit: 5, View: "all"})
	if err != nil || len(again.Hits) != 1 {
		t.Fatalf("fresh search lost the memory: %v %v", again.Hits, err)
	}
}

// TestSessionPinCarriesTheComputedGeneration is the PR #69 defect 4
// regression: a commit landing between the search that produced a block and
// the pin publication must not let the block be stamped at the post-commit
// generation. A wrong-generation pin may only ever miss, never serve, so the
// next request in the same session must see the new memory and a fresh
// session must agree with it.
func TestSessionPinCarriesTheComputedGeneration(t *testing.T) {
	c := newCoherence(t)
	session, raced := "ses", "raced"
	messages := []Message{{"role": json.RawMessage(`"user"`), "content": json.RawMessage(`"what about zebra migrations"`)}}
	if compiled, err := c.eng.Compile(CompileRequest{Session: &session, Messages: messages}); err != nil {
		t.Fatal(err)
	} else if len(compiled.IDs) != 0 {
		t.Fatal(compiled.IDs)
	}
	// Warm hits on an unchanged corpus stay intact.
	if compiled, err := c.eng.Compile(CompileRequest{Session: &session, Messages: messages}); err != nil {
		t.Fatal(err)
	} else if compiled.Trace.Mode != "session" {
		t.Fatal("unchanged corpus missed the session pin:", compiled.Trace.Mode)
	}
	fired := false
	observer := func(Trace, time.Duration) {
		if fired {
			return
		}
		fired = true
		c.commit(t, zebraRow())
	}
	// A never-before-seen session: the miss path searches, the observer
	// commits mid-request, and the block is then about to be pinned.
	if _, err := c.eng.ForRequest(t.Context(), nil, observer).Compile(
		CompileRequest{Session: &raced, Messages: messages}); err != nil {
		t.Fatal(err)
	}
	if !fired {
		t.Fatal("the search observer never ran")
	}
	compiled, err := c.eng.Compile(CompileRequest{Session: &raced, Messages: messages})
	if err != nil {
		t.Fatal(err)
	}
	if len(compiled.IDs) != 1 {
		t.Fatalf("a stale block was pinned under the new generation: %+v %s", compiled.Block, compiled.Trace.Mode)
	}
	fresh, err := c.eng.Compile(CompileRequest{Session: ptr("other"), Messages: messages})
	if err != nil {
		t.Fatal(err)
	}
	if fresh.Trace.Mode == "session" || len(fresh.IDs) != 1 || fresh.IDs[0] != compiled.IDs[0] {
		t.Fatalf("fresh session disagrees: %+v %s", fresh.Block, fresh.Trace.Mode)
	}
}

func ptr(v string) *string { return &v }

// TestStaleIndexNeverServesOrPublishes is the negative control: an index
// stamped at an older generation must be treated as absent. If a stale
// index could ever be published over a commit, this cache-level check fails.
func TestStaleIndexNeverServesOrPublishes(t *testing.T) {
	c := newCoherence(t)
	c.eng.cache.ready.Store(&scanIndex{generation: c.db.Generation() + 1, rows: []store.Candidate{}})
	if c.eng.cache.fresh() != nil {
		t.Fatal("generation-skewed index published as fresh")
	}
	c.eng.cache.ready.Store(&scanIndex{generation: c.db.Generation(), rows: []store.Candidate{}})
	if c.eng.cache.fresh() == nil {
		t.Fatal("current index rejected")
	}
	// Bumping the generation invalidates both the published index and the
	// cached active count in one rule.
	c.commit(t, zebraRow())
	if c.eng.cache.fresh() != nil {
		t.Fatal("commit did not invalidate the scan index")
	}
	seen := false
	for range 3 {
		if _, err := c.eng.ForRequest(t.Context(), nil, nil).Search(Query{Query: "zebra", Limit: 5, View: "current"}); err != nil {
			t.Fatal(err)
		}
		if c.eng.cache.count.Load() != nil && c.eng.cache.count.Load().generation == c.db.Generation() {
			seen = true
		}
	}
	if !seen {
		t.Fatal("active count cache never revalidated against the generation")
	}
}

// TestOlderCompletionCannotEvictNewerPin is the second review finding 5
// unit regression: a compile computed under an older corpus generation must
// not evict the valid newer session pin when it finally publishes. After the
// stale compile returns, the next same-session request must hit session
// mode on the new generation, not full-scan around a deleted pin.
func TestOlderCompletionCannotEvictNewerPin(t *testing.T) {
	c := newCoherence(t)
	session := "nested"
	req := CompileRequest{Session: &session, Messages: []Message{{
		"role": json.RawMessage(`"user"`), "content": json.RawMessage(`"what about zebra migrations"`),
	}}}
	fired := false
	engine := c.eng.ForRequest(t.Context(), nil, func(Trace, time.Duration) {
		if fired {
			return
		}
		fired = true
		c.commit(t, zebraRow())
		// Warm the new generation twice: the second request proves the pin
		// is live before the stale outer compile gets a chance to publish.
		for i := range 2 {
			fresh, err := c.eng.Compile(req)
			if err != nil || len(fresh.IDs) != 1 || (i == 1 && fresh.Trace.Mode != "session") {
				t.Fatal("failed to warm new generation", err, fresh.Trace.Mode, fresh.IDs)
			}
		}
	})
	if _, err := engine.Compile(req); err != nil || !fired {
		t.Fatal("setup", err, fired)
	}
	next, err := c.eng.Compile(req)
	if err != nil || len(next.IDs) != 1 {
		t.Fatal("fresh result missing", err, next.IDs)
	}
	if next.Trace.Mode != "session" {
		t.Fatalf("older result evicted the valid new pin: got mode %s, want session", next.Trace.Mode)
	}
}

// TestNonFiniteVectorComponentServesLexicalHits is the second review
// finding 1 scoring defense: a non-finite query-vector component yields no
// NaN — cosine's clamp propagates NaN through Go's min/max — and the hit
// still carries its lexical scores, so the assembled response stays
// JSON-encodable. If either finiteness gate regresses, the marshal or the
// hit assertion fails.
func TestNonFiniteVectorComponentServesLexicalHits(t *testing.T) {
	c := newCoherence(t)
	c.eng.cfg.Embeddings.Enabled = true
	c.eng.cfg.Embeddings.Model = "emb"
	c.commit(t, zebraRow())
	var id string
	if err := c.db.QueryRowForTest(t.Context(), "SELECT id FROM memories WHERE topic='zebra'").Scan(&id); err != nil {
		t.Fatal(err)
	}
	one := bytes.Repeat([]byte{0x00, 0x00, 0x80, 0x3f}, 8) // eight little-endian float32 ones
	// The model name must be the one the engine's vector-cache closure saw
	// at construction, not a re-mutation of eng.cfg, which the closure
	// captured by value.
	if _, err := c.db.ExecForTest(t.Context(),
		"INSERT INTO memory_embeddings(memory_id,model,dim,vector,updated_at) VALUES(?,?,8,?,'2026-12-01T12:00:00+00:00')",
		id, config.Defaults().Embeddings.Model, one); err != nil {
		t.Fatal(err)
	}
	inf := float32(math.Inf(1))
	res, err := c.eng.Search(Query{Query: "zebra migrations", Limit: 5, View: "current",
		Input: Input{Vector: []float32{inf, 1, 1, 1, 1, 1, 1, 1}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Hits) == 0 {
		t.Fatal("non-finite query component lost the lexical hits")
	}
	for _, hit := range res.Hits {
		if math.IsNaN(hit.Score) || math.IsInf(hit.Score, 0) || hit.Semantic != 0 {
			t.Fatalf("non-finite score reached a response: %+v", hit)
		}
	}
	if _, err := json.Marshal(res.Hits); err != nil {
		t.Fatalf("hits not JSON-encodable: %v", err)
	}
}

func TestDelayedReaderPreservesNewerPin(t *testing.T) {
	var cache sessionCache
	k := key{session: "delayed"}
	cache.put(3, k, Block{IDs: []string{"new"}})
	if _, ok := cache.take(2, k, 20); ok {
		t.Fatal("older reader used a newer pin")
	}
	if got, ok := cache.take(3, k, 20); !ok || len(got.IDs) != 1 || got.IDs[0] != "new" {
		t.Fatal("older reader evicted the current pin")
	}
}

package jobs

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/learn"
	"github.com/aspotton/infinitum/internal/store"
)

// createdSchema mirrors the reference tables so a real Learner and real
// Queue can prove what /status reports about committed creations.
const createdSchema = `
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

type createFixture struct {
	db      *store.Snapshot
	queue   *store.Queue
	learner *learn.Learner
	pool    *Pool
	now     time.Time
}

func newCreateFixture(t *testing.T, extraDDL string) *createFixture {
	t.Helper()
	path := t.TempDir() + "/create.db"
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(createdSchema + extraDDL); err != nil {
		t.Fatal(err)
	}
	db.Close()
	snapshot, err := store.OpenRecorder(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { snapshot.Close() })
	queue, _, _, err := snapshot.OpenQueueLearn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Defaults()
	cfg.Learning.SkipBusy = false
	learner, err := learn.New(snapshot, cfg, time.Time{}, nil, "fallback")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	pool := &Pool{queue: queue, cfg: cfg.Learning, learner: learner, workers: 1,
		now: func() time.Time { return now }, start: now, busy: func() bool { return false }}
	return &createFixture{db: snapshot, queue: queue, learner: learner, pool: pool, now: now}
}

// enroll stages, publishes and claims one eligible learn job carrying a
// payload over evidence this fixture records itself.
func (c *createFixture) enroll(t *testing.T, id, userText, assistantText string) *store.Claim {
	t.Helper()
	ctx := t.Context()
	stamp := store.ISOTime(c.now)
	if err := c.db.RecordRequest(ctx, store.Request{ID: "req-" + id, Session: "ses-" + id,
		Query: userText, Model: "chat-model", CreatedAt: stamp},
		store.NewEvent{ID: "r-" + id, Type: "request.received", Content: "[]",
			Metadata: []byte(`{}`), CreatedAt: stamp},
		store.NewEvent{ID: "u-" + id, Type: "message.user", Role: "user", Content: userText,
			Metadata: []byte("{}"), CreatedAt: stamp}, nil); err != nil {
		t.Fatal(err)
	}
	answer := store.NewEvent{ID: "a-" + id, Type: "message.assistant", Role: "assistant",
		Content: assistantText, Metadata: []byte("{}"), CreatedAt: stamp}
	job := store.InteractionJob{ID: id, Request: "req-" + id, Received: "r-" + id, User: "u-" + id, Assistant: answer.ID, Learn: true}
	if err := c.queue.AppendAnswer(ctx, "req-"+id, []store.NewEvent{answer}, job); err != nil {
		t.Fatal(err)
	}
	prepared, err := c.queue.Claim(ctx, c.now, time.Minute, func() bool { return true })
	if err != nil || prepared == nil {
		t.Fatal(prepared, err)
	}
	body, err := json.Marshal(map[string]any{
		"request_id": "req-" + id, "session_id": "ses-" + id, "model": "chat-model",
		"user_text": userText, "assistant_text": assistantText,
		"source_event_ids": []string{"u-" + id, "a-" + id},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = c.queue.Publish(ctx, prepared, body); err != nil {
		t.Fatal(err)
	}
	claim, err := c.queue.ClaimLearn(ctx, c.now, time.Minute, func() bool { return true })
	if err != nil || claim == nil {
		t.Fatal(claim, err)
	}
	return claim
}

func (c *createFixture) createdStatus(t *testing.T) uint64 {
	t.Helper()
	stats, err := c.pool.Status(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	learning, _ := json.Marshal(stats["learning"])
	var out struct{ Created uint64 }
	if err = json.Unmarshal(learning, &out); err != nil {
		t.Fatal(err)
	}
	return out.Created
}

func (c *createFixture) memoryRows(t *testing.T) int {
	t.Helper()
	var n int
	if err := c.db.QueryRowForTest(t.Context(), "SELECT count(*) FROM memories").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func writeRow(topic, content string, sources ...string) []store.MemoryRow {
	return []store.MemoryRow{{Type: "fact", Topic: topic, Content: content, Meta: "{}",
		Importance: .5, Confidence: .7, Sources: sources}}
}

// TestCreatedCountsCommittedRowsOnly is the PR #69 defect 8 unit proof. A
// forced rollback (a test-only constraint the commit trips), a stale-claim
// commit after takeover, and a retry-then-success sequence must all leave
// /status learning.created equal to the actual memories row count.
func TestCreatedCountsCommittedRowsOnly(t *testing.T) {
	rowFor := func(claim *store.Claim, sources ...string) func(context.Context, string) (learn.Result, error) {
		return func(context.Context, string) (learn.Result, error) {
			if sources == nil {
				sources = []string{"u-" + claim.ID, "a-" + claim.ID}
			}
			return learn.Result{Writes: writeRow("juniper-x", "The Juniper staging service deploys with Podman Quadlet.",
				sources...)}, nil
		}
	}
	t.Run("forced rollback counts nothing", func(t *testing.T) {
		// The write-set names an absent event: the dependent-row insert
		// aborts the whole fenced transaction (the store commit-boundary
		// path), so nothing commits and nothing may be counted.
		c := newCreateFixture(t, "")
		claim := c.enroll(t, "roll", "note the deploy", "noted")
		c.pool.learnFn = rowFor(claim, "u-roll", "a-roll", "evt-absent")
		c.pool.processLearn(t.Context(), claim)
		if got := c.createdStatus(t); got != 0 || c.memoryRows(t) != 0 {
			t.Fatalf("rolled-back write counted: created %d rows %d", got, c.memoryRows(t))
		}
	})
	t.Run("stale claim counts nothing", func(t *testing.T) {
		c := newCreateFixture(t, "")
		claim := c.enroll(t, "stale", "note the deploy", "noted")
		live, err := c.queue.ClaimLearn(t.Context(), c.now.Add(2*time.Hour), time.Minute, func() bool { return true })
		if err != nil || live == nil || live.ID != "stale" {
			t.Fatalf("takeover claim: %v %v", live, err)
		}
		c.pool.learnFn = rowFor(claim)
		c.pool.processLearn(t.Context(), claim)
		if got := c.createdStatus(t); got != 0 || c.memoryRows(t) != 0 {
			t.Fatalf("stale worker created counted: %d %d", got, c.memoryRows(t))
		}
		if counters := c.learner.Counters(); counters.LostClaims != 1 {
			t.Fatalf("lost claim not recorded: %+v", counters)
		}
	})
	t.Run("retry then success counts once", func(t *testing.T) {
		c := newCreateFixture(t, "")
		claim := c.enroll(t, "again", "note the deploy", "noted")
		calls := 0
		c.pool.learnFn = func(context.Context, string) (learn.Result, error) {
			calls++
			if calls == 1 {
				return learn.Result{}, errors.New("learning model transport failed")
			}
			return learn.Result{Writes: writeRow("juniper-x", "The Juniper staging service deploys with Podman Quadlet.",
				"u-again", "a-again")}, nil
		}
		c.pool.processLearn(t.Context(), claim)
		retry, err := c.queue.ClaimLearn(t.Context(), c.now.Add(time.Hour), time.Minute, func() bool { return true })
		if err != nil || retry == nil {
			t.Fatalf("retry not claimable: %v %v", retry, err)
		}
		c.pool.processLearn(t.Context(), retry)
		if got := c.createdStatus(t); got != uint64(c.memoryRows(t)) || got != 1 {
			t.Fatalf("created %d rows %d", got, c.memoryRows(t))
		}
	})
}

// TestCommitRevalidationCountsDuplicatesAndCreatesOnce extends the committed
// count with the defect 2 skip bucket: a commit whose row is skipped at the
// boundary moves duplicate, never created, and /status created still equals
// the memories row count.
func TestCommitRevalidationCountsDuplicatesAndCreatesOnce(t *testing.T) {
	c := newCreateFixture(t, "")
	claimA := c.enroll(t, "one", "note the deploy", "noted")
	claimB := c.enroll(t, "two", "another deploy note", "understood")
	content := "The Juniper staging service deploys with Podman Quadlet."
	pair := func(claim *store.Claim) func(context.Context, string) (learn.Result, error) {
		return func(context.Context, string) (learn.Result, error) {
			return learn.Result{Writes: writeRow("juniper-race", content,
				"u-"+claim.ID, "a-"+claim.ID)}, nil
		}
	}
	c.pool.learnFn = pair(claimA)
	c.pool.processLearn(t.Context(), claimA)
	c.pool.learnFn = pair(claimB)
	c.pool.processLearn(t.Context(), claimB)
	stats, err := c.pool.Status(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	learning, _ := json.Marshal(stats["learning"])
	var out struct{ Created, Duplicate, EpisodicSkips uint64 }
	if err = json.Unmarshal(learning, &out); err != nil {
		t.Fatal(err)
	}
	if out.Created != uint64(c.memoryRows(t)) || out.Created != 1 {
		t.Fatalf("created %d rows %d", out.Created, c.memoryRows(t))
	}
	if out.Duplicate != 1 {
		t.Fatalf("commit-time skip not bucketed as duplicate: %+v", out)
	}
	// The exposed duplicate field must not double-add episodic skips.
	if strings.Count(string(learning), `"episodic_skips":`) != 1 || out.EpisodicSkips != 0 {
		t.Fatalf("%+v", out)
	}
}

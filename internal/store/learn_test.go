package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"math"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const learnSchema = `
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

func learnStore(t *testing.T, fts bool) *Snapshot {
	t.Helper()
	path := filepath.Join(t.TempDir(), "learn.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(learnSchema); err != nil {
		t.Fatal(err)
	}
	if fts {
		if _, err = db.Exec(`CREATE VIRTUAL TABLE memories_fts USING fts5(memory_id UNINDEXED,content,topic)`); err != nil {
			t.Fatal(err)
		}
	}
	db.Close()
	s, err := OpenRecorder(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// seedRequest records one enrolled chat: request plus user and terminal
// answer events with a known one-hour spread for observed_at derivation.
func seedRequest(t *testing.T, s *Snapshot, request string) {
	t.Helper()
	ctx := t.Context()
	user, answer := testEvent("u-"+request), testEvent("a-"+request)
	user.Type, answer.Type = "message.user", "message.assistant"
	user.Content, answer.Content = "the fact", "understood"
	user.CreatedAt = "2026-12-01T10:00:00+00:00"
	if err := s.RecordRequest(ctx, Request{ID: request, Session: "ses-" + request, Query: "the fact", CreatedAt: user.CreatedAt},
		NewEvent{ID: "r-" + request, Type: "request.received", Content: "[]", Metadata: []byte("{}"), CreatedAt: user.CreatedAt}, user, nil); err != nil {
		t.Fatal(err)
	}
}

// learnJob binds a staged reference to the terminal answer event it will
// carry. Answer events reach SQLite only through AppendAnswer.
func learnJob(request, id string, answer NewEvent) InteractionJob {
	return InteractionJob{ID: id, Request: request, Received: "r-" + request, User: "u-" + request, Assistant: answer.ID}
}

func answerEvent(id string) NewEvent {
	e := testEvent(id)
	e.Type, e.Role, e.Content = "message.assistant", "assistant", "understood"
	e.CreatedAt = "2026-12-01T11:00:00+00:00"
	return e
}

func TestLearnEligibilityStagesAtomically(t *testing.T) {
	ctx := t.Context()
	s := learnStore(t, false)
	q, recovered, learnRecovered, err := s.OpenQueueLearn(ctx)
	if err != nil || recovered != 0 || learnRecovered != 0 {
		t.Fatal(recovered, learnRecovered, err)
	}
	seedRequest(t, s, "enrolled")
	answer := answerEvent("a-enrolled")
	job := learnJob("enrolled", "job-e", answer)
	job.Learn = true
	if err := q.AppendAnswer(ctx, "enrolled", []NewEvent{answer}, job); err != nil {
		t.Fatal(err)
	}
	var owned int
	if err := s.db.QueryRow(`SELECT count(*) FROM meta WHERE key='go_learn_eligible|job-e'`).Scan(&owned); err != nil || owned != 1 {
		t.Fatal(owned, err)
	}
	// A staging transaction that fails (colliding event id) leaves neither
	// the job row nor the eligibility record behind.
	collision := learnJob("enrolled", "job-c", answer)
	collision.Learn = true
	if err := q.AppendAnswer(ctx, "enrolled", []NewEvent{answer}, collision); err == nil {
		t.Fatal("collision accepted")
	}
	if err := s.db.QueryRow(`SELECT count(*) FROM meta WHERE key='go_learn_eligible|job-c'`).Scan(&owned); err != nil || owned != 0 {
		t.Fatal("eligibility survived rollback", owned, err)
	}
	// Recording mode without learning never writes ownership rows.
	// An assistant event appended without a staged reference never produces
	// an eligibility record: recording alone never enrolls learning.
	plainAnswer := answerEvent("a-plain")
	if err := s.AppendEvents(ctx, "enrolled", plainAnswer); err != nil {
		t.Fatal(err)
	}
	var staged int
	if err := s.db.QueryRow("SELECT count(*) FROM jobs WHERE id IN ('job-c','job-p')").Scan(&staged); err != nil || staged != 0 {
		t.Fatal("colliding or unbound records staged a job", staged, err)
	}
}

func TestLearnClaimOnlyConsumesEligible(t *testing.T) {
	ctx := t.Context()
	s := learnStore(t, false)
	q, _, _, err := s.OpenQueueLearn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	seedRequest(t, s, "mine")
	answer := answerEvent("a-mine")
	job := learnJob("mine", "own", answer)
	job.Learn = true
	if err := q.AppendAnswer(ctx, "mine", []NewEvent{answer}, job); err != nil {
		t.Fatal(err)
	}
	// Publish rewrites job_type in place; afterwards the row is
	// schema-identical to a Python legacy row except for the meta record.
	c, err := q.Claim(ctx, eventTime(answer), time.Minute, func() bool { return true })
	if err != nil || c == nil {
		t.Fatal(c, err)
	}
	if err = q.Publish(ctx, c, []byte(`{"request_id":"mine"}`)); err != nil {
		t.Fatal(err)
	}
	// Python-shaped backlog: pending and running rows with no ownership
	// record must never be claimed, drained or requeued.
	if _, err = s.db.Exec(`INSERT INTO jobs VALUES('legacy-pending','learn_interaction','pending','{}','2026-01-01T00:00:00+00:00','2026-01-01T00:00:00+00:00',0,NULL,NULL),
		('legacy-running','learn_interaction','running','{}','2026-01-01T00:00:00+00:00','2026-01-01T00:00:00+00:00',2,'preserve','2020-01-01T00:00:00+00:00'),
		('other-type','refresh_topic_summary','pending','{}','2026-01-01T00:00:00+00:00','2026-01-01T00:00:00+00:00',0,NULL,NULL)`); err != nil {
		t.Fatal(err)
	}
	now, err := time.Parse(time.RFC3339, answer.CreatedAt)
	if err != nil {
		t.Fatal(err)
	}
	claim := func(at time.Time) *Claim {
		lc, err := q.ClaimLearn(ctx, at, time.Minute, func() bool { return true })
		if err != nil {
			t.Fatal(err)
		}
		return lc
	}
	owned := claim(now.Add(time.Hour))
	if owned == nil || owned.ID != "own" || owned.Attempts != 1 {
		t.Fatal(owned)
	}
	// The unfinished own claim's lease has expired, so a takeover may
	// re-claim that row; every foreign row stays byte-identical either way.
	next := claim(now.Add(2 * time.Hour))
	if next == nil || next.ID != "own" || next.Attempts != 2 {
		t.Fatal("stale takeover did not find the same eligible row", next)
	}
	if err = q.LearnDone(ctx, next); err != nil {
		t.Fatal(err)
	}
	var preserved string
	var count int
	if err = s.db.QueryRow(`SELECT count(*) FROM jobs WHERE id='legacy-running' AND status='running' AND locked_at='2020-01-01T00:00:00+00:00' AND last_error='preserve'`).Scan(&count); err != nil || count != 1 {
		t.Fatal("legacy running row altered", count, err)
	}
	if err = s.db.QueryRow("SELECT status FROM jobs WHERE id='legacy-pending'").Scan(&preserved); err != nil || preserved != "pending" {
		t.Fatal("legacy pending row drained", preserved, err)
	}
}

// eventTime keeps the fixture times lexical, matching ISOTime output.
func eventTime(e NewEvent) time.Time {
	t, _ := time.Parse(time.RFC3339, e.CreatedAt)
	return t
}

func TestLearnTerminalTransitionsAndRequeue(t *testing.T) {
	ctx := t.Context()
	s := learnStore(t, false)
	q, _, _, err := s.OpenQueueLearn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	seedRequest(t, s, "chat")
	answer := answerEvent("a-chat")
	job := learnJob("chat", "own", answer)
	job.Learn = true
	if err := q.AppendAnswer(ctx, "chat", []NewEvent{answer}, job); err != nil {
		t.Fatal(err)
	}
	prepared, err := q.Claim(ctx, eventTime(answer), time.Minute, func() bool { return true })
	if err != nil || prepared == nil {
		t.Fatal(prepared, err)
	}
	if err = q.Publish(ctx, prepared, []byte(`{"request_id":"chat"}`)); err != nil {
		t.Fatal(err)
	}
	c := mustClaimLearn(t, q, ctx, eventTime(answer).Add(time.Hour))
	if err = q.LearnDone(ctx, c); err != nil {
		t.Fatal(err)
	}
	var status string
	if err = s.db.QueryRow("SELECT status FROM jobs WHERE id='own'").Scan(&status); err != nil || status != "done" {
		t.Fatal(status, err)
	}
	// A second claim attempt after done finds nothing.
	if got, err := q.ClaimLearn(ctx, eventTime(answer).Add(time.Hour), time.Minute, func() bool { return true }); err != nil || got != nil {
		t.Fatal("done row reclaimed", got, err)
	}

	// Retry transition returns the row to pending with backoff due time.
	second := learnJob("chat", "retry", answerEvent("a2-chat"))
	second.Learn = true
	if err = q.AppendAnswer(ctx, "chat", []NewEvent{answerEvent("a2-chat")}, second); err != nil {
		t.Fatal(err)
	}
	c2, err := q.Claim(ctx, eventTime(answer).Add(time.Minute), time.Minute, func() bool { return true })
	if err != nil || c2 == nil {
		t.Fatal(c2, err)
	}
	if err = q.Publish(ctx, c2, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	c2 = mustClaimLearn(t, q, ctx, eventTime(answer).Add(time.Hour))
	if err = q.LearnFail(ctx, c2, "learning failed", eventTime(answer).Add(2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err = s.db.QueryRow("SELECT status FROM jobs WHERE id='retry'").Scan(&status); err != nil || status != "pending" {
		t.Fatal(status, err)
	}
	// Before the retry is due nothing claims it; after, it is claimable
	// again and can end failed terminally with a fixed reason.
	if got, _ := q.ClaimLearn(ctx, eventTime(answer).Add(90*time.Minute), time.Minute, func() bool { return true }); got != nil {
		t.Fatal("undue retry claimed")
	}
	c2 = mustClaimLearn(t, q, ctx, eventTime(answer).Add(3*time.Hour))
	if err = q.LearnFail(ctx, c2, "max attempts exceeded", time.Time{}); err != nil {
		t.Fatal(err)
	}
	if err = s.db.QueryRow("SELECT status FROM jobs WHERE id='retry'").Scan(&status); err != nil || status != "failed" {
		t.Fatal(status, err)
	}

	// Interrupted own learn claims requeue at startup; foreign running rows
	// keep their state exactly.
	third := learnJob("chat", "interrupted", answerEvent("a3-chat"))
	third.Learn = true
	if err = q.AppendAnswer(ctx, "chat", []NewEvent{answerEvent("a3-chat")}, third); err != nil {
		t.Fatal(err)
	}
	c3, err := q.Claim(ctx, eventTime(answer).Add(4*time.Hour), time.Minute, func() bool { return true })
	if err != nil || c3 == nil {
		t.Fatal(c3, err)
	}
	if err = q.Publish(ctx, c3, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	c3 = mustClaimLearn(t, q, ctx, eventTime(answer).Add(5*time.Hour))
	if _, _, _, err = s.OpenQueueLearn(ctx); err != nil {
		t.Fatal(err)
	}
	if err = s.db.QueryRow(`SELECT status FROM jobs WHERE id='interrupted'`).Scan(&status); err != nil || status != "pending" {
		t.Fatal("own running claim not requeued", status, err)
	}
	eligible, err := q.CountEligible(ctx)
	if err != nil || eligible != 1 {
		t.Fatal("eligible queue split", eligible, err)
	}
}

func mustClaimLearn(t *testing.T, q *Queue, ctx context.Context, at time.Time) *Claim {
	t.Helper()
	c, err := q.ClaimLearn(ctx, at, time.Minute, func() bool { return true })
	if err != nil || c == nil {
		t.Fatal(c, err)
	}
	return c
}

func TestLearnWriterValidation(t *testing.T) {
	ctx := t.Context()
	s := learnStore(t, false)
	if _, _, _, err := s.OpenQueueLearn(ctx); err != nil {
		t.Fatal(err)
	}
	s.Close()

	// Missing meta table rejects learning while plain recording stays valid.
	path := filepath.Join(t.TempDir(), "no-meta.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(strings.ReplaceAll(learnSchema, "CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);", ""))
	db.Close()
	if err != nil {
		t.Fatal(err)
	}
	broken, err := OpenRecorder(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err = broken.OpenQueueLearn(ctx); err == nil || !strings.Contains(err.Error(), "learning schema") {
		t.Fatal("missing meta accepted", err)
	}
	// Plain recording stays fully valid on the same file: only the learning
	// phase requires the meta table.
	if _, _, err := broken.OpenQueue(ctx); err != nil {
		t.Fatal("learning validation leaked into plain recording", err)
	}
	broken.Close()

	// A trigger on the creation tables rejects learning (jobs triggers
	// already reject recording).
	triggered := learnStore(t, false)
	if _, err := triggered.db.Exec(`CREATE TRIGGER bad AFTER INSERT ON memories BEGIN DELETE FROM requests; END`); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := triggered.OpenQueueLearn(ctx); err == nil || !strings.Contains(err.Error(), "triggers") {
		t.Fatal("memory trigger accepted", err)
	}

	// A truncated memories table (older partial schema) is rejected before
	// any mutation instead of failing mid-transaction.
	partial := filepath.Join(t.TempDir(), "partial.db")
	db, err = sql.Open("sqlite", partial)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`CREATE TABLE memories(id TEXT PRIMARY KEY,valid_until TEXT);
		CREATE TABLE request_memories(request_id TEXT,memory_id TEXT,rank INTEGER,score REAL,tokens INTEGER,PRIMARY KEY(request_id,memory_id));
		CREATE TABLE events(id TEXT PRIMARY KEY,session_id TEXT,content TEXT,metadata_json TEXT,created_at TEXT,content_blob BLOB,request_id TEXT,event_type TEXT,role TEXT,user_id TEXT,project_id TEXT,cwd TEXT);
		CREATE TABLE memory_observations(session_id TEXT);
		CREATE TABLE requests(id TEXT PRIMARY KEY,session_id TEXT,user_id TEXT,project_id TEXT,cwd TEXT,query TEXT,model TEXT,created_at TEXT);
		CREATE TABLE jobs(id TEXT PRIMARY KEY,job_type TEXT,status TEXT,payload_json TEXT,created_at TEXT,run_after TEXT,attempts INTEGER,locked_at TEXT,last_error TEXT);
		CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);`)
	db.Close()
	if err != nil {
		t.Fatal(err)
	}
	narrow, err := OpenRecorder(partial)
	if err != nil {
		t.Fatal(err)
	}
	defer narrow.Close()
	if _, _, _, err := narrow.OpenQueueLearn(ctx); err == nil || !strings.Contains(err.Error(), "learning schema") {
		t.Fatal("truncated memories accepted", err)
	}
}

func TestCommitLearnWriteSetAndFence(t *testing.T) {
	ctx := t.Context()
	s := learnStore(t, true)
	q, _, _, err := s.OpenQueueLearn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	seedRequest(t, s, "chat")
	answer := answerEvent("a-chat")
	job := learnJob("chat", "own", answer)
	job.Learn = true
	if err := q.AppendAnswer(ctx, "chat", []NewEvent{answer}, job); err != nil {
		t.Fatal(err)
	}
	c, err := q.Claim(ctx, eventTime(answer), time.Minute, func() bool { return true })
	if err != nil || c == nil {
		t.Fatal(c, err)
	}
	if err = q.Publish(ctx, c, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	c = mustClaimLearn(t, q, ctx, eventTime(answer).Add(time.Hour))
	from, until := "2026-11-01", "2026-12-31"
	session := "ses-chat"
	row := MemoryRow{
		Type: "fact", Topic: "juniper-staging", Content: "Juniper staging deploys with Podman Quadlet.",
		Meta:       `{"extraction_reason":"explicit","origin_context":{"project_id":"p"}}`,
		Importance: .8, Confidence: .9,
		From: &from, Until: &until,
		Sources: []string{"u-chat", "a-chat", "absent"}, // absent event must not exist
		Session: &session,
	}
	// A bad dependent row aborts the entire write-set: the first candidate's
	// INSERTs and the fenced transition all roll back together (crash side
	// one of the commit boundary).
	if _, _, err = q.CommitLearn(ctx, c, []MemoryRow{row, row}, 0, nil, eventTime(answer)); err == nil {
		t.Fatal("foreign key violation committed")
	}
	var rows int
	if err = s.db.QueryRow("SELECT count(*) FROM memories").Scan(&rows); err != nil || rows != 0 {
		t.Fatal("partial write-set committed", rows, err)
	}
	row.Sources = []string{"u-chat", "a-chat"}
	now := eventTime(answer).Add(time.Hour)
	if _, _, err = q.CommitLearn(ctx, c, []MemoryRow{row}, 0, nil, now); err != nil {
		t.Fatal(err)
	}
	if s.Generation() == 0 {
		t.Fatal("successful commit did not bump the corpus generation")
	}
	var (
		memoryID, status, meta, observed string
		count                            int
		confidence                       float64
		validFrom, validUntil            *string
	)
	if err = s.db.QueryRow(`SELECT id,status,observation_count,confidence,metadata_json,observed_at,valid_from,valid_until
		FROM memories`).Scan(&memoryID, &status, &count, &confidence, &meta, &observed, &validFrom, &validUntil); err != nil {
		t.Fatal(err)
	}
	if status != "active" || count != 1 || confidence != .9 || !strings.HasPrefix(memoryID, "mem_") {
		t.Fatal(memoryID, status, count, confidence)
	}
	// observed_at derives from the earliest source event, not the commit.
	if observed != "2026-12-01T10:00:00+00:00" {
		t.Fatal("observed_at", observed)
	}
	if validFrom == nil || *validFrom != from || validUntil == nil || *validUntil != until {
		t.Fatal("temporal bounds", validFrom, validUntil)
	}
	if meta != `{"extraction_reason":"explicit","origin_context":{"project_id":"p"}}` {
		t.Fatal("metadata stored differently", meta)
	}
	if err = s.db.QueryRow("SELECT count(*) FROM memory_sources WHERE memory_id=?", memoryID).Scan(&count); err != nil || count != 2 {
		t.Fatal("source links", count, err)
	}
	var (
		obsID, evidenceType, obsSession, fingerprint, obsMeta string
		weight                                                float64
	)
	if err = s.db.QueryRow(`SELECT id,evidence_type,evidence_weight,session_id,fingerprint,metadata_json FROM memory_observations`).
		Scan(&obsID, &evidenceType, &weight, &obsSession, &fingerprint, &obsMeta); err != nil {
		t.Fatal(err)
	}
	if evidenceType != "user_assertion" || weight != 1.0 || obsSession != session || obsMeta != "{}" {
		t.Fatal(evidenceType, weight, obsSession, obsMeta)
	}
	if err = s.db.QueryRow("SELECT count(*) FROM memory_observation_sources WHERE observation_id=?", obsID).Scan(&count); err != nil || count != 2 {
		t.Fatal("observation sources", count, err)
	}
	sum := sha256.Sum256([]byte(memoryID + "|user_assertion|a-chat|u-chat"))
	if fingerprint != hex.EncodeToString(sum[:]) {
		t.Fatal("fingerprint mismatch")
	}
	var fts string
	if err = s.db.QueryRow("SELECT content FROM memories_fts WHERE memory_id=?", memoryID).Scan(&fts); err != nil || fts != row.Content {
		t.Fatal("FTS refresh", fts, err)
	}
	if err = s.db.QueryRow("SELECT status FROM jobs WHERE id='own'").Scan(&status); err != nil || status != "done" {
		t.Fatal("terminal transition", status, err)
	}

	// Stale worker side of the commit boundary: a taken-over claim cannot
	// commit memories nor move the job.
	seedRequest(t, s, "race")
	contestedAnswer := answerEvent("a-race")
	second := learnJob("race", "contested", contestedAnswer)
	second.Learn = true
	if err = q.AppendAnswer(ctx, "race", []NewEvent{contestedAnswer}, second); err != nil {
		t.Fatal(err)
	}
	pc, err := q.Claim(ctx, eventTime(contestedAnswer), time.Minute, func() bool { return true })
	if err != nil || pc == nil {
		t.Fatal(pc, err)
	}
	if err = q.Publish(ctx, pc, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	stale := mustClaimLearn(t, q, ctx, eventTime(contestedAnswer).Add(time.Hour))
	live := mustClaimLearn(t, q, ctx, eventTime(contestedAnswer).Add(10*time.Hour))
	if live.ID != "contested" {
		t.Fatal(live)
	}
	if _, _, err = q.CommitLearn(ctx, stale, []MemoryRow{row}, 0, nil, eventTime(contestedAnswer).Add(2*time.Hour)); !errors.Is(err, ErrLostClaim) {
		t.Fatal("stale worker committed", err)
	}
	if err = s.db.QueryRow("SELECT count(*) FROM memories WHERE topic='juniper-staging'").Scan(&rows); err != nil || rows != 1 {
		t.Fatal("stale worker wrote memories", rows, err)
	}
	if err = q.LearnDone(ctx, stale); !errors.Is(err, ErrLostClaim) {
		t.Fatal("stale done accepted", err)
	}
	if err = q.LearnFail(ctx, stale, "late", time.Time{}); !errors.Is(err, ErrLostClaim) {
		t.Fatal("stale fail accepted", err)
	}
	if _, _, err = q.CommitLearn(ctx, live, []MemoryRow{row}, 0, nil, eventTime(contestedAnswer).Add(11*time.Hour)); err != nil {
		t.Fatal(err)
	}
}

// A learn that writes nothing is not a corpus mutation: the frozen corpus
// surfaces and every warm session pin stay valid, exactly as a no-write turn
// leaves the reference runtime's state watermark unmoved.
func TestEmptyLearnKeepsTheCorpusGeneration(t *testing.T) {
	ctx := t.Context()
	s := learnStore(t, true)
	q, _, _, err := s.OpenQueueLearn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	seedRequest(t, s, "chat")
	answer := answerEvent("a-chat")
	job := learnJob("chat", "own", answer)
	job.Learn = true
	if err := q.AppendAnswer(ctx, "chat", []NewEvent{answer}, job); err != nil {
		t.Fatal(err)
	}
	c, err := q.Claim(ctx, eventTime(answer), time.Minute, func() bool { return true })
	if err != nil || c == nil {
		t.Fatal(c, err)
	}
	if err = q.Publish(ctx, c, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	c = mustClaimLearn(t, q, ctx, eventTime(answer).Add(time.Hour))
	before := s.Generation()
	if err = q.LearnDone(ctx, c); err != nil {
		t.Fatal(err)
	}
	if s.Generation() != before {
		t.Fatal("an empty learn moved the corpus generation")
	}
}

// TestLearnStartupRefusedBeforeRecovery is the PR #69 defect 7 regression:
// learn-new startup must complete every read-only validation before its
// first recovery mutation. An interrupted preparing row in a store that the
// learning mode refuses must come back byte-identical in every job column.
func TestLearnStartupRefusedBeforeRecovery(t *testing.T) {
	ctx := t.Context()
	s := learnStore(t, false)
	if _, err := s.db.Exec(`DROP TABLE memory_embeddings`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`INSERT INTO jobs VALUES('interrupted','go_prepare_interaction',
		'preparing','{}','2026-12-01T09:00:00+00:00','2026-12-01T09:30:00+00:00',3,
		'2026-12-01T09:30:00+00:00','earlier error')`); err != nil {
		t.Fatal(err)
	}
	fingerprint := func() string {
		var row string
		if err := s.db.QueryRow(`SELECT quote(status)||'|'||quote(locked_at)||'|'||quote(last_error)||
			'|'||quote(run_after)||'|'||quote(attempts) FROM jobs WHERE id='interrupted'`).Scan(&row); err != nil {
			t.Fatal(err)
		}
		return row
	}
	before := fingerprint()
	if _, _, _, err := s.OpenQueueLearn(ctx); err == nil || !strings.Contains(err.Error(), "learning schema") {
		t.Fatal("missing memory_embeddings accepted", err)
	}
	if got := fingerprint(); got != before {
		t.Fatalf("refused startup mutated the preparing row:\n before %s\n  after %s", before, got)
	}
	// Plain recording mode is unaffected by the reorder and keeps recovering
	// its own preparing rows.
	if _, n, err := s.OpenQueue(ctx); err != nil || n != 1 {
		t.Fatal(n, err)
	}
}

func TestEmbeddingStorageFormat(t *testing.T) {
	ctx := t.Context()
	s := learnStore(t, false)
	q, _, _, err := s.OpenQueueLearn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	seedRequest(t, s, "chat")
	answer := answerEvent("a-chat")
	job := learnJob("chat", "vec", answer)
	job.Learn = true
	if err := q.AppendAnswer(ctx, "chat", []NewEvent{answer}, job); err != nil {
		t.Fatal(err)
	}
	c, err := q.Claim(ctx, eventTime(answer), time.Minute, func() bool { return true })
	if err != nil || c == nil {
		t.Fatal(c, err)
	}
	if err = q.Publish(ctx, c, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	c = mustClaimLearn(t, q, ctx, eventTime(answer).Add(time.Hour))
	vector := make([]float32, 1024)
	for i := range vector {
		vector[i] = float32(i) / 1024
	}
	row := MemoryRow{Type: "fact", Topic: "t", Content: "c", Meta: "{}", Importance: .5,
		Confidence: .7, Sources: []string{"u-chat"}, Vector: vector, VectorModel: "embed-model"}
	if _, _, err = q.CommitLearn(ctx, c, []MemoryRow{row}, 0, nil, eventTime(answer)); err != nil {
		t.Fatal(err)
	}
	var (
		model    string
		dim      int
		raw      []byte
		memoryID string
	)
	if err = s.db.QueryRow("SELECT memory_id,model,dim,vector FROM memory_embeddings").Scan(&memoryID, &model, &dim, &raw); err != nil {
		t.Fatal(err)
	}
	if model != "embed-model" || dim != 1024 || len(raw) != 4096 {
		t.Fatal(model, dim, len(raw))
	}
	vectors, err := s.ActiveVectors("embed-model")
	if err != nil || len(vectors[memoryID]) != 1024 || vectors[memoryID][500] != 500.0/1024 {
		t.Fatal("round-trip", err)
	}
	// A non-finite vector aborts without leaving a memory row behind, so no
	// malformed vector is ever attached and no row is recreated to retry.
	secondAnswer := answerEvent("a-chat2")
	second := learnJob("chat", "badvec", secondAnswer)
	second.Learn = true
	if err = q.AppendAnswer(ctx, "chat", []NewEvent{secondAnswer}, second); err != nil {
		t.Fatal(err)
	}
	pc2, err := q.Claim(ctx, eventTime(secondAnswer), time.Minute, func() bool { return true })
	if err != nil || pc2 == nil {
		t.Fatal(pc2, err)
	}
	if err = q.Publish(ctx, pc2, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	c2 := mustClaimLearn(t, q, ctx, eventTime(answer).Add(2*time.Hour))
	bad := row
	bad.Vector = []float32{1, float32(math.Inf(1)), 3}
	badID := func() int {
		var n int
		s.db.QueryRow("SELECT count(*) FROM memories").Scan(&n)
		return n
	}
	before := badID()
	if _, _, err = q.CommitLearn(ctx, c2, []MemoryRow{bad}, 0, nil, eventTime(answer).Add(2*time.Hour)); err == nil {
		t.Fatal("non-finite vector committed")
	}
	if badID() != before {
		t.Fatal("memory row survived rejected embedding")
	}
}

// TestEmptyBlobDiscrimination covers the MC-BLOB-NIL audit: a dim-0 vector
// row, which the Python writer produces for an empty embedding, reads as an
// empty vector rather than poisoning the whole vector surface, while any
// byte/length disagreement and an empty event blob still fail loud, exactly
// as the Python reference does (np.frombuffer / _decode_event_content).
func TestEmptyBlobDiscrimination(t *testing.T) {
	s := learnStore(t, false)
	seed := func(query string) {
		t.Helper()
		if _, err := s.db.Exec(query); err != nil {
			t.Fatal(err)
		}
	}
	seed(`INSERT INTO memories(id,memory_type,topic,content,created_at,updated_at)
		VALUES('mem-zero','fact','zero','zero vector fact','2026-12-01T10:00:00+00:00','2026-12-01T10:00:00+00:00')`)
	seed(`INSERT INTO memories(id,memory_type,topic,content,created_at,updated_at)
		VALUES('mem-bad','fact','bad','bad vector fact','2026-12-01T10:00:00+00:00','2026-12-01T10:00:00+00:00')`)
	seed(`INSERT INTO memory_embeddings(memory_id,model,dim,vector,updated_at)
		VALUES('mem-zero','model',0,X'','2026-12-01T10:00:00+00:00')`)
	seed(`INSERT INTO events(id,session_id,event_type,content,created_at,content_blob)
		VALUES('e-null','ses','message.user','plain text','2026-12-01T10:00:00+00:00',NULL)`)
	seed(`INSERT INTO events(id,session_id,event_type,content,created_at,content_blob)
		VALUES('e-empty','ses','message.user','substitute','2026-12-01T10:00:00+00:00',X'')`)
	vecs, err := s.ActiveVectors("model")
	if err != nil {
		t.Fatal(err)
	}
	if v, ok := vecs["mem-zero"]; !ok || len(v) != 0 {
		t.Fatalf("dim-0 empty-BLOB vector: %v %v", vecs, ok)
	}
	seed(`INSERT INTO memory_embeddings(memory_id,model,dim,vector,updated_at)
		VALUES('mem-bad','model',2,X'','2026-12-01T10:00:00+00:00')`)
	if _, err = s.ActiveVectors("model"); err == nil {
		t.Fatal("length-disagreeing vector decoded without error")
	}
	if e, err := s.Event("e-null"); err != nil || e.Content != "plain text" {
		t.Fatalf("NULL-blob event read: %q %v", e.Content, err)
	}
	if _, err := s.Event("e-empty"); err == nil {
		t.Fatal("empty event blob substituted the text column")
	}
}

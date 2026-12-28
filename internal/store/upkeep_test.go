package store

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"
)

func TestPurgeDoneOwnershipAndRollback(t *testing.T) {
	q := lifecycleQueue(t, false)
	cutoff := evoClock.Add(-7 * 24 * time.Hour)
	old := ISOTime(cutoff.Add(-time.Microsecond))
	for _, id := range []string{"python", "old", "new", "summary", "exact", "pending", "running", "failed", "other"} {
		kind, status, stamp, marker := "learn_interaction", "done", old, evolveEligiblePrefix
		switch id {
		case "old":
			marker = learnEligiblePrefix
		case "summary":
			kind, marker = "refresh_topic_summary", summaryDone
		case "exact":
			stamp = ISOTime(cutoff)
		case "pending", "running", "failed":
			status = id
		case "other":
			kind = "unrelated"
		}
		lifecycleSQL(t, q, "INSERT INTO jobs(id,job_type,status,payload_json,created_at,run_after) VALUES(?,?,?,'{}',?,?)", id, kind, status, stamp, stamp)
		if id != "python" {
			lifecycleSQL(t, q, putMeta, marker+id, "1")
		}
	}
	lifecycleSQL(t, q, putMeta, "go_evolved_request|req", "1")
	lifecycleSQL(t, q, `CREATE TRIGGER deny BEFORE DELETE ON jobs WHEN OLD.id='summary' BEGIN SELECT RAISE(ABORT,'deny'); END`)
	if _, n, _, err := q.PurgeDone(t.Context(), cutoff, ""); err == nil || n != 0 {
		t.Fatal(n, err)
	}
	lifecycleCount(t, q, "jobs", 9)
	lifecycleCount(t, q, "meta", 9)
	lifecycleSQL(t, q, "DROP TRIGGER deny")
	if _, n, more, err := q.PurgeDone(t.Context(), cutoff, ""); err != nil || n != 3 || more {
		t.Fatal(n, more, err)
	}
	lifecycleCount(t, q, "jobs WHERE id IN ('python','exact','pending','running','failed','other')", 6)
	lifecycleCount(t, q, "meta", 6)
	lifecycleCount(t, q, "meta WHERE key='go_evolved_request|req'", 1)
}

func TestCompressBatchResumable(t *testing.T) {
	q := lifecycleQueue(t, false)
	raw := strings.Repeat("猫", 2049)
	for _, id := range []string{"a", "b", "c", "d"} {
		lifecycleSQL(t, q, "INSERT INTO events(id,session_id,event_type,content,created_at) VALUES(?,'s','message.user',?,'past')", id, raw)
	}
	lifecycleSQL(t, q, putMeta, compressionCursor, "a")
	lifecycleSQL(t, q, "UPDATE events SET content=? WHERE id='d'", strings.Repeat("猫", 2048))
	lifecycleSQL(t, q, `CREATE TRIGGER deny BEFORE UPDATE ON events WHEN OLD.id='c' BEGIN SELECT RAISE(ABORT,'deny'); END`)
	if n, err := q.CompressBatch(t.Context()); err == nil || n != 0 {
		t.Fatal(n, err)
	}
	lifecycleCount(t, q, "events WHERE content_blob IS NULL", 4)
	lifecycleCount(t, q, "meta WHERE value='a'", 1)
	lifecycleSQL(t, q, "DROP TRIGGER deny")
	for _, want := range []int{2, 0, 0} {
		if n, err := q.CompressBatch(t.Context()); err != nil || n != want {
			t.Fatal(n, err)
		}
	}
	lifecycleCount(t, q, "events WHERE content_blob IS NULL AND id IN ('a','d')", 2)
	lifecycleCount(t, q, "meta WHERE key='event_compression_done' AND value='1'", 1)
	lifecycleCount(t, q, "meta WHERE key='event_compression_cursor' AND value='c'", 1)
	var blob []byte
	if err := q.store.db.QueryRow("SELECT content_blob FROM events WHERE id='b' AND content=''").Scan(&blob); err != nil {
		t.Fatal(err)
	}
	if decoded, err := DecodeEvent("", blob); err != nil || decoded != raw {
		t.Fatal("content changed", err)
	}
}

func TestBackfillResumeAndRevalidate(t *testing.T) {
	q := lifecycleQueue(t, false)
	for _, id := range []string{"a", "b", "c", "d", "e", "f", "g"} {
		seedEpisode(t, q, id, evoClock)
	}
	lifecycleSQL(t, q, putMeta, backfillCursor+"model", "b")
	lifecycleSQL(t, q, insertEmbedding, "a", "old", 1, make([]byte, 4), "past")
	lifecycleSQL(t, q, insertEmbedding, "b", "model", 2, make([]byte, 8), "past")
	lifecycleSQL(t, q, "UPDATE memories SET status='archived' WHERE id='g'")
	ctx := t.Context()
	begin := func() *BackfillPass {
		pass, err := q.BeginBackfill(ctx, "model")
		if err != nil {
			t.Fatal(err)
		}
		return pass
	}
	p := begin()
	for _, bad := range [][]float32{nil, {1}, {0, float32(math.NaN())}} {
		if _, _, err := q.BackfillOne(ctx, p, evoClock, func(context.Context, string) []float32 { return bad }); !errors.Is(err, ErrInvalidEmbedding) {
			t.Fatal(err)
		}
	}
	lifecycleCount(t, q, "meta WHERE value='b'", 1)
	lifecycleSQL(t, q, `CREATE TRIGGER deny BEFORE UPDATE ON meta BEGIN SELECT RAISE(ABORT,'deny'); END`)
	if _, _, err := q.BackfillOne(ctx, p, evoClock, func(context.Context, string) []float32 { return []float32{1, 0} }); err == nil {
		t.Fatal("should roll back")
	}
	lifecycleCount(t, q, "memory_embeddings", 2)
	lifecycleSQL(t, q, "DROP TRIGGER deny")
	p = begin()
	var calls string
	embed := func(_ context.Context, text string) []float32 {
		calls += text
		switch text {
		case "d":
			lifecycleSQL(t, q, "UPDATE memories SET content='updated' WHERE id='d'")
		case "e":
			lifecycleSQL(t, q, "UPDATE memories SET status='archived' WHERE id='e'")
		case "f":
			lifecycleSQL(t, q, insertEmbedding, "f", "model", 2, make([]byte, 8), "other")
		}
		return []float32{1, 0}
	}
	for i, want := range []bool{true, false, false, false, true, false} {
		wrote, done, err := q.BackfillOne(ctx, p, evoClock, embed)
		if err != nil || wrote != want || done != (i == 5) {
			t.Fatal(i, wrote, done, err)
		}
	}
	if calls != "cdefa" || q.store.Generation() != 2 {
		t.Fatal(calls, q.store.Generation())
	}
	lifecycleCount(t, q, "memory_embeddings WHERE model='model' AND dim=2", 4)
	lifecycleCount(t, q, "memory_embeddings WHERE memory_id='f' AND updated_at='other'", 1)
	lifecycleCount(t, q, "meta WHERE value='a'", 1)
	if wrote, _, err := q.BackfillOne(ctx, begin(), evoClock, embed); err != nil || !wrote || calls != "cdefaupdated" {
		t.Fatal(calls, err)
	}
}

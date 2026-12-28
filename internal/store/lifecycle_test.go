package store

import (
	"errors"
	"testing"
	"time"

	"github.com/aspotton/infinitum/internal/config"
)

func lifecycleQueue(t *testing.T, summaries bool) *Queue {
	t.Helper()
	s := learnStore(t, true)
	cfg := config.Defaults().Learning.Summary
	cfg.Run = summaries
	cfg.Debounce = 0
	q, _, _, err := s.OpenQueueMaintenance(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	return q
}

func lifecycleSQL(t *testing.T, q *Queue, stmt string, args ...any) {
	t.Helper()
	if _, err := q.store.db.Exec(stmt, args...); err != nil {
		t.Fatal(err)
	}
}

func lifecycleCount(t *testing.T, q *Queue, from string, want int) {
	t.Helper()
	var n int
	if err := q.store.db.QueryRow("SELECT count(*) FROM " + from).Scan(&n); err != nil || n != want {
		t.Fatalf("%s count=%d want=%d err=%v", from, n, want, err)
	}
}

func seedEpisode(t *testing.T, q *Queue, id string, stamp time.Time) {
	t.Helper()
	lifecycleSQL(t, q, `INSERT INTO memories(id,memory_type,topic,content,created_at,updated_at)
		VALUES(?,'episodic','deploy',?,?,?)`, id, id, ISOTime(stamp), ISOTime(stamp))
	lifecycleSQL(t, q, `INSERT INTO memories_fts(memory_id,content,topic) VALUES(?,?,'deploy')`, id, id)
}

func TestLifecycleTouchAndArchive(t *testing.T) {
	q := lifecycleQueue(t, true)
	ctx := t.Context()
	cutoff := evoClock.Add(-30 * 24 * time.Hour)
	for _, id := range []string{"fresh", "untouched", "recent", "updated", "reinforced", "fact", "never", "late"} {
		seedEpisode(t, q, id, cutoff)
	}
	after := ISOTime(cutoff.Add(time.Microsecond))
	lifecycleSQL(t, q, "UPDATE memories SET last_accessed_at=? WHERE id='recent'", after)
	lifecycleSQL(t, q, "UPDATE memories SET updated_at=? WHERE id='updated'", after)
	lifecycleSQL(t, q, "UPDATE memories SET created_at=? WHERE id='never'", after)
	lifecycleSQL(t, q, "UPDATE memories SET observation_count=2 WHERE id='reinforced'")
	lifecycleSQL(t, q, "UPDATE memories SET memory_type='fact' WHERE id='fact'")
	lifecycleSQL(t, q, "UPDATE memories SET last_accessed_at=? WHERE id='late'", ISOTime(cutoff))
	lifecycleSQL(t, q, "INSERT INTO topics VALUES('deploy','obsolete',8,'past')")
	req := Request{ID: "touch", Session: "a", CreatedAt: ISOTime(evoClock), Touch: true}
	a, b := testEvent("start"), testEvent("user")
	links := []Injection{{ID: "fresh"}, {ID: "fresh"}}
	if err := q.store.RecordRequest(ctx, req, a, b, links); err == nil {
		t.Fatal("expected link collision")
	}
	lifecycleCount(t, q, "memories WHERE id='fresh' AND last_accessed_at IS NULL", 1)
	if q.Accesses() != 0 {
		t.Fatal("rolled back touch counted")
	}
	if err := q.store.RecordRequest(ctx, req, a, b, links[:1]); err != nil {
		t.Fatal(err)
	}
	if q.Accesses() != 1 || q.store.Generation() != 0 {
		t.Fatal("access must not invalidate caches")
	}
	if n, err := q.RetireEpisodes(ctx, cutoff, evoClock, evoClock, ""); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	lifecycleCount(t, q, "memories WHERE status='archived' AND id IN ('untouched','late')", 2)
	lifecycleCount(t, q, "memories_fts", 6)
	lifecycleCount(t, q, "request_memories", 1)
	lifecycleCount(t, q, "events", 2)
	lifecycleCount(t, q, "topics WHERE summary='' AND memory_count=6", 1)
	if q.store.Generation() != 1 {
		t.Fatal("archive didn't invalidate caches")
	}
	batch := summaryTake(t, q, evoClock, 2)
	if !batch.local || batch.Count != 6 {
		t.Fatal(batch)
	}
	if n, err := q.RetireEpisodes(ctx, cutoff, evoClock, evoClock, ""); err != nil || n != 0 || q.store.Generation() != 1 {
		t.Fatal(n, err)
	}
}

func TestLifecycleRetirementFencesAndRollback(t *testing.T) {
	q := lifecycleQueue(t, true)
	ctx := t.Context()
	now := evoClock.Add(time.Hour)
	old := summaryEdit(t, q, "before", evoClock, nil)
	lifecycleSQL(t, q, "UPDATE memories SET memory_type='episodic' WHERE id=?", old.ID)
	prior := summaryTake(t, q, evoClock, 1)
	lifecycleSQL(t, q, "CREATE TRIGGER reject_update BEFORE UPDATE ON topic_updates BEGIN SELECT RAISE(ABORT,'test'); END")
	if n, err := q.RetireEpisodes(ctx, evoClock, now, now, "local"); err == nil || n != 0 {
		t.Fatal(n, err)
	}
	lifecycleCount(t, q, "memories WHERE status='active'", 1)
	lifecycleCount(t, q, "memories_fts", 1)
	lifecycleSQL(t, q, "DROP TRIGGER reject_update")
	if n, err := q.RetireEpisodes(ctx, evoClock, now, now, "local"); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	summaryEnd(t, q, prior, "stale", now, true)
	if next := summaryTake(t, q, now, 1); next.Count != 0 || next.Model != "local" {
		t.Fatal(next)
	}
}

func TestLifecycleRetirementLimit(t *testing.T) {
	q := lifecycleQueue(t, false)
	lifecycleSQL(t, q, `WITH RECURSIVE ids(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM ids WHERE i<201)
		INSERT INTO memories(id,memory_type,topic,content,created_at,updated_at)
		SELECT 'ep-'||i,'episodic','topic','event','2020-01-01','2020-01-01' FROM ids`)
	for _, want := range []int{200, 1, 0} {
		if n, err := q.RetireEpisodes(t.Context(), evoClock, evoClock, evoClock, ""); err != nil || n != want {
			t.Fatal(n, err)
		}
	}
	lifecycleCount(t, q, "jobs", 0)
	lifecycleCount(t, q, "topic_updates", 201)
}

func TestLifecycleAccessFencesEpisodeCreation(t *testing.T) {
	q := lifecycleQueue(t, false)
	ctx := t.Context()
	seedEpisode(t, q, "old", evoClock)
	claim, row := evoClaim(t, q, "create")
	row.Type = "episodic"
	plan := EvolutionPlan{Request: "create", Changes: []Change{{Row: row}}}
	req := Request{ID: "foreground", Session: "chat", CreatedAt: ISOTime(evoClock), Touch: true}
	if err := q.store.RecordRequest(ctx, req, testEvent("start"), testEvent("user"), []Injection{{ID: "old"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := q.CommitEvolution(ctx, claim, plan, evoClock); !errors.Is(err, ErrCorpusChanged) {
		t.Fatal(err)
	}
	lifecycleCount(t, q, "jobs WHERE status='running'", 1)
	lifecycleCount(t, q, "meta WHERE key='go_evolved_request|create'", 0)
	plan.AccessVersion = q.store.AccessVersion()
	if stats, err := q.CommitEvolution(ctx, claim, plan, evoClock); err != nil || stats.Created != 1 {
		t.Fatal(stats, err)
	}
}

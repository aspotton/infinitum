package store

import (
	"testing"
	"time"

	"github.com/aspotton/infinitum/internal/config"
)

func consolidationConfig() config.Config {
	c := config.Defaults()
	c.Learning.Evolve = true
	c.Learning.Consolidation.Run = true
	c.Learning.Consolidation.Enabled = true
	c.Learning.Consolidation.MinChanged = 2
	c.Learning.Model = "worker"
	return c
}
func consolidationStore(t *testing.T, c config.Config) *Queue {
	t.Helper()
	q, _, _, err := learnStore(t, true).OpenEvolution(t.Context(), c)
	if err != nil {
		t.Fatal(err)
	}
	return q
}
func pageSeed(t *testing.T, q *Queue, topic string, ids ...string) {
	t.Helper()
	for i, id := range ids {
		stamp := ISOTime(evoClock.Add(time.Duration(i-100) * time.Hour))
		lifecycleSQL(t, q, `INSERT INTO memories(id,memory_type,topic,content,created_at,updated_at)
            VALUES(?,'fact',?,?,?,?)`, id, topic, "The service deploys with Podman.", stamp, stamp)
		lifecycleSQL(t, q, `INSERT INTO memories_fts(memory_id,content,topic) SELECT id,content,topic FROM memories WHERE id=?`, id)
	}
}
func takePage(t *testing.T, q *Queue, at time.Time) *ConsolidationBatch {
	t.Helper()
	b, err := q.ClaimConsolidation(t.Context(), at, time.Minute, func() bool { return true })
	if err != nil || b == nil || !b.Valid() {
		t.Fatal(b, err)
	}
	if err = q.LoadConsolidation(t.Context(), b); err != nil {
		t.Fatal(err)
	}
	return b
}
func schedulePage(t *testing.T, q *Queue, want bool) {
	t.Helper()
	if report, err := q.ScheduleConsolidation(t.Context(), evoClock); err != nil || (report.Eligible > 0) != want {
		t.Fatal(report, err)
	}
}

func TestConsolidationQueueChurnOrderAndRecovery(t *testing.T) {
	ctx := t.Context()
	c := consolidationConfig()
	c.Learning.Consolidation.Limit = 2
	q := consolidationStore(t, c)
	pageSeed(t, q, "blocked", "p1", "p2", "p3", "p4")
	pageSeed(t, q, "fresh", "x", "y")
	pageSeed(t, q, "alpha", "a", "b")
	pageSeed(t, q, "bravo", "g", "e", "f")
	pageSeed(t, q, "solo", "m")
	lifecycleSQL(t, q, putMeta, consolidationLast+"fresh", ISOTime(evoClock.Add(-time.Hour*120)))
	lifecycleSQL(t, q, insertConsolidation, "foreign", `{"topic":"blocked","model":"python"}`, "past", "past")
	lifecycleSQL(t, q, "UPDATE jobs SET status='running',locked_at='locked' WHERE id='foreign'")
	schedulePage(t, q, true)
	lifecycleCount(t, q, "jobs WHERE status='pending'", 1)
	if b, err := q.ClaimConsolidation(ctx, evoClock, time.Hour, func() bool { return false }); err != nil || b != nil {
		t.Fatal(b, err)
	}
	b := takePage(t, q, evoClock)
	if b.Topic != "bravo" || b.Changed != 3 || len(b.Page) != 2 || b.Page[0].ID != "g" || b.Page[1].ID != "e" {
		t.Fatal(b)
	}
	schedulePage(t, q, true)
	schedulePage(t, q, false)
	if _, _, _, err := q.store.OpenQueueEvolution(ctx); err != nil {
		t.Fatal(err)
	}
	lifecycleCount(t, q, "jobs WHERE status='running'", 2)
	q, _, _, err := q.store.OpenEvolution(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	counts, err := q.ConsolidationCounts(ctx)
	if err != nil || counts.Pending != 2 || counts.Recovered != 1 || counts.Running != 0 {
		t.Fatal(counts, err)
	}
	b = takePage(t, q, evoClock)
	if b.Attempts() != 2 || b.Topic != "bravo" {
		t.Fatal(b)
	}
	lifecycleCount(t, q, "jobs WHERE id='foreign' AND status='running' AND locked_at='locked'", 1)
	lifecycleSQL(t, q, "UPDATE jobs SET payload_json='{}' WHERE status='pending'")
	if b, err := q.ClaimConsolidation(ctx, evoClock, time.Hour, func() bool { return true }); err != nil || b == nil || b.Valid() {
		t.Fatal(b, err)
	}
}

func TestConsolidationCheckpointAndFloor(t *testing.T) {
	c := consolidationConfig()
	q := consolidationStore(t, c)
	pageSeed(t, q, "alpha", "a", "b")
	cutoff := ISOTime(evoClock.Add(-7 * 24 * time.Hour))
	lifecycleSQL(t, q, putMeta, consolidationLast+"alpha", cutoff)
	lifecycleSQL(t, q, "UPDATE memories SET updated_at=?,created_at=? WHERE id='a'", cutoff, cutoff)
	schedulePage(t, q, false)
	lifecycleSQL(t, q, "UPDATE memories SET created_at=? WHERE id='a'", ISOTime(evoClock))
	schedulePage(t, q, true)
	lifecycleSQL(t, q, "UPDATE memories SET status='archived' WHERE id='b'")
	b := takePage(t, q, evoClock)
	if b.Changed != 1 || !b.NoOp {
		t.Fatal(b)
	}
}

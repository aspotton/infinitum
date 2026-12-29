package store

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func simplePlan(ids ...string) ConsolidationPlan {
	return ConsolidationPlan{Clusters: 1, Decisions: []ConsolidationDecision{{Members: ids, Survivor: ids[0], Content: "Canonical deployment statement."}}}
}

func TestConsolidationAtomicEvidenceAndContinuation(t *testing.T) {
	ctx := t.Context()
	cfg := consolidationConfig()
	cfg.Learning.Consolidation.Limit = 2
	cfg.Learning.Maintenance = true
	cfg.Learning.Summary.Run = true
	cfg.Learning.Summary.Debounce = 0
	q := consolidationStore(t, cfg)
	pageSeed(t, q, "web", "a", "b", "c", "d")
	lifecycleSQL(t, q, "INSERT INTO topics VALUES('web','old summary',4,'past')")
	lifecycleSQL(t, q, "UPDATE memories SET valid_until='2024-03-03' WHERE id='b'")
	for _, id := range []string{"a", "b"} {
		lifecycleSQL(t, q, "INSERT INTO events(id,session_id,event_type,content,created_at) VALUES(?,'s','message.user','evidence','past')", id)
		lifecycleSQL(t, q, insertMemorySource, id, id)
		lifecycleSQL(t, q, insertEmbedding, id, "model", 1, make([]byte, 4), "past")
	}
	schedulePage(t, q, true)
	b := takePage(t, q, evoClock)
	plan := simplePlan("a", "b")
	lifecycleSQL(t, q, `CREATE TRIGGER deny BEFORE INSERT ON events BEGIN SELECT RAISE(ABORT,'audit failure'); END`)
	if _, err := q.CommitConsolidation(ctx, b, plan, evoClock, evoClock); err == nil {
		t.Fatal("expected audit failure")
	}
	lifecycleCount(t, q, "memories WHERE status='active' AND observation_count=1", 4)
	lifecycleCount(t, q, "memory_observations", 0)
	lifecycleCount(t, q, "jobs", 1)
	lifecycleCount(t, q, "memory_sources", 2)
	lifecycleCount(t, q, "topic_updates", 0)
	lifecycleCount(t, q, "meta WHERE key LIKE 'consolidation:last:%'", 0)
	if q.store.Generation() != 0 {
		t.Fatal("failed write evicted caches")
	}
	lifecycleSQL(t, q, "DROP TRIGGER deny")
	lifecycleSQL(t, q, "UPDATE memories SET last_accessed_at='later' WHERE id='a'")
	stats, err := q.CommitConsolidation(ctx, b, plan, evoClock, evoClock)
	if err != nil || !stats.Continued || stats.Merged != 1 || stats.Changed != 4 {
		t.Fatal(stats, err)
	}
	if _, err := q.CommitConsolidation(ctx, b, plan, evoClock, evoClock); !errors.Is(err, ErrLostClaim) {
		t.Fatal(err)
	}
	lifecycleCount(t, q, "memories WHERE id='b' AND valid_until='2024-03-03' AND status='superseded' AND superseded_by='a'", 1)
	lifecycleCount(t, q, "memories WHERE id='a' AND observation_count=2 AND last_accessed_at='later' AND json_extract(metadata_json,'$.last_reinforcement.method')='consolidation'", 1)
	lifecycleCount(t, q, "memories_fts WHERE memory_id IN ('a','b') AND content LIKE 'Canonical%'", 1)
	lifecycleCount(t, q, "memories_fts WHERE memory_id='b'", 0)
	lifecycleCount(t, q, "memory_embeddings WHERE memory_id='a'", 0)
	lifecycleCount(t, q, "memory_embeddings WHERE memory_id='b'", 1)
	lifecycleCount(t, q, "memory_sources", 3)
	lifecycleCount(t, q, "memory_observation_sources", 2)
	lifecycleCount(t, q, "memory_observations WHERE evidence_type='agent_observation' AND session_id IS NULL AND evidence_weight=0.5", 1)
	lifecycleCount(t, q, "topics WHERE summary='' AND memory_count=3", 1)
	lifecycleCount(t, q, "jobs WHERE job_type='refresh_topic_summary'", 1)
	lifecycleCount(t, q, "events WHERE event_type='consolidation.pass'", 1)
	if q.store.Generation() != 1 {
		t.Fatal("missing invalidation")
	}
	next := takePage(t, q, evoClock)
	if !next.Continuation || next.NoOp || next.Changed != 0 || next.Page[0].ID != "c" || next.Page[1].ID != "d" {
		t.Fatal(next)
	}
	if _, err := q.CommitConsolidation(ctx, next, ConsolidationPlan{}, evoClock, evoClock); err != nil {
		t.Fatal(err)
	}
	schedulePage(t, q, false)
	if _, n, _, err := q.PurgeDone(ctx, evoClock.Add(time.Hour), ""); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	lifecycleCount(t, q, "meta WHERE key='consolidation:last:web'", 1)
	lifecycleCount(t, q, "events", 4)
}

func TestConsolidationStaleAndLostLease(t *testing.T) {
	ctx := t.Context()
	q := consolidationStore(t, consolidationConfig())
	pageSeed(t, q, "web", "a", "b")
	schedulePage(t, q, true)
	first := takePage(t, q, evoClock)
	now := evoClock.Add(2 * time.Minute)
	next := takePage(t, q, now)
	plan := simplePlan("a", "b")
	if _, err := q.CommitConsolidation(ctx, first, plan, now, now); !errors.Is(err, ErrLostClaim) {
		t.Fatal(err)
	}
	if err := q.FailConsolidation(ctx, first, "lost", time.Time{}); !errors.Is(err, ErrLostClaim) {
		t.Fatal(err)
	}
	lifecycleSQL(t, q, "UPDATE memories SET content='newer' WHERE id='b'")
	if _, err := q.CommitConsolidation(ctx, next, plan, now, now); !errors.Is(err, ErrCorpusChanged) {
		t.Fatal(err)
	}
	lifecycleCount(t, q, "memories WHERE status='active'", 2)
	lifecycleCount(t, q, "events", 0)
	lifecycleCount(t, q, "meta WHERE key LIKE 'consolidation:last:%'", 0)
	if err := q.FailConsolidation(ctx, next, "stale", now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if b, err := q.ClaimConsolidation(ctx, now, time.Minute, func() bool { return true }); err != nil || b != nil {
		t.Fatal(b, err)
	}
	retry := takePage(t, q, now.Add(time.Minute))
	if retry.Attempts() != 3 || retry.Page[1].Content != "newer" {
		t.Fatal(retry)
	}
}

func TestConsolidationNoOpConflictAndZeroCluster(t *testing.T) {
	ctx := t.Context()
	q := consolidationStore(t, consolidationConfig())
	pageSeed(t, q, "web", "a", "b")
	schedulePage(t, q, true)
	lifecycleSQL(t, q, "UPDATE memories SET status='archived' WHERE id='b'")
	b := takePage(t, q, evoClock)
	if st, err := q.CommitConsolidation(ctx, b, ConsolidationPlan{}, evoClock, evoClock); err != nil || !st.NoOp {
		t.Fatal(st, err)
	}
	lifecycleCount(t, q, "meta WHERE key LIKE 'consolidation:last:%'", 0)
	lifecycleSQL(t, q, "UPDATE memories SET status='active',content=? WHERE id='b'", strings.Repeat("cat", 1000))
	schedulePage(t, q, true)
	b = takePage(t, q, evoClock)
	p := simplePlan("a", "b")
	p.Decisions[0].Conflict = true
	if st, err := q.CommitConsolidation(ctx, b, p, evoClock, evoClock); err != nil || st.Conflicts != 1 || st.Merged != 0 {
		t.Fatal(st, err)
	}
	lifecycleCount(t, q, "events WHERE event_type='consolidation.conflict' AND content_blob IS NOT NULL", 1)
	lifecycleCount(t, q, "memories WHERE status='active' AND observation_count=1", 2)
	lifecycleCount(t, q, "meta WHERE key='consolidation:last:web'", 1)
	pageSeed(t, q, "second", "c", "d")
	schedulePage(t, q, true)
	b = takePage(t, q, evoClock)
	if _, err := q.CommitConsolidation(ctx, b, ConsolidationPlan{}, evoClock, evoClock); err != nil {
		t.Fatal(err)
	}
	lifecycleCount(t, q, "meta WHERE key LIKE 'consolidation:last:%'", 2)
	lifecycleCount(t, q, "events WHERE event_type='consolidation.pass'", 3)
	if q.store.Generation() != 0 {
		t.Fatal("no-write pass evicted caches")
	}
}

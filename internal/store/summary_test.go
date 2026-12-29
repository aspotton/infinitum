package store

import (
	"errors"
	"testing"
	"time"

	"github.com/aspotton/infinitum/internal/config"
)

func summaryStore(t *testing.T, cfg config.Summaries) *Queue {
	t.Helper()
	cfg.Run = true
	q, _, _, err := learnStore(t, false).OpenQueueSummaries(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	return q
}

func summaryEdit(t *testing.T, q *Queue, req string, now time.Time, old *Memory) Memory {
	t.Helper()
	c, row := evoClaim(t, q, req)
	row.Content = req
	change := Change{Row: row}
	if old != nil {
		change.Kind = Refine
		change.Targets = []Memory{*old}
	}
	plan := EvolutionPlan{Generation: q.store.Generation(), Request: req, Changes: []Change{change}, SummaryModel: "local", ScheduleTime: now}
	stats, err := q.CommitEvolution(t.Context(), c, plan, evoClock)
	if err != nil || stats.Created+stats.Refined != 1 {
		t.Fatal(stats, err)
	}
	m, err := scanMemory(q.store.db.QueryRow(memorySelect+"WHERE content=?", req))
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func summaryTake(t *testing.T, q *Queue, now time.Time, want int) *SummaryBatch {
	t.Helper()
	b, err := q.ClaimSummary(t.Context(), now, time.Minute, func() bool { return true })
	if err != nil || (want < 0 && b != nil) || (want >= 0 && (b == nil || !b.Valid() || len(b.Changed) != want)) {
		t.Fatalf("claim wanted %d, got %+v, %v", want, b, err)
	}
	return b
}

func summaryEnd(t *testing.T, q *Queue, b *SummaryBatch, text string, now time.Time, stale bool) {
	t.Helper()
	got, err := q.FinishSummary(t.Context(), b, SummaryResult{Text: text, Write: true}, "", time.Time{}, now, evoClock)
	if err != nil || got != stale {
		t.Fatal(got, err)
	}
}

func TestSummaryDebounceAndBatches(t *testing.T) {
	cfg := config.Defaults().Learning.Summary
	cfg.Changed = 2
	q := summaryStore(t, cfg)
	ctx := t.Context()
	summaryEdit(t, q, "one", evoClock, nil)
	summaryEdit(t, q, "two", evoClock.Add(40*time.Second), nil)
	now := evoClock.Add(61 * time.Second)
	summaryTake(t, q, now, -1)
	summaryEdit(t, q, "three", now, nil)
	if c, err := q.SummaryCounts(ctx); err != nil || c.Pending != 1 || c.Dirty != 3 {
		t.Fatal(c, err)
	}
	if b, err := q.ClaimSummary(ctx, now, time.Minute, func() bool { return false }); b != nil || err != nil {
		t.Fatal(b, err)
	}
	first := summaryTake(t, q, now, 2)
	if first.Count != 3 || first.Current != "" || first.Model != "local" {
		t.Fatal(first)
	}
	summaryTake(t, q, now, -1)
	summaryEnd(t, q, first, "first", now, false)
	summaryTake(t, q, now, -1)
	second := summaryTake(t, q, now.Add(time.Minute), 1)
	if second.Current != "first" || second.Attempts() != 1 {
		t.Fatal(second)
	}
	summaryEnd(t, q, second, "second", now, false)
	if c, err := q.SummaryCounts(ctx); err != nil || c != (SummaryCounts{}) {
		t.Fatal(c, err)
	}
	if q.store.Generation() != 3 || q.store.ContextGeneration() != 5 {
		t.Fatal("cache generation drift")
	}
}

func TestSummaryLateResultAndLostLease(t *testing.T) {
	cfg := config.Defaults().Learning.Summary
	cfg.Min = 1
	cfg.Debounce = 0
	q := summaryStore(t, cfg)
	ctx := t.Context()
	old := summaryEdit(t, q, "before", evoClock, nil)
	b := summaryTake(t, q, evoClock, 1)
	summaryEdit(t, q, "after", evoClock, &old)
	summaryTake(t, q, evoClock, -1)
	summaryEnd(t, q, b, "obsolete", evoClock, true)
	if q.store.ContextGeneration() != 2 {
		t.Fatal("stale result published")
	}
	retry := summaryTake(t, q, evoClock, 1)
	if retry.Current != "" || retry.Changed[0].Content != "after" || retry.Attempts() != 1 {
		t.Fatal(retry)
	}
	owner := summaryTake(t, q, evoClock.Add(2*time.Minute), 1)
	if _, err := q.FinishSummary(ctx, retry, SummaryResult{Write: true, Text: "stolen"}, "", time.Time{}, evoClock, evoClock); !errors.Is(err, ErrLostClaim) {
		t.Fatal(err)
	}
	summaryEnd(t, q, owner, "current", evoClock, false)
	var v string
	if err := q.store.db.QueryRow("SELECT summary FROM topics").Scan(&v); err != nil || v != "current" {
		t.Fatal(v, err)
	}
}

func TestSummaryRecoveryIsolationAndFailure(t *testing.T) {
	cfg := config.Defaults().Learning.Summary
	cfg.Debounce = 0
	q := summaryStore(t, cfg)
	s, ctx := q.store, t.Context()
	_, err := s.db.Exec(`INSERT INTO jobs(id,job_type,status,payload_json,created_at,run_after,attempts,locked_at,last_error) VALUES('python','refresh_topic_summary','running','{"topic":"deployment"}','old','old',1,'old',NULL);
	INSERT INTO memories(id,memory_type,topic,content,created_at,updated_at) VALUES('foreign','fact','deployment','existing','old','old');
	INSERT INTO topic_updates VALUES('deployment','foreign','old')`)
	if err != nil {
		t.Fatal(err)
	}
	summaryEdit(t, q, "local", evoClock, nil)
	b := summaryTake(t, q, evoClock, 1)
	if b.Changed[0].ID == "foreign" {
		t.Fatal(b)
	}
	if _, _, _, err := s.OpenQueueEvolution(ctx); err != nil {
		t.Fatal(err)
	}
	if counts, err := q.SummaryCounts(ctx); err != nil || counts.Running != 1 {
		t.Fatal(counts, err)
	}
	q, _, _, err = s.OpenQueueSummaries(ctx, q.summaries.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if counts, err := q.SummaryCounts(ctx); err != nil || counts.Recovered != 1 {
		t.Fatal(counts, err)
	}
	now := evoClock.Add(time.Second)
	b = summaryTake(t, q, now, 1)
	if b.Attempts() != 2 {
		t.Fatal(b)
	}
	if _, err = q.FinishSummary(ctx, b, SummaryResult{}, "retry", now.Add(time.Minute), now, now); err != nil {
		t.Fatal(err)
	}
	summaryTake(t, q, now, -1)
	b = summaryTake(t, q, now.Add(time.Minute), 1)
	if _, err = q.FinishSummary(ctx, b, SummaryResult{}, "terminal", time.Time{}, now, now); err != nil {
		t.Fatal(err)
	}
	if counts, err := q.SummaryCounts(ctx); err != nil || counts.Failed != 1 || counts.Dirty != 1 {
		t.Fatal(counts, err)
	}
	summaryTake(t, q, now.Add(time.Hour), -1)
	summaryEdit(t, q, "new", now, nil)
	summaryEnd(t, q, summaryTake(t, q, now, 2), "clean", now, false)
	var n int
	if err := s.db.QueryRow(`SELECT count(*) FROM jobs,topic_updates WHERE jobs.id='python' AND jobs.status='running'
		AND locked_at='old' AND topic_updates.memory_id='foreign'`).Scan(&n); err != nil || n != 1 {
		t.Fatal(n, err)
	}
}

func TestSummaryTransactionRollback(t *testing.T) {
	cfg := config.Defaults().Learning.Summary
	cfg.Debounce = 0
	q := summaryStore(t, cfg)
	summaryEdit(t, q, "first", evoClock, nil)
	b := summaryTake(t, q, evoClock, 1)
	if _, err := q.store.db.Exec(`CREATE TRIGGER blow_up BEFORE DELETE ON topic_updates BEGIN SELECT RAISE(ABORT, 'forced'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := q.FinishSummary(t.Context(), b, SummaryResult{Write: true, Text: "partial"}, "", time.Time{}, evoClock, evoClock); err == nil {
		t.Fatal("rollback expected")
	}
	if counts, err := q.SummaryCounts(t.Context()); err != nil || counts.Running != 1 || counts.Dirty != 1 || q.store.ContextGeneration() != 1 {
		t.Fatal(counts, err)
	}
	var n int
	if err := q.store.db.QueryRow("SELECT count(*) FROM topics").Scan(&n); err != nil || n != 0 {
		t.Fatal(n, err)
	}
}

func TestAdminArchiveInvalidatesPendingSummary(t *testing.T) {
	cfg := config.Defaults().Learning.Summary
	cfg.Min, cfg.Debounce = 1, 0
	q := summaryStore(t, cfg)
	a, err := q.store.OpenAdmin()
	if err != nil {
		t.Fatal(err)
	}
	old := summaryEdit(t, q, "earlier", evoClock, nil)
	summaryEnd(t, q, summaryTake(t, q, evoClock, 1), "contains earlier", evoClock, false)
	summaryEdit(t, q, "newer", evoClock, nil)
	batch := summaryTake(t, q, evoClock, 1)
	if err = a.Archive(t.Context(), old.ID, evoClock); err != nil {
		t.Fatal(err)
	}
	summaryEnd(t, q, batch, "contains earlier and newer", evoClock, true)
	retry := summaryTake(t, q, evoClock, 1)
	if retry.Current != "" || retry.Count != 1 || retry.Attempts() != 1 || len(retry.Active) != 1 || retry.Active[0].Content != "newer" {
		t.Fatal(retry)
	}
	summaryEnd(t, q, retry, "only newer", evoClock, false)
}

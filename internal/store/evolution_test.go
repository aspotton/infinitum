package store

import (
	"errors"
	"testing"
	"time"
)

var evoClock = time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)

func evoClaim(t *testing.T, q *Queue, req string) (*Claim, MemoryRow) {
	t.Helper()
	ctx := t.Context()
	seedRequest(t, q.store, req)
	answer := answerEvent("a-" + req)
	job := learnJob(req, "j-"+req, answer)
	job.Learn = true
	if err := q.AppendAnswer(ctx, req, []NewEvent{answer}, job); err != nil {
		t.Fatal(err)
	}
	c, err := q.Claim(ctx, evoClock, time.Hour, func() bool { return true })
	if err != nil || c == nil {
		t.Fatal(c, err)
	}
	if err = q.Publish(ctx, c, []byte("{}")); err != nil {
		t.Fatal(err)
	}
	c = mustClaimLearn(t, q, ctx, evoClock)
	if c.EnrolledRequest != req {
		t.Fatal("wrong enrollment", c.EnrolledRequest)
	}
	ses := "ses-" + req
	return c, MemoryRow{Type: "fact", Topic: "deployment", Content: "Service deploys with Podman.", Meta: `{"original":true}`, Importance: .6, Confidence: .7, Session: &ses, Sources: []string{"u-" + req, "a-" + req}}
}

func evoFixture(t *testing.T, fts bool) (*Queue, Memory) {
	t.Helper()
	s := learnStore(t, fts)
	q, _, _, err := s.OpenQueueEvolution(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	c, row := evoClaim(t, q, "seed")
	row.Vector = []float32{1, 0}
	row.VectorModel = "fixture"
	until := "2027-05-01"
	row.Until = &until
	plan := EvolutionPlan{Request: "seed", Changes: []Change{{Row: row}}}
	if stats, err := q.CommitEvolution(t.Context(), c, plan, evoClock); err != nil || stats.Created != 1 {
		t.Fatal(stats, err)
	}
	m, err := scanMemory(s.db.QueryRow(memorySelect))
	if err != nil {
		t.Fatal(err)
	}
	return q, m
}

func TestEvolutionConcurrentConfirmationsAndReplay(t *testing.T) {
	q, m := evoFixture(t, false)
	ctx := t.Context()
	a, ra := evoClaim(t, q, "first")
	b, rb := evoClaim(t, q, "second")
	plan := func(c *Claim, row MemoryRow) EvolutionPlan {
		return EvolutionPlan{Request: c.EnrolledRequest, Generation: 1, Changes: []Change{{Kind: Reinforce, Targets: []Memory{m}, Row: row}}}
	}
	done := make(chan error, 2)
	for _, v := range []struct {
		c *Claim
		r MemoryRow
	}{{a, ra}, {b, rb}} {
		go func() { _, err := q.CommitEvolution(ctx, v.c, plan(v.c, v.r), evoClock); done <- err }()
	}
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if _, err := q.store.db.Exec("UPDATE jobs SET status='pending' WHERE id=?", a.ID); err != nil {
		t.Fatal(err)
	}
	replay := mustClaimLearn(t, q, ctx, evoClock.Add(time.Hour))
	stats, err := q.CommitEvolution(ctx, replay, plan(replay, ra), evoClock)
	if err != nil || stats.Duplicate != 1 {
		t.Fatal(stats, err)
	}
	got, err := q.store.Detail(m.ID)
	if err != nil || got.Count != 3 || len(got.Observations) != 3 || len(got.Sources) != 6 || got.Importance != .62 || q.store.Generation() != 3 {
		t.Fatal(got, err)
	}
}

func TestEvolutionAtomicReplacementAndLease(t *testing.T) {
	q, m := evoFixture(t, true)
	s := q.store
	ctx := t.Context()
	a, row := evoClaim(t, q, "change")
	row.Content = "Service deploys with Nomad."
	row.Topic = "orchestrator"
	if _, err := s.db.Exec(`INSERT INTO topics VALUES('deployment','old statement',1,'yesterday')`); err != nil {
		t.Fatal(err)
	}
	plan := EvolutionPlan{Request: "change", Generation: 1, Changes: []Change{{Kind: Replace, Targets: []Memory{m}, Row: row}}}
	b := mustClaimLearn(t, q, ctx, evoClock.Add(time.Hour))
	if _, err := q.CommitEvolution(ctx, a, plan, evoClock); !errors.Is(err, ErrLostClaim) {
		t.Fatal("expired worker", err)
	}
	bad := row
	bad.Sources = []string{"absent"}
	plan.Changes = append(plan.Changes, Change{Kind: Create, Row: bad})
	stats, err := q.CommitEvolution(ctx, b, plan, evoClock)
	if err == nil || stats != (EvolutionStats{}) || s.Generation() != 1 {
		t.Fatal("partial commit", stats, err)
	}
	before, err := s.Detail(m.ID)
	if err != nil || before.Status != "active" || before.SupersededBy != nil {
		t.Fatal(before, err)
	}
	var summary string
	if err = s.db.QueryRow("SELECT summary FROM topics").Scan(&summary); err != nil || summary != "old statement" {
		t.Fatal(summary, err)
	}
	plan.Changes = plan.Changes[:1]
	stats, err = q.CommitEvolution(ctx, b, plan, evoClock)
	if err != nil || stats.Created != 1 || stats.Superseded != 1 {
		t.Fatal(stats, err)
	}
	old, err := s.Detail(m.ID)
	if err != nil || old.Status != "superseded" || old.SupersededBy == nil || *old.Until != "2027-05-01" || old.Content != m.Content {
		t.Fatal(old, err)
	}
	successor, err := s.Detail(*old.SupersededBy)
	if err != nil || successor.Content != row.Content || len(successor.Sources) != 2 {
		t.Fatal(successor, err)
	}
	if err = s.db.QueryRow("SELECT summary FROM topics").Scan(&summary); err != nil || summary != "" {
		t.Fatal(summary, err)
	}
	var n int
	if err = s.db.QueryRow("SELECT count(*) FROM memories_fts WHERE memory_id=?", m.ID).Scan(&n); err != nil || n != 0 {
		t.Fatal(n, err)
	}
}

func TestEvolutionRejectsLateRefineAndStaleCreate(t *testing.T) {
	q, m := evoFixture(t, false)
	ctx := t.Context()
	a, ra := evoClaim(t, q, "earlier")
	b, rb := evoClaim(t, q, "later")
	rb.Content += " On staging."
	stats, err := q.CommitEvolution(ctx, b, EvolutionPlan{Request: "later", Changes: []Change{{Kind: Refine, Row: rb, Targets: []Memory{m}}}}, evoClock)
	if err != nil || stats.Refined != 1 {
		t.Fatal(stats, err)
	}
	stale := EvolutionPlan{Request: "earlier", Generation: 1, Changes: []Change{{Kind: Create, Row: ra}}}
	if _, err := q.CommitEvolution(ctx, a, stale, evoClock); !errors.Is(err, ErrCorpusChanged) {
		t.Fatal(err)
	}
	current, err := q.store.Detail(m.ID)
	if err != nil || current.Content != rb.Content || current.Count != 2 || *current.Until != *m.Until {
		t.Fatal(current, err)
	}
	stale.Changes = []Change{{Kind: Refine, Row: ra, Targets: []Memory{current.Memory}}}
	stats, err = q.CommitEvolution(ctx, a, stale, evoClock)
	if err != nil || stats.Stale != 1 || q.store.Generation() != 2 {
		t.Fatal(stats, err)
	}
	var n int
	if err = q.store.db.QueryRow("SELECT count(*) FROM memory_embeddings").Scan(&n); err != nil || n != 0 {
		t.Fatal(n, err)
	}
}

func TestEvolutionNamespaceAndValidation(t *testing.T) {
	q, _ := evoFixture(t, false)
	ctx := t.Context()
	s := q.store
	c, _ := evoClaim(t, q, "running")
	if _, _, n, err := s.OpenQueueLearn(ctx); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	if _, err := s.db.Exec("DROP TABLE topic_updates"); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := s.OpenQueueEvolution(ctx); err == nil {
		t.Fatal("missing dirty table accepted")
	}
	var status string
	if err := s.db.QueryRow("SELECT status FROM jobs WHERE id=?", c.ID).Scan(&status); err != nil || status != "running" {
		t.Fatal(status, err)
	}
}

func TestEvolutionDelayedConfirmationCannotResurrectPredecessor(t *testing.T) {
	q, old := evoFixture(t, true)
	ctx := t.Context()
	slow, confirmation := evoClaim(t, q, "confirm")
	fast, correction := evoClaim(t, q, "correct")
	correction.Content = "Staging now uses Nomad."
	stats, err := q.CommitEvolution(ctx, fast, EvolutionPlan{
		Request: "correct", Generation: q.store.Generation(),
		Changes: []Change{{Kind: Replace, Row: correction, Targets: []Memory{old}}},
	}, evoClock)
	if err != nil || stats.Superseded != 1 {
		t.Fatal(stats, err)
	}
	// Simulate the post-extraction search running after the correction.
	// Even an up-to-date generation cannot make the old prompt current.
	stats, err = q.CommitEvolution(ctx, slow, EvolutionPlan{
		Request: "confirm", Generation: q.store.Generation(),
		Changes: []Change{{Kind: Create, Row: confirmation, Confirmation: &old}},
	}, evoClock)
	if err != nil || stats.Stale != 1 || stats.Created != 0 || q.store.Generation() != 2 {
		t.Fatal(stats, err)
	}
	var n int
	if err := q.store.db.QueryRow("SELECT count(*) FROM memories WHERE status='active'").Scan(&n); err != nil || n != 1 {
		t.Fatal(n, err)
	}
}

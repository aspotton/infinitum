package store

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func jobStore(t *testing.T) *Snapshot {
	t.Helper()
	s, err := OpenRecorder(recordingFile(t, "WAL"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	if _, _, err = s.OpenQueue(t.Context()); err == nil {
		t.Fatal("accepted missing jobs table")
	}
	_, err = s.db.Exec(`CREATE TABLE jobs(id TEXT PRIMARY KEY,job_type TEXT,status TEXT,payload_json TEXT,
        created_at TEXT,run_after TEXT,attempts INTEGER,locked_at TEXT,last_error TEXT);
        INSERT INTO jobs VALUES('legacy','learn_interaction','running','{}','','',3,'old','preserve'),
            ('previous','learn_interaction','pending','{}','','',0,NULL,NULL),
            ('failed','refresh_topic_summary','failed','{}','','',5,NULL,'preserve')`)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestQueueOwnership(t *testing.T) {
	ctx := t.Context()
	s := jobStore(t)
	if _, _, err := (&Snapshot{}).OpenQueue(ctx); err == nil {
		t.Fatal("read-only store accepted")
	}
	if _, err := s.db.Exec("CREATE TRIGGER bad AFTER UPDATE ON jobs BEGIN DELETE FROM requests; END"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.OpenQueue(ctx); err == nil {
		t.Fatal("unexpected trigger accepted")
	}
}

func TestAtomicStageClaimPublish(t *testing.T) {
	ctx := t.Context()
	s := jobStore(t)
	q, n, err := s.OpenQueue(ctx)
	if err != nil || n != 0 {
		t.Fatal(n, err)
	}
	a, b, c := testEvent("a"), testEvent("b"), testEvent("c")
	a.Type, c.Type = "request.received", "message.assistant"
	if err := s.RecordRequest(ctx, Request{ID: "r", Session: "s"}, a, b, nil); err != nil {
		t.Fatal(err)
	}
	job := InteractionJob{ID: "legacy", Request: "r", Received: "a", User: "b", Assistant: "c"}
	if err := q.AppendAnswer(ctx, "r", []NewEvent{c}, job); err == nil {
		t.Fatal("job collision accepted")
	}
	// Retrying with the same event ID proves the assistant insert rolled back.
	job.ID = "new"
	if err := q.AppendAnswer(ctx, "r", []NewEvent{c}, job); err != nil {
		t.Fatal(err)
	}
	now, _ := time.Parse(time.RFC3339, c.CreatedAt)
	ready := func() bool { return true }
	claim := func(at time.Time, ok bool) *Claim {
		t.Helper()
		j, err := q.Claim(ctx, at, time.Minute, ready)
		if err != nil || (j != nil) != ok {
			t.Fatal(at, j, err)
		}
		return j
	}
	claim(now.Add(-time.Microsecond), false)
	if j, err := q.Claim(ctx, now, time.Minute, func() bool { return false }); j != nil || err != nil {
		t.Fatal(j, err)
	}
	var group sync.WaitGroup
	winners := make(chan *Claim, 8)
	for range 8 {
		group.Go(func() {
			c, err := q.Claim(ctx, now, time.Minute, ready)
			if err != nil {
				t.Error(err)
			}
			if c != nil {
				winners <- c
			}
		})
	}
	group.Wait()
	if len(winners) != 1 {
		t.Fatal("claims", len(winners))
	}
	first := <-winners
	if first.Attempts != 1 || first.ID != "new" {
		t.Fatal(first)
	}
	claim(now.Add(time.Minute), false)
	next := now.Add(time.Minute + time.Microsecond)
	second := claim(next, true)
	if second.Attempts != 2 {
		t.Fatal(second)
	}
	data := []byte(`{"request_id":"r"}`)
	if err := q.Publish(ctx, first, data); !errors.Is(err, ErrLostClaim) {
		t.Fatal(err)
	}
	if err := q.Fail(ctx, second, "retry", next.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	claim(next, false)
	third := claim(next.Add(time.Second), true)
	if third.Attempts != 3 {
		t.Fatal(third)
	}
	if err := q.Publish(ctx, third, data); err != nil {
		t.Fatal(err)
	}
	if err := q.Fail(ctx, third, "late", now); !errors.Is(err, ErrLostClaim) {
		t.Fatal(err)
	}
	claim(next.Add(time.Hour), false)
	counts, err := q.Counts(ctx)
	if err != nil || counts != (JobCounts{Pending: 2}) {
		t.Fatal(counts, err)
	}
	var ok int
	err = s.db.QueryRow(`SELECT count(*) FROM jobs WHERE
        (id='new' AND attempts=0 AND run_after=created_at AND locked_at IS NULL AND last_error IS NULL AND payload_json=?) OR
        (id='legacy' AND status='running' AND attempts=3 AND locked_at='old' AND last_error='preserve') OR
        (id='failed' AND status='failed' AND attempts=5 AND last_error='preserve')`, string(data)).Scan(&ok)
	if err != nil || ok != 3 {
		t.Fatal(ok, err)
	}
}

func TestRecoverInterruptedPreparation(t *testing.T) {
	s := jobStore(t)
	ctx := t.Context()
	q, _, err := s.OpenQueue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	_, err = s.db.Exec(`INSERT INTO jobs VALUES('orphan','go_prepare_interaction','preparing','{}','',?,2,NULL,NULL)`, ISOTime(now))
	if err != nil {
		t.Fatal(err)
	}
	claim := func(at time.Time) *Claim {
		c, err := q.Claim(ctx, at, time.Minute, func() bool { return true })
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	if claim(now.Add(time.Hour)) != nil {
		t.Fatal("NULL lease stolen")
	}
	q, n, err := s.OpenQueue(ctx)
	if err != nil || n != 1 || claim(now.Add(-time.Second)) != nil {
		t.Fatal(n, err)
	}
	c := claim(now)
	if c == nil || c.Attempts != 3 || c.ID != "orphan" {
		t.Fatal(c)
	}
	if err = q.Fail(ctx, c, "invalid references", time.Time{}); err != nil {
		t.Fatal(err)
	}
	if claim(now.Add(time.Hour)) != nil {
		t.Fatal("retried terminal failure")
	}
}

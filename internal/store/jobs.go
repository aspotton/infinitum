package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// During preparation the row contains references only. Python claims pending
// or stale running rows, so it cannot consume these references as a payload.
// Publication changes the type, state and payload together, retaining the ID.
const stageSQL = `INSERT INTO jobs
(id, job_type, status, payload_json, created_at, run_after, attempts, locked_at, last_error)
VALUES (?, 'go_prepare_interaction', 'staged', ?, ?, ?, 0, NULL, NULL)`

type InteractionJob struct {
	ID        string `json:"-"`
	Request   string `json:"request_id"`
	Received  string `json:"received_event_id"`
	User      string `json:"user_event_id"`
	Assistant string `json:"assistant_event_id"`
	// Learn marks enrollment under the selected learning mode. It never enters the payload:
	// eligibility is the namespaced meta row written on this same transaction.
	Learn  bool `json:"-"`
	evolve bool
}

func (j InteractionJob) stage(ctx context.Context, tx *sql.Tx, request string, events []NewEvent) error {
	if j.ID == "" || j.Request != request || j.Received == "" || j.User == "" || len(events) == 0 {
		return errors.New("missing interaction references")
	}
	answer := events[len(events)-1]
	if answer.Type != "message.assistant" || j.Assistant != answer.ID || answer.ID == "" {
		return errors.New("missing terminal event")
	}
	data, err := json.Marshal(j)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, stageSQL, j.ID, string(data), answer.CreatedAt, answer.CreatedAt)
	if err != nil || !j.Learn {
		return err
	}
	// Eligibility survives interruption before and after publication because
	// it shares this terminal-answer transaction (critic D1).
	if j.evolve {
		// Bind permission to the original turn, not just its job ID.
		_, err = tx.ExecContext(ctx, insertEvolutionEligible, evolveEligiblePrefix+j.ID, request)
	} else {
		_, err = tx.ExecContext(ctx, insertEligible, learnEligiblePrefix+j.ID)
	}
	return err
}

type Queue struct {
	consolidation *consolidationQueue
	maintenance   bool
	store         *Snapshot
	eligibility   string
	summaries     *summaryQueue
}

// OpenQueue requires exclusive recorder ownership and an existing Python
// jobs table. Recover only our own interrupted work, preserving attempt counts.
// Validation is fully read-only and completes before the recovery mutation:
// first access under the exclusive lock is what acquires it, and a store that
// will be refused must never be edited on the way out (PR #69 defect 7).
func (s *Snapshot) OpenQueue(ctx context.Context) (*Queue, int64, error) {
	if err := s.checkJobs(ctx); err != nil {
		return nil, 0, err
	}
	q := &Queue{store: s, eligibility: learnEligiblePrefix}
	n, _, err := q.recoverQueued(ctx, false)
	return q, n, err
}

// checkJobs performs every read-only jobs-table validation.
func (s *Snapshot) checkJobs(ctx context.Context) error {
	if !s.recording {
		return errors.New("jobs require a writable recorder")
	}
	var safe bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND lower(name)='jobs')
        AND NOT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='trigger' AND lower(tbl_name)='jobs')`).Scan(&safe)
	if err != nil {
		return err
	}
	if !safe {
		return errors.New("missing jobs table or unexpected jobs triggers")
	}
	rows, err := s.db.QueryContext(ctx, "EXPLAIN "+stageSQL, nil, nil, nil, nil)
	if err != nil {
		return fmt.Errorf("incompatible jobs schema: %w", err)
	}
	return rows.Close()
}

// recoverQueued requeues interrupted preparation rows, and with learn the
// Go-eligible interrupted learn claims too. The requeues run as one
// transaction: either every recovery move lands or none does.
func (q *Queue) recoverQueued(ctx context.Context, learn bool) (int64, int64, error) {
	tx, err := q.store.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `UPDATE jobs SET status='staged',locked_at=NULL,
        last_error='interrupted mid-flight; requeued after restart'
        WHERE job_type='go_prepare_interaction' AND status='preparing'`)
	if err != nil {
		return 0, 0, err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return 0, 0, err
	}
	m := int64(0)
	if learn {
		result, err := tx.ExecContext(ctx, requeueLearnSQL, q.eligibility)
		if err != nil {
			return 0, 0, err
		}
		if m, err = result.RowsAffected(); err != nil {
			return 0, 0, err
		}
	}
	if q.summaries != nil {
		if err := q.summaries.recover(ctx, tx); err != nil {
			return 0, 0, err
		}
	}
	if q.consolidation != nil {
		if err := q.consolidation.recover(ctx, tx); err != nil {
			return 0, 0, err
		}
	}
	return n, m, tx.Commit()
}

func (q *Queue) AppendAnswer(ctx context.Context, request string, events []NewEvent, job InteractionJob) error {
	job.evolve = q.eligibility == evolveEligiblePrefix
	return q.store.record(ctx, request, nil, events, nil, &job)
}

// ISOTime matches Python datetime.isoformat() for lexical SQLite comparisons.
func ISOTime(t time.Time) string {
	now := t.UTC().Truncate(time.Microsecond)
	if now.Nanosecond() == 0 {
		return now.Format("2006-01-02T15:04:05-07:00")
	}
	return now.Format("2006-01-02T15:04:05.000000-07:00")
}

type Claim struct {
	ID, Payload     string
	EnrolledRequest string
	Attempts        int
	locked          string
}

// Claim checks foreground activity again after waiting for the connection.
// The single statement serializes competing claimants. A NULL lease cannot
// expire in-process. A restart under the exclusive lock always recovers it.
func (q *Queue) Claim(ctx context.Context, now time.Time, lease time.Duration, ready func() bool) (*Claim, error) {
	conn, err := q.store.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	if !ready() {
		return nil, nil
	}
	stamp := ISOTime(now)
	var c Claim
	err = conn.QueryRowContext(ctx, `UPDATE jobs SET status='preparing', attempts=attempts+1, locked_at=?
        WHERE id=(SELECT id FROM jobs WHERE job_type='go_prepare_interaction' AND run_after<=?
        AND (status='staged' OR (status='preparing' AND locked_at<?))
        ORDER BY created_at,rowid LIMIT 1)
        RETURNING id, payload_json, attempts, locked_at`, stamp, stamp, ISOTime(now.Add(-lease))).Scan(&c.ID, &c.Payload, &c.Attempts, &c.locked)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &c, nil
}

var ErrLostClaim = errors.New("job claim no longer current")

// A late handler must never overwrite a newer attempt or a published row.
func (q *Queue) resolve(ctx context.Context, c *Claim, stmt string, args ...any) error {
	result, err := q.store.db.ExecContext(ctx, stmt+` WHERE id=? AND job_type='go_prepare_interaction'
        AND status='preparing' AND attempts=? AND locked_at=?`, append(args, c.ID, c.Attempts, c.locked)...)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrLostClaim
	}
	return nil
}

func (q *Queue) Publish(ctx context.Context, c *Claim, payload []byte) error {
	if !json.Valid(payload) {
		return errors.New("invalid job payload")
	}
	return q.resolve(ctx, c, `UPDATE jobs SET job_type='learn_interaction', status='pending', payload_json=?,
        locked_at=NULL, attempts=0, last_error=NULL, run_after=created_at`, string(payload))
}

// Fail accepts a fixed reason, never message content or a provider error.
// A zero retry time is terminal and retains the last due time.
func (q *Queue) Fail(ctx context.Context, c *Claim, reason string, retry time.Time) error {
	if retry.IsZero() {
		return q.resolve(ctx, c, `UPDATE jobs SET status='prepare_failed',locked_at=NULL,last_error=?`, reason)
	}
	return q.resolve(ctx, c, `UPDATE jobs SET status='staged',locked_at=NULL,last_error=?,run_after=?`, reason, ISOTime(retry))
}

type JobCounts struct {
	Staged    int `json:"staged"`
	Preparing int `json:"preparing"`
	Failed    int `json:"prepare_failed"`
	Pending   int `json:"pending_learn_interaction"`
}

func (q *Queue) Counts(ctx context.Context) (JobCounts, error) {
	var n JobCounts
	err := q.store.db.QueryRowContext(ctx, `SELECT
        count(*) FILTER (WHERE job_type='go_prepare_interaction' AND status='staged'),
        count(*) FILTER (WHERE job_type='go_prepare_interaction' AND status='preparing'),
        count(*) FILTER (WHERE job_type='go_prepare_interaction' AND status='prepare_failed'),
        count(*) FILTER (WHERE job_type='learn_interaction' AND status='pending')
        FROM jobs WHERE status IN ('staged','preparing','prepare_failed','pending')`).Scan(&n.Staged, &n.Preparing, &n.Failed, &n.Pending)
	return n, err
}

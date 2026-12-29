package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/aspotton/infinitum/internal/config"
)

// Each Go job has an independent enrollment record. Never infer ownership
// from a topic name, an id prefix, or a Python-shaped payload. Only deltas
// tagged in an opted-in evolution transaction may be acknowledged.
const (
	summaryDirty = "go_summary_dirty|"
	summaryJob   = "go_summary_job|"
	ownedJobs    = ` FROM jobs j JOIN meta e ON e.key='go_summary_job|'||j.id
		WHERE j.job_type='refresh_topic_summary'`
	ownedUpdates = ` FROM topic_updates u JOIN meta d ON d.key='go_summary_dirty|'||u.memory_id
		AND d.value=u.created_at WHERE u.topic=?`
	putMeta       = "INSERT INTO meta(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value"
	insertSummary = `INSERT INTO jobs(id,job_type,status,payload_json,created_at,run_after,attempts)
		VALUES(?,'refresh_topic_summary','pending',?,?,?,0)`
	claimSummary = `UPDATE jobs SET status='running',locked_at=?,attempts=attempts+1
		WHERE id=(SELECT j.id` + ownedJobs + ` AND ((j.status='pending' AND j.run_after<=?)
		OR (j.status='running' AND j.locked_at<?)) ORDER BY j.run_after,j.rowid LIMIT 1)
		RETURNING id,payload_json,attempts,locked_at,(SELECT value FROM meta WHERE key='go_summary_job|'||jobs.id)`
	summaryFence = ` WHERE id=? AND job_type='refresh_topic_summary' AND status='running' AND locked_at=?`
	putTopic     = `INSERT INTO topics(topic,summary,memory_count,updated_at) VALUES(?,?,?,?)
		ON CONFLICT(topic) DO UPDATE SET summary=excluded.summary,memory_count=excluded.memory_count,updated_at=excluded.updated_at`
)

type summaryQueue struct {
	cfg       config.Summaries
	recovered int64
}

type summaryPayload struct {
	Local    bool   `json:"go_local,omitempty"`
	Topic    string `json:"topic"`
	Model    string `json:"model"`
	Revision string `json:"go_revision"`
}

func (s *Snapshot) OpenQueueSummaries(ctx context.Context, cfg config.Summaries) (*Queue, int64, int64, error) {
	if !cfg.Run {
		return nil, 0, 0, errors.New("summary worker not enabled")
	}
	if err := cfg.Validate(); err != nil {
		return nil, 0, 0, err
	}
	return s.openLearning(ctx, evolveEligiblePrefix, &summaryQueue{cfg: cfg}, nil)
}

// Validate before committing any startup recovery, in the same transaction
// as the other requeues. Every delta and job is committed together.
func (s *summaryQueue) recover(ctx context.Context, tx *sql.Tx) error {
	for _, stmt := range []string{insertSummary, claimSummary, putTopic, putMeta, "SELECT count(*)" + ownedUpdates} {
		rows, err := tx.QueryContext(ctx, "EXPLAIN "+stmt, make([]any, strings.Count(stmt, "?"))...)
		if err != nil {
			return err
		}
		if err = rows.Close(); err != nil {
			return err
		}
	}
	res, err := tx.ExecContext(ctx, `UPDATE jobs SET status='pending',locked_at=NULL,
		last_error='interrupted summary requeued' WHERE id IN (SELECT j.id`+ownedJobs+` AND j.status='running')`)
	if err != nil {
		return err
	}
	s.recovered, err = res.RowsAffected()
	return err
}

func (s *summaryQueue) due(ctx context.Context, tx *sql.Tx, topic string, now time.Time) (string, error) {
	var n int
	if err := tx.QueryRowContext(ctx, "SELECT count(*)"+ownedUpdates, topic).Scan(&n); err != nil {
		return "", err
	}
	if n < s.cfg.Threshold {
		now = now.Add(time.Duration(s.cfg.Debounce * float64(time.Second)))
	}
	return ISOTime(now), nil
}

// A new random revision protects against repeated edits to the same row
// under an identical timestamp. Never start a second request for a topic
// while the current owner still holds its lease.
func (s *summaryQueue) schedule(ctx context.Context, tx *sql.Tx, topic, model string, now time.Time) error {
	if topic == "" || now.IsZero() {
		return errors.New("missing summary scheduling context")
	}
	due, err := s.due(ctx, tx, topic, now)
	if err != nil {
		return err
	}
	revision, err := newID("rev")
	if err != nil {
		return err
	}
	raw, err := json.Marshal(summaryPayload{Topic: topic, Model: model, Revision: revision, Local: model == ""})
	if err != nil {
		return err
	}
	var job string
	err = tx.QueryRowContext(ctx, "SELECT j.id"+ownedJobs+` AND j.status IN ('pending','running')
		AND CASE WHEN json_valid(e.value) THEN json_extract(e.value,'$.topic') END=?`, topic).Scan(&job)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		job, err = newID("job")
		if err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, insertSummary, job, string(raw), ISOTime(now), due); err != nil {
			return err
		}
	case err != nil:
		return err
	default:
		if err = fenceRows(ctx, tx, `UPDATE jobs SET payload_json=?,run_after=?,attempts=0,last_error=NULL
			WHERE id=? AND status IN ('pending','running')`, string(raw), due, job); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, putMeta, summaryJob+job, string(raw))
	return err
}

type SummaryMemory struct {
	ID, Type, Status, Content, Successor string
	stamp                                string
}

// SummaryBatch holds a bounded snapshot. All reads finish and release SQLite
// before the worker issues the model request.
type SummaryBatch struct {
	generation            uint64
	local                 bool
	Topic, Model, Current string
	Count                 int
	Changed, Active       []SummaryMemory
	claim                 Claim
	bound                 string
}

func (b *SummaryBatch) Attempts() int { return b.claim.Attempts }
func (b *SummaryBatch) Valid() bool   { return b.Topic != "" && (b.Model != "" || b.local) }

func (q *Queue) ClaimSummary(ctx context.Context, now time.Time, lease time.Duration, ready func() bool) (*SummaryBatch, error) {
	if q.summaries == nil {
		return nil, errors.New("summary worker not enabled")
	}
	tx, err := q.store.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if !ready() {
		return nil, nil
	}
	var b SummaryBatch
	b.generation = q.store.Generation()
	c := &b.claim
	stamp := ISOTime(now)
	err = tx.QueryRowContext(ctx, claimSummary, stamp, stamp, ISOTime(now.Add(-lease))).Scan(&c.ID, &c.Payload, &c.Attempts, &c.locked, &b.bound)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var payload summaryPayload
	if c.Payload == b.bound && json.Unmarshal([]byte(c.Payload), &payload) == nil && payload.Revision != "" {
		b.Topic, b.Model, b.local = payload.Topic, payload.Model, payload.Local
		if b.Valid() {
			if err := b.read(ctx, tx, q.summaries.cfg); err != nil {
				return nil, err
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &b, nil
}

func (b *SummaryBatch) read(ctx context.Context, tx *sql.Tx, cfg config.Summaries) error {
	err := tx.QueryRowContext(ctx, `SELECT count(*),COALESCE((SELECT summary FROM topics WHERE topic=?),'')
		FROM memories WHERE status='active' AND topic=?`, b.Topic, b.Topic).Scan(&b.Count, &b.Current)
	if err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, `SELECT m.id,m.memory_type,m.status,m.content,COALESCE(m.superseded_by,''),u.created_at
		FROM topic_updates u JOIN meta d ON d.key='go_summary_dirty|'||u.memory_id AND d.value=u.created_at
		JOIN memories m ON m.id=u.memory_id AND m.topic=u.topic
		WHERE u.topic=? ORDER BY u.created_at,u.rowid LIMIT ?`, b.Topic, cfg.Changed)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var m SummaryMemory
		if err := rows.Scan(&m.ID, &m.Type, &m.Status, &m.Content, &m.Successor, &m.stamp); err != nil {
			return err
		}
		b.Changed = append(b.Changed, m)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(b.Changed) == 0 || b.Count < cfg.Min {
		return nil
	}
	rows, err = tx.QueryContext(ctx, `SELECT id,memory_type,content FROM memories WHERE topic=? AND status='active'
		ORDER BY updated_at DESC,id DESC LIMIT ?`, b.Topic, max(cfg.Bootstrap, cfg.Fallback, cfg.Context+len(b.Changed)))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var m SummaryMemory
		if err := rows.Scan(&m.ID, &m.Type, &m.Content); err != nil {
			return err
		}
		b.Active = append(b.Active, m)
	}
	return rows.Err()
}

type SummaryResult struct {
	Text            string
	Write, Fallback bool
}

// FinishSummary fences success, retry and terminal failure on the exact
// lease. A newer edit supersedes even a failed response. Never acknowledge
// a stale batch or let it spend the new revision's retry budget.
func (q *Queue) FinishSummary(ctx context.Context, b *SummaryBatch, result SummaryResult, reason string, retry, now, stamp time.Time) (stale bool, err error) {
	if q.summaries == nil {
		return false, errors.New("summary worker not enabled")
	}
	c := b.claim
	err = q.learnFence(ctx, func(tx *sql.Tx) error {
		var bound string
		err := tx.QueryRowContext(ctx, "SELECT value FROM meta WHERE key=?", summaryJob+c.ID).Scan(&bound)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrLostClaim
		}
		if err != nil {
			return err
		}
		if bound != b.bound {
			stale = true
			return fenceRows(ctx, tx, "UPDATE jobs SET status='pending',locked_at=NULL"+summaryFence, c.ID, c.locked)
		}
		// Manual changes invalidate the corpus without enrolling any summary
		// work. Recheck the bounded inputs before publishing a late response.
		if b.Valid() && q.store.Generation() != b.generation {
			current := SummaryBatch{Topic: b.Topic}
			if err := current.read(ctx, tx, q.summaries.cfg); err != nil {
				return err
			}
			if current.Count != b.Count || current.Current != b.Current || !slices.Equal(current.Active, b.Active) || !slices.Equal(current.Changed, b.Changed) {
				stale = true
				return fenceRows(ctx, tx, "UPDATE jobs SET status='pending',locked_at=NULL,attempts=0"+summaryFence, c.ID, c.locked)
			}
		}
		if reason != "" {
			if retry.IsZero() {
				return fenceRows(ctx, tx, "UPDATE jobs SET status='failed',locked_at=NULL,last_error=?"+summaryFence, reason, c.ID, c.locked)
			}
			return fenceRows(ctx, tx, "UPDATE jobs SET status='pending',locked_at=NULL,last_error=?,run_after=?"+summaryFence, reason, ISOTime(retry), c.ID, c.locked)
		}
		if !b.Valid() {
			return errors.New("invalid summary enrollment")
		}
		if err := fenceRows(ctx, tx, "UPDATE jobs SET status='done',locked_at=NULL,last_error=NULL"+summaryFence+" AND payload_json=?", c.ID, c.locked, c.Payload); err != nil {
			return err
		}
		if result.Write {
			if _, err := tx.ExecContext(ctx, putTopic, b.Topic, result.Text, b.Count, ISOTime(stamp)); err != nil {
				return err
			}
		}
		for _, m := range b.Changed {
			if err := fenceRows(ctx, tx, "DELETE FROM topic_updates WHERE topic=? AND memory_id=? AND created_at=?", b.Topic, m.ID, m.stamp); err != nil {
				return err
			}
			if err := fenceRows(ctx, tx, "DELETE FROM meta WHERE key=? AND value=?", summaryDirty+m.ID, m.stamp); err != nil {
				return err
			}
		}
		var remaining bool
		if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1"+ownedUpdates+")", b.Topic).Scan(&remaining); err != nil {
			return err
		}
		if remaining {
			if len(b.Changed) == 0 {
				return errors.New("inconsistent summary delta")
			}
			due, err := q.summaries.due(ctx, tx, b.Topic, now)
			if err != nil {
				return err
			}
			if err = fenceRows(ctx, tx, "UPDATE jobs SET status='pending',attempts=0,run_after=? WHERE id=?", due, c.ID); err != nil {
				return err
			}
		} else {
			if _, err := tx.ExecContext(ctx, "DELETE FROM meta WHERE key=?", summaryJob+c.ID); err != nil {
				return err
			}
			if q.maintenance {
				if _, err := tx.ExecContext(ctx, putMeta, summaryDone+c.ID, "1"); err != nil {
					return err
				}
			}
		}
		if result.Write {
			q.store.summaryGeneration.Add(1)
		}
		return nil
	}, nil)
	return stale, err
}

type SummaryCounts struct {
	Pending   int   `json:"pending"`
	Running   int   `json:"running"`
	Failed    int   `json:"failed"`
	Dirty     int   `json:"dirty"`
	Recovered int64 `json:"recovered"`
}

func (q *Queue) SummaryCounts(ctx context.Context) (SummaryCounts, error) {
	var counts SummaryCounts
	if q.summaries == nil {
		return counts, errors.New("summary worker not enabled")
	}
	counts.Recovered = q.summaries.recovered
	err := q.store.db.QueryRowContext(ctx, `SELECT COALESCE(sum(j.status='pending'),0),COALESCE(sum(j.status='running'),0),
		COALESCE(sum(j.status='failed'),0),(SELECT count(*) FROM topic_updates u JOIN meta d
		ON d.key='go_summary_dirty|'||u.memory_id AND d.value=u.created_at)`+ownedJobs).Scan(&counts.Pending, &counts.Running, &counts.Failed, &counts.Dirty)
	return counts, err
}

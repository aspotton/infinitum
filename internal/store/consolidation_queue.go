package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/aspotton/infinitum/internal/config"
)

// Enrollment binds the exact payload to one Go job ID. A copied Python
// job prevents duplicate scheduling for its topic but is never claimed.
const (
	consolidationKey    = "go_consolidation_job|"
	consolidationLast   = "consolidation:last:"
	epoch               = "0001-01-01T00:00:00+00:00"
	ownedConsolidations = ` FROM jobs j JOIN meta e ON e.key='go_consolidation_job|'||j.id
        WHERE j.job_type='consolidate_topic'`
	insertConsolidation = `INSERT INTO jobs(id,job_type,status,payload_json,created_at,run_after,attempts)
        VALUES(?,'consolidate_topic','pending',?,?,?,0)`
	claimConsolidation = `UPDATE jobs SET status='running',locked_at=?,attempts=attempts+1
        WHERE id=(SELECT j.id` + ownedConsolidations + ` AND ((j.status='pending' AND j.run_after<=?)
        OR (j.status='running' AND j.locked_at<?)) ORDER BY j.run_after,j.rowid LIMIT 1)
        RETURNING id,payload_json,attempts,locked_at,(SELECT value FROM meta WHERE key='go_consolidation_job|'||jobs.id)`
	consolidationFence = ` WHERE id=? AND job_type='consolidate_topic' AND status='running' AND locked_at=? AND attempts=? AND payload_json=? AND EXISTS(SELECT 1 FROM meta WHERE key=? AND value=?)`
	// Rank by churn, not total size. Filter busy topics after grouping.
	dueTopic = `WITH due AS (
        SELECT m.topic, sum(m.created_at>coalesce(t.value,?) OR m.updated_at>coalesce(t.value,?)) AS changed
        FROM memories m LEFT JOIN meta t ON t.key=?||m.topic
        WHERE m.status='active' AND m.topic<>'' AND (t.key IS NULL OR t.value<=?)
        GROUP BY m.topic HAVING changed>=? AND count(*)>=2)
        SELECT topic FROM due WHERE topic NOT IN (
            SELECT coalesce(CASE WHEN json_valid(j.payload_json) THEN json_extract(j.payload_json,'$.topic') END,'')
            FROM jobs j WHERE j.job_type='consolidate_topic' AND j.status IN ('pending','running'))
        ORDER BY changed DESC,topic LIMIT 1`
	selectPage = memorySelect + `WHERE status='active' AND topic=? ORDER BY updated_at,id LIMIT ?`
	churnCount = `SELECT count(*) FILTER(WHERE created_at>? OR updated_at>?), coalesce(max(updated_at),''),count(*) FROM memories WHERE status='active' AND topic=?`
	auditSQL   = `INSERT INTO events(id,session_id,event_type,role,content,metadata_json,created_at,content_blob)
        VALUES(?,'consolidation',?,'system',?,?,?,?)`
)

type consolidationQueue struct {
	cfg                config.Consolidation
	model, vectorModel string
	recovered          int64
}

// OpenEvolution wires independent optional tasks before the shared startup
// transaction. Any validation or recovery failure leaves every lane intact.
func (s *Snapshot) OpenEvolution(ctx context.Context, c config.Config) (q *Queue, prepared, learned int64, err error) {
	l := c.Learning
	var summaries *summaryQueue
	if l.Summary.Run {
		if err := l.Summary.Validate(); err != nil {
			return nil, 0, 0, err
		}
		summaries = &summaryQueue{cfg: l.Summary}
	}
	if l.Maintenance {
		if err := s.checkMaintenance(ctx); err != nil {
			return nil, 0, 0, err
		}
	}
	var consolidation *consolidationQueue
	if l.Consolidation.Run {
		if err := c.ValidateConsolidation(); err != nil {
			return nil, 0, 0, err
		}
		consolidation = &consolidationQueue{cfg: l.Consolidation, model: l.Model}
		if c.Embeddings.Enabled {
			consolidation.vectorModel = c.Embeddings.Model
		}
	}
	q, prepared, learned, err = s.openLearning(ctx, evolveEligiblePrefix, summaries, consolidation)
	if err == nil {
		q.maintenance = l.Maintenance
	}
	return
}

func (c *consolidationQueue) recover(ctx context.Context, tx *sql.Tx) error {
	for _, stmt := range []string{dueTopic, insertConsolidation, claimConsolidation, selectPage, churnCount, auditSQL, putMeta} {
		rows, err := tx.QueryContext(ctx, "EXPLAIN "+stmt, make([]any, strings.Count(stmt, "?"))...)
		if err != nil {
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}
	res, err := tx.ExecContext(ctx, `UPDATE jobs SET status='pending',locked_at=NULL,last_error='interrupted consolidation'
        WHERE id IN(SELECT j.id`+ownedConsolidations+` AND j.status='running')`)
	if err != nil {
		return err
	}
	c.recovered, err = res.RowsAffected()
	return err
}

type consolidationPayload struct {
	Topic        string `json:"topic"`
	Model        string `json:"model"`
	Continuation bool   `json:"continuation,omitempty"`
}

func enqueueConsolidation(ctx context.Context, tx *sql.Tx, p consolidationPayload, now time.Time) error {
	id, err := newID("job")
	if err != nil {
		return err
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return err
	}
	stamp := ISOTime(now)
	if _, err := tx.ExecContext(ctx, insertConsolidation, id, string(raw), stamp, stamp); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO meta(key,value) VALUES(?,?)", consolidationKey+id, string(raw))
	return err
}

func (q *Queue) ScheduleConsolidation(ctx context.Context, now time.Time) (bool, error) {
	c := q.consolidation
	if c == nil {
		return false, errors.New("consolidation disabled")
	}
	queued := false
	err := q.learnFence(ctx, func(tx *sql.Tx) error {
		var topic string
		cutoff := now.Add(-time.Duration(c.cfg.Interval * float64(time.Second)))
		err := tx.QueryRowContext(ctx, dueTopic, epoch, epoch, consolidationLast, ISOTime(cutoff), c.cfg.MinChanged).Scan(&topic)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		queued = true
		return enqueueConsolidation(ctx, tx, consolidationPayload{Topic: topic, Model: c.model}, now)
	}, nil)
	return queued && err == nil, err
}

type ConsolidationBatch struct {
	latest     string
	total      int
	claim      Claim
	enrollment string
	consolidationPayload
	Page       []Memory
	Vectors    map[string][]float32
	Changed    int
	NoOp       bool
	checkpoint string
}

func (b *ConsolidationBatch) Attempts() int { return b.claim.Attempts }
func (b *ConsolidationBatch) Valid() bool {
	return b.Topic != "" && b.Model != "" && b.claim.Payload == b.enrollment
}

func (q *Queue) ClaimConsolidation(ctx context.Context, now time.Time, lease time.Duration, ready func() bool) (*ConsolidationBatch, error) {
	c := q.consolidation
	if c == nil {
		return nil, errors.New("consolidation disabled")
	}
	var b ConsolidationBatch
	cl := &b.claim
	conn, err := q.store.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	if !ready() {
		return nil, nil
	}
	at := ISOTime(now)
	err = conn.QueryRowContext(ctx, claimConsolidation, at, at, ISOTime(now.Add(-lease))).Scan(&cl.ID, &cl.Payload, &cl.Attempts, &cl.locked, &b.enrollment)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var payload consolidationPayload
	if cl.Payload == b.enrollment && json.Unmarshal([]byte(cl.Payload), &payload) == nil && payload.Model == c.model {
		b.consolidationPayload = payload
	}
	return &b, nil
}

// Read a consistent bounded page, including only vectors for the configured
// model. The caller releases SQLite before clustering or doing any model I/O.
func (q *Queue) LoadConsolidation(ctx context.Context, b *ConsolidationBatch) error {
	if q.consolidation == nil || !b.Valid() {
		return ErrLostClaim
	}
	return q.learnFence(ctx, func(tx *sql.Tx) error {
		return q.consolidation.readPage(ctx, tx, b)
	}, nil)
}

func (c *consolidationQueue) readPage(ctx context.Context, tx *sql.Tx, b *ConsolidationBatch) error {
	err := tx.QueryRowContext(ctx, "SELECT COALESCE((SELECT value FROM meta WHERE key=?),?)", consolidationLast+b.Topic, epoch).Scan(&b.checkpoint)
	if err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, churnCount, b.checkpoint, b.checkpoint, b.Topic).Scan(&b.Changed, &b.latest, &b.total); err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, selectPage, b.Topic, c.cfg.Limit)
	if err != nil {
		return err
	}
	defer rows.Close()
	b.Page = nil
	var ids []any
	for rows.Next() {
		m, err := scanMemory(rows)
		if err != nil {
			return err
		}
		m.Accessed = nil // Foreground touches do not change a proposal.
		b.Page = append(b.Page, m)
		ids = append(ids, m.ID)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	b.NoOp = len(ids) < 2 || (!b.Continuation && b.Changed < c.cfg.MinChanged)
	if b.NoOp || c.vectorModel == "" {
		return nil
	}
	b.Vectors = map[string][]float32{}
	args := append(ids, c.vectorModel)
	vectors, err := tx.QueryContext(ctx, "SELECT memory_id,dim,vector FROM memory_embeddings WHERE memory_id IN ("+placeholders(len(ids))+") AND model=?", args...)
	if err != nil {
		return err
	}
	defer vectors.Close()
	for vectors.Next() {
		var id string
		var dim int
		var raw []byte
		if err := vectors.Scan(&id, &dim, &raw); err != nil {
			return err
		}
		v, err := decodeVector(raw, dim)
		if err != nil {
			return err
		}
		b.Vectors[id] = v
	}
	return vectors.Err()
}

type ConsolidationCounts struct {
	Pending   int   `json:"pending"`
	Running   int   `json:"running"`
	Failed    int   `json:"failed"`
	Recovered int64 `json:"recovered"`
}

func (q *Queue) ConsolidationCounts(ctx context.Context) (ConsolidationCounts, error) {
	out := ConsolidationCounts{Recovered: q.consolidation.recovered}
	err := q.store.db.QueryRowContext(ctx, `SELECT count(*) FILTER(WHERE j.status='pending'),
        count(*) FILTER(WHERE j.status='running'),count(*) FILTER(WHERE j.status='failed')`+ownedConsolidations).Scan(&out.Pending, &out.Running, &out.Failed)
	return out, err
}

// ConsolidationWeek includes Python history. Both runtimes use the same
// session ID, so the existing (session_id,created_at) index bounds status I/O.
func (s *Snapshot) ConsolidationWeek(ctx context.Context, now time.Time) (map[string]int, error) {
	var passes, noOps, merged int
	err := s.db.QueryRowContext(ctx, `SELECT count(*),
        coalesce(sum(CASE WHEN json_valid(metadata_json) THEN json_extract(metadata_json,'$.no_op') END),0),
        coalesce(sum(CASE WHEN json_valid(metadata_json) THEN json_extract(metadata_json,'$.merged') END),0)
        FROM events WHERE session_id='consolidation' AND event_type='consolidation.pass' AND created_at>=?`, ISOTime(now.Add(-7*24*time.Hour))).Scan(&passes, &noOps, &merged)
	return map[string]int{"passes": passes, "no_ops": noOps, "merges": merged}, err
}

package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

const (
	compressionCursor = "event_compression_cursor"
	compressionDone   = "event_compression_done"
	backfillCursor    = "vector_backfill_cursor:"
	purgeSelection    = `SELECT j.id,j.created_at,m.key FROM jobs j JOIN meta m ON
        (j.job_type='learn_interaction' AND m.key IN (?||j.id,?||j.id))
        OR (j.job_type='refresh_topic_summary' AND m.key=?||j.id)
        OR (j.job_type='consolidate_topic' AND m.key=?||j.id)
        WHERE j.status='done' AND j.id>? AND julianday(j.created_at)<=julianday(?)
        ORDER BY j.id LIMIT ?`
	legacyEvents = `SELECT id,CASE WHEN length(CAST(content AS BLOB))<=? THEN content END
        FROM events WHERE content_blob IS NULL AND length(content)>2048
        AND id>COALESCE((SELECT value FROM meta WHERE key=?),'')
        AND NOT EXISTS(SELECT 1 FROM meta WHERE key=?)
        ORDER BY id LIMIT ?`
	compressEvent  = `UPDATE events SET content='',content_blob=? WHERE id=? AND content_blob IS NULL AND content=?`
	missingVectors = ` FROM memories m LEFT JOIN memory_embeddings e ON e.memory_id=m.id AND e.model=?
        WHERE m.status='active' AND e.memory_id IS NULL `
)

var errMaintenanceOff = errors.New("maintenance disabled")

// PurgeDone deletes only enrolled jobs. Never infer ownership from payload,
// age or status alone. Keep durable request-level replay protection.
func (q *Queue) PurgeDone(ctx context.Context, cutoff time.Time, after string) (next string, deleted int, more bool, err error) {
	if !q.maintenance {
		return "", 0, false, errMaintenanceOff
	}
	err = q.learnFence(ctx, func(tx *sql.Tx) error {
		rows, e := tx.QueryContext(ctx, purgeSelection, learnEligiblePrefix, evolveEligiblePrefix, summaryDone, consolidationKey, after, ISOTime(cutoff), maintenanceBatch)
		if e != nil {
			return e
		}
		defer rows.Close()
		type entry struct{ id, stamp, key string }
		var batch []entry
		for rows.Next() {
			var r entry
			if e := rows.Scan(&r.id, &r.stamp, &r.key); e != nil {
				return e
			}
			batch = append(batch, r)
		}
		if e := rows.Err(); e != nil {
			return e
		}
		more = len(batch) == maintenanceBatch
		for _, r := range batch {
			next = r.id
			if !withinCutoff(r.stamp, cutoff, false) {
				continue
			}
			if e := fenceRows(ctx, tx, "DELETE FROM jobs WHERE id=? AND status='done'", r.id); e != nil {
				return e
			}
			if e := fenceRows(ctx, tx, "DELETE FROM meta WHERE key=?", r.key); e != nil {
				return e
			}
			deleted++
		}
		return nil
	}, nil)
	if err != nil {
		return after, 0, false, err
	}
	return
}

// CompressBatch shares the Python cursor and done marker. Release SQLite
// before doing XZ work. Advance the cursor only alongside the guarded writes.
func (q *Queue) CompressBatch(ctx context.Context) (int, error) {
	if !q.maintenance {
		return 0, errMaintenanceOff
	}
	rows, err := q.store.db.QueryContext(ctx, legacyEvents, maxEventBytes, compressionCursor, compressionDone, maintenanceBatch)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	type event struct {
		id, content string
		blob        []byte
	}
	var batch []event
	size := 0
	for rows.Next() {
		var r event
		if err := rows.Scan(&r.id, &r.content); err != nil {
			return 0, err
		}
		batch = append(batch, r)
		size += len(r.content)
		if size >= 8<<20 {
			break
		}
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(batch) == 0 {
		_, err = q.store.db.ExecContext(ctx, "INSERT OR IGNORE INTO meta(key,value) VALUES(?,'1')", compressionDone)
		return 0, err
	}
	for i := range batch {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		_, blob, err := EncodeEvent(batch[i].content)
		if err != nil {
			return 0, err
		}
		batch[i].blob = blob
	}
	err = q.learnFence(ctx, func(tx *sql.Tx) error {
		for _, r := range batch {
			if err := fenceRows(ctx, tx, compressEvent, r.blob, r.id, r.content); err != nil {
				return err
			}
		}
		_, err := tx.ExecContext(ctx, putMeta, compressionCursor, batch[len(batch)-1].id)
		return err
	}, nil)
	if err != nil {
		return 0, err
	}
	return len(batch), nil
}

// BackfillPass belongs to one worker. Resume after the durable cursor,
// then wrap once to catch random IDs inserted below it since the last run.
type BackfillPass struct {
	model, start, after, upper string
	ids                        []string
}

func (q *Queue) BeginBackfill(ctx context.Context, model string) (*BackfillPass, error) {
	if !q.maintenance {
		return nil, errMaintenanceOff
	}
	p := &BackfillPass{model: model}
	err := q.store.db.QueryRowContext(ctx, "SELECT value FROM meta WHERE key=?", backfillCursor+model).Scan(&p.start)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	p.after = p.start
	return p, nil
}

func (p *BackfillPass) probe(ctx context.Context, db *sql.DB) error {
	rows, err := db.QueryContext(ctx, "SELECT m.id"+missingVectors+` AND m.id>? AND (?='' OR m.id<=?) ORDER BY m.id LIMIT 16`, p.model, p.after, p.upper, p.upper)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		p.ids = append(p.ids, id)
	}
	return rows.Err()
}

var ErrInvalidEmbedding = errors.New("empty, non-finite or incompatible embedding")

// BackfillOne embeds a single candidate without holding a connection. Check
// content, status and model again in the write transaction. A stale response
// cannot overwrite a concurrent refinement, supersession or successful fill.
func (q *Queue) BackfillOne(ctx context.Context, p *BackfillPass, stamp time.Time, embed func(context.Context, string) []float32) (wrote, done bool, err error) {
	if !q.maintenance {
		return false, false, errMaintenanceOff
	}
	for len(p.ids) == 0 {
		if err := p.probe(ctx, q.store.db); err != nil {
			return false, false, err
		}
		if len(p.ids) > 0 {
			break
		}
		if p.start == "" || p.upper != "" {
			return false, true, nil
		}
		p.after, p.upper = "", p.start
	}
	id := p.ids[0]
	var content string
	err = q.store.db.QueryRowContext(ctx, "SELECT m.content"+missingVectors+" AND m.id=?", p.model, id).Scan(&content)
	if errors.Is(err, sql.ErrNoRows) {
		p.after, p.ids = id, p.ids[1:]
		return false, false, nil
	}
	if err != nil {
		return false, false, err
	}
	vector := embed(ctx, content)
	if err := ctx.Err(); err != nil {
		return false, false, err
	}
	if len(vector) == 0 {
		return false, false, ErrInvalidEmbedding
	}
	err = q.learnFence(ctx, func(tx *sql.Tx) error {
		var current string
		err := tx.QueryRowContext(ctx, "SELECT m.content"+missingVectors+" AND m.id=?", p.model, id).Scan(&current)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if current != content {
			return nil
		}
		var mismatch bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM memory_embeddings e
            JOIN memories m ON m.id=e.memory_id WHERE e.model=? AND m.status='active' AND e.dim<>?)`, p.model, len(vector)).Scan(&mismatch); err != nil {
			return err
		}
		if mismatch {
			return ErrInvalidEmbedding
		}
		if err := writeEmbedding(ctx, tx, id, p.model, vector, ISOTime(stamp)); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, putMeta, backfillCursor+p.model, id); err != nil {
			return err
		}
		q.store.generation.Add(1)
		wrote = true
		return nil
	}, nil)
	if err != nil {
		return false, false, err
	}
	p.after, p.ids = id, p.ids[1:]
	return wrote, false, nil
}

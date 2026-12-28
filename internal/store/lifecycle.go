package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/aspotton/infinitum/internal/config"
)

const (
	maintenanceBatch = 200
	summaryDone      = "go_summary_done|"
	touchMemory      = `UPDATE memories SET last_accessed_at=? WHERE id=? AND status='active'
		AND (last_accessed_at IS NULL OR last_accessed_at<?)`
	archiveMemory = `UPDATE memories SET status='archived',updated_at=? WHERE id=? AND status='active'`
)

// OpenQueueMaintenance runs every additional schema check before any queue
// recovery writes. Existing jobs, evolution, trigger and exclusive writer
// checks remain the responsibility of the selected queue constructor.
func (s *Snapshot) OpenQueueMaintenance(ctx context.Context, cfg config.Summaries) (q *Queue, prepared, learned int64, err error) {
	if !s.recording {
		return nil, 0, 0, errors.New("maintenance requires a writable copy")
	}
	for _, stmt := range []string{touchMemory, archiveMemory, putMeta, legacyEvents, compressEvent, purgeSelection, "SELECT m.content" + missingVectors, `DELETE FROM jobs WHERE id=?`} {
		rows, e := s.db.QueryContext(ctx, "EXPLAIN "+stmt, make([]any, strings.Count(stmt, "?"))...)
		if e != nil {
			return nil, 0, 0, fmt.Errorf("incompatible maintenance schema: %w", e)
		}
		if e = rows.Close(); e != nil {
			return nil, 0, 0, e
		}
	}
	if cfg.Run {
		q, prepared, learned, err = s.OpenQueueSummaries(ctx, cfg)
	} else {
		q, prepared, learned, err = s.OpenQueueEvolution(ctx)
	}
	if err == nil {
		q.maintenance = true
	}
	return
}

func (q *Queue) Accesses() uint64 { return q.store.AccessVersion() }

// The SQL prefilter uses UTC instants. SQLite rounds Julian days to the
// millisecond, so check the exact cutoff in Go before retiring any row.
func withinCutoff(value string, cutoff time.Time, inclusive bool) bool {
	for _, format := range []string{time.RFC3339Nano, "2006-01-02T15:04:05", "2006-01-02 15:04:05", "2006-01-02"} {
		if t, err := time.Parse(format, value); err == nil {
			return t.Before(cutoff) || (inclusive && t.Equal(cutoff))
		}
	}
	return false
}

// RetireEpisodes archives weak, inactive episodes without destroying
// evidence. Selection, removal from FTS and invalidation of summary text
// are serialized with foreground touches and concurrent learning commits.
func (q *Queue) RetireEpisodes(ctx context.Context, cutoff, stamp, now time.Time, model string) (int, error) {
	if !q.maintenance {
		return 0, errMaintenanceOff
	}
	var n int
	err := q.learnFence(ctx, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `SELECT id,topic,updated_at,COALESCE(last_accessed_at,created_at)
			FROM memories WHERE status='active' AND memory_type='episodic' AND observation_count<2
			AND julianday(updated_at)<=julianday(?) AND julianday(COALESCE(last_accessed_at,created_at))<=julianday(?)
			ORDER BY updated_at,id LIMIT ?`, ISOTime(cutoff), ISOTime(cutoff), maintenanceBatch)
		if err != nil {
			return err
		}
		defer rows.Close()
		type target struct{ id, topic string }
		var targets []target
		for rows.Next() {
			var m target
			var updated, last string
			if err := rows.Scan(&m.id, &m.topic, &updated, &last); err != nil {
				return err
			}
			if withinCutoff(updated, cutoff, true) && withinCutoff(last, cutoff, true) {
				targets = append(targets, m)
			}
		}
		if err := rows.Err(); err != nil {
			return err
		}
		topics := map[string]bool{}
		at := ISOTime(stamp)
		for _, m := range targets {
			if err := fenceRows(ctx, tx, archiveMemory, at, m.id); err != nil {
				return err
			}
			if q.store.FTS {
				if _, err := tx.ExecContext(ctx, deleteFTSMemory, m.id); err != nil {
					return err
				}
			}
			if err := q.dirtyMemory(ctx, tx, m.topic, m.id, at); err != nil {
				return err
			}
			topics[m.topic] = true
		}
		for topic := range topics {
			if err := q.refreshTopic(ctx, tx, topic, at, model, now, true); err != nil {
				return err
			}
		}
		n = len(targets)
		if n > 0 {
			q.store.generation.Add(1)
		}
		return nil
	}, nil)
	if err != nil {
		return 0, err
	}
	return n, nil
}

// AccessVersion changes only on committed touches. Access time affects the
// episodic duplicate check and returned memory detail, but not ranking.
func (s *Snapshot) AccessVersion() uint64 { return s.accesses.Load() }

// RefreshAccess updates the small result set after scoring cached candidates.
// Never mutate the shared scan index or rebuild it for a foreground touch.
func (s *Snapshot) RefreshAccess(ctx context.Context, memories []*Memory) error {
	for batch := range slices.Chunk(memories, 500) {
		args := make([]any, len(batch))
		byID := make(map[string]*Memory, len(batch))
		for i, m := range batch {
			args[i], byID[m.ID] = m.ID, m
		}
		rows, err := s.db.QueryContext(ctx, "SELECT id,last_accessed_at FROM memories WHERE id IN ("+placeholders(len(batch))+")", args...)
		if err != nil {
			return err
		}
		for rows.Next() {
			var id string
			var stamp *string
			if err := rows.Scan(&id, &stamp); err != nil {
				rows.Close()
				return err
			}
			byID[id].Accessed = stamp
		}
		if err := rows.Err(); err != nil {
			return err
		}
	}
	return nil
}

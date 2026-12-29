package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
)

// MigrationReport is returned only after commit, checkpoint, standalone reopen
// and no-overwrite publication. The plan describes the input to this run.
type MigrationReport struct {
	Plan         MigrationPlan `json:"plan"`
	VerifiedRows int64         `json:"verified_source_rows"`
	Observations int64         `json:"observations_added"`
	Links        int64         `json:"observation_links_added"`
	Sessions     int64         `json:"sessions_attributed"`
	Indexed      int64         `json:"fts5_rows"`
}

// Migrate imports into an entirely new file. Reading the attached database
// and checking the copy inside the same transaction pins one SQLite snapshot,
// including committed WAL frames. No runtime or job recovery is started.
func Migrate(ctx context.Context, source, dest string) (MigrationReport, error) {
	var r MigrationReport
	abs, err := existing(source)
	if err != nil {
		return r, err
	}
	err = buildStore(ctx, dest, func(tx *sql.Tx) error {
		plan, tables, err := planMigration(ctx, tx, abs)
		if err != nil {
			return fmt.Errorf("migration preflight: %w", err)
		}
		r.Plan = plan
		for _, t := range tables {
			cols := "rowid," + strings.Join(t.columns, ",")
			stmt := "INSERT INTO main." + t.name + " (" + cols + ") SELECT " + cols + " FROM prior." + t.name + " ORDER BY rowid"
			result, err := tx.ExecContext(ctx, stmt)
			if err != nil {
				return fmt.Errorf("copy %s: %w", t.name, err)
			}
			n, err := result.RowsAffected()
			if err != nil || n != plan.Rows[t.name] {
				return fmt.Errorf("incomplete copy of %s", t.name)
			}
		}
		if err := backfillEvidence(ctx, tx, &r); err != nil {
			return fmt.Errorf("backfill evidence: %w", err)
		}
		if err := indexActive(ctx, tx, &r); err != nil {
			return fmt.Errorf("rebuild FTS5: %w", err)
		}
		for _, t := range tables {
			if err := t.verify(ctx, tx, plan.Attribute); err != nil {
				return err
			}
			r.VerifiedRows += plan.Rows[t.name]
		}
		return checkDatabase(ctx, tx, "main")
	})
	if err != nil {
		return MigrationReport{}, err
	}
	return r, nil
}

// Verify every original value by rowid, including storage class. The only
// permitted changes to existing rows are Python's one-time session attribution
// and its marker. Compare those with the exact expected values too.
func (t importTable) verify(ctx context.Context, tx *sql.Tx, attribute bool) error {
	var match []string
	for _, col := range t.columns {
		expected := "src." + col
		if attribute && t.name == "memory_observations" && col == "session_id" {
			expected = "coalesce(src.session_id," + earliestSession("src.id") + ")"
		}
		if attribute && t.name == "meta" && col == "value" {
			expected = "CASE WHEN src.key='" + sessionBackfillKey + "' THEN '1' ELSE src.value END"
		}
		match = append(match, "dst."+col+" IS ("+expected+") AND typeof(dst."+col+")=typeof("+expected+")")
	}
	stmt := "SELECT EXISTS(SELECT 1 FROM prior." + t.name + " src LEFT JOIN main." + t.name +
		" dst ON dst.rowid=src.rowid WHERE dst.rowid IS NULL OR NOT (" + strings.Join(match, " AND ") + "))"
	var mismatch bool
	if err := tx.QueryRowContext(ctx, stmt).Scan(&mismatch); err != nil {
		return fmt.Errorf("verify %s: %w", t.name, err)
	}
	if mismatch {
		return fmt.Errorf("copied row differs in %s", t.name)
	}
	return nil
}

func legacyFingerprint(id string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte("legacy|"+id)))
}

// Follow database.py::_backfill_observations. Page by rowid to keep memory
// bounded, closing each read cursor before inserting evidence on this connection.
func addLegacy(ctx context.Context, tx *sql.Tx, expected int64) (int64, error) {
	if expected == 0 {
		return 0, nil
	}
	stmt, err := tx.PrepareContext(ctx, `INSERT INTO main.memory_observations
	    (id,memory_id,observed_at,evidence_type,evidence_weight,confidence,fingerprint)
	    SELECT ?,id,created_at,'legacy',0.5,confidence,? FROM main.memories WHERE id=?`)
	if err != nil {
		return 0, err
	}
	defer stmt.Close()
	var count int64
	next := int64(math.MinInt64)
	for count < expected {
		rows, err := tx.QueryContext(ctx, `SELECT m.rowid,m.id FROM main.memories m WHERE m.rowid>=?
		    AND NOT EXISTS(SELECT 1 FROM main.memory_observations o WHERE o.memory_id=m.id)
		    ORDER BY m.rowid LIMIT 256`, next)
		if err != nil {
			return 0, err
		}
		var ids []string
		var last int64
		for rows.Next() {
			var id string
			if err = rows.Scan(&last, &id); err != nil {
				rows.Close()
				return 0, err
			}
			ids = append(ids, id)
		}
		if err = rows.Err(); err != nil {
			return 0, err
		}
		if len(ids) == 0 {
			break
		}
		for _, id := range ids {
			fp := legacyFingerprint(id)
			// Stable across independent migrations of the same backup. Existing
			// IDs always win: a collision aborts the entire unpublished copy.
			if _, err = stmt.ExecContext(ctx, "obs_"+fp[:32], fp, id); err != nil {
				return 0, err
			}
			count++
		}
		if last == math.MaxInt64 {
			break
		}
		next = last + 1
	}
	if count != expected {
		return 0, errors.New("legacy observation count changed")
	}
	return count, nil
}

func earliestSession(id string) string {
	return `(SELECT e.session_id FROM main.memory_observation_sources s
	    JOIN main.events e ON e.id=s.event_id WHERE s.observation_id=` + id + ` ORDER BY e.created_at,e.id LIMIT 1)`
}

func backfillEvidence(ctx context.Context, tx *sql.Tx, r *MigrationReport) error {
	var err error
	r.Observations, err = addLegacy(ctx, tx, r.Plan.Legacy)
	if err != nil {
		return err
	}
	// Never extend a historical observation that already has evidence links.
	res, err := tx.ExecContext(ctx, `INSERT INTO main.memory_observation_sources(observation_id,event_id)
	    SELECT o.id,s.event_id FROM main.memory_observations o
	    JOIN main.memory_sources s ON s.memory_id=o.memory_id
	    WHERE o.evidence_type='legacy' AND NOT EXISTS
	    (SELECT 1 FROM main.memory_observation_sources x WHERE x.observation_id=o.id)`)
	if err != nil {
		return err
	}
	r.Links, err = res.RowsAffected()
	if err != nil || !r.Plan.Attribute {
		return err
	}
	res, err = tx.ExecContext(ctx, `UPDATE main.memory_observations SET session_id=`+earliestSession("memory_observations.id")+`
	    WHERE session_id IS NULL AND EXISTS
	    (SELECT 1 FROM main.memory_observation_sources x WHERE x.observation_id=memory_observations.id)`)
	if err != nil {
		return err
	}
	r.Sessions, err = res.RowsAffected()
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, putMeta, sessionBackfillKey, "1")
	return err
}

func indexActive(ctx context.Context, tx *sql.Tx, r *MigrationReport) error {
	// The old FTS index may be stale. Only active memories are authoritative.
	if _, err := tx.ExecContext(ctx, `INSERT INTO main.memories_fts(memory_id,content,topic)
	    SELECT id,content,topic FROM main.memories WHERE status='active' ORDER BY rowid`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO main.memories_fts(memories_fts) VALUES('integrity-check')`); err != nil {
		return err
	}
	var unmatched int64
	err := tx.QueryRowContext(ctx, `SELECT count(*),count(*) FILTER(WHERE m.id IS NULL OR m.status<>'active'
	    OR f.content IS NOT m.content OR f.topic IS NOT m.topic) FROM main.memories_fts f
	    LEFT JOIN main.memories m ON f.memory_id=m.id`).Scan(&r.Indexed, &unmatched)
	if err != nil {
		return err
	}
	if r.Indexed != r.Plan.Active || unmatched != 0 {
		return errors.New("FTS5 differs from active memories")
	}
	return nil
}

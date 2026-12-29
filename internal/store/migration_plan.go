package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
)

const sessionBackfillKey = "observation_session_backfill_done"

// MigrationPlan contains schema names and aggregate counts only. No payloads,
// paths, topic names, session IDs or job types supplied by the source escape.
type MigrationPlan struct {
	AddColumns    []string         `json:"add_columns"`
	CreateTables  []string         `json:"create_tables"`
	CreateIndexes []string         `json:"create_indexes"`
	SourceFTS     bool             `json:"source_fts5"`
	Rows          map[string]int64 `json:"source_rows"`
	Active        int64            `json:"active_memories"`
	Legacy        int64            `json:"missing_observations"`
	Attribute     bool             `json:"run_session_backfill"`
	Backlog       JobInventory     `json:"jobs"`
}

// Enrollment is reported, never granted, by migration. Requeue and claim
// validation remain the responsibility of the original runtime and mode.
type JobInventory struct {
	Pending     int64 `json:"pending"`
	Running     int64 `json:"running"`
	Preparation int64 `json:"staged_or_preparing"`
	Failed      int64 `json:"failed_or_prepare_failed"`
	Enrolled    int64 `json:"pending_or_running_with_go_marker"`
	Unenrolled  int64 `json:"pending_or_running_without_go_marker"`
}

func inventory(ctx context.Context, tx *sql.Tx, hasMeta bool) (JobInventory, error) {
	var j JobInventory
	marker := "0"
	if hasMeta {
		marker = `EXISTS (SELECT 1 FROM prior.meta m WHERE
		    (j.job_type='learn_interaction' AND m.key IN ('` + learnEligiblePrefix + `'||j.id,'` + evolveEligiblePrefix + `'||j.id))
		    OR (j.job_type='refresh_topic_summary' AND m.key='` + summaryJob + `'||j.id)
		    OR (j.job_type='consolidate_topic' AND m.key='` + consolidationKey + `'||j.id))`
	}
	err := tx.QueryRowContext(ctx, `SELECT count(*) FILTER(WHERE status='pending'),
		count(*) FILTER(WHERE status='running'),
		count(*) FILTER(WHERE status IN ('staged','preparing')),
		count(*) FILTER(WHERE status IN ('failed','prepare_failed')),
		count(*) FILTER(WHERE status IN ('pending','running') AND `+marker+`)
		FROM prior.jobs j`).Scan(&j.Pending, &j.Running, &j.Preparation, &j.Failed, &j.Enrolled)
	j.Unenrolled = j.Pending + j.Running - j.Enrolled
	return j, err
}

func checkDatabase(ctx context.Context, tx *sql.Tx, schema string) error {
	var result string
	if err := tx.QueryRowContext(ctx, "PRAGMA "+schema+".quick_check(1)").Scan(&result); err != nil {
		return err
	}
	if result != "ok" {
		return fmt.Errorf("%s database failed SQLite quick_check", schema)
	}
	rows, err := tx.QueryContext(ctx, "PRAGMA "+schema+".foreign_key_check")
	if err != nil {
		return err
	}
	defer rows.Close()
	if rows.Next() {
		return fmt.Errorf("%s database has broken foreign keys", schema)
	}
	return rows.Err()
}

func planMigration(ctx context.Context, tx *sql.Tx, source string) (MigrationPlan, []importTable, error) {
	// main is the pristine schema. ATTACH an explicitly read-only source in
	// the same transaction, so discovery and copy see one committed WAL view.
	var p MigrationPlan
	if _, err := tx.ExecContext(ctx, "ATTACH DATABASE ? AS prior", uri(source, "mode=ro")); err != nil {
		return p, nil, err
	}
	p.AddColumns = []string{}
	p.CreateTables = []string{}
	p.CreateIndexes = []string{}
	tables, err := planLayout(ctx, tx, &p)
	if err != nil {
		return p, nil, err
	}
	if err = checkDatabase(ctx, tx, "prior"); err != nil {
		return p, nil, err
	}
	p.Rows = map[string]int64{}
	for _, table := range tables {
		var count int64
		if err = tx.QueryRowContext(ctx, "SELECT count(*) FROM prior."+table.name).Scan(&count); err != nil {
			return p, nil, err
		}
		// Every shipped table starts with a key. SQLite permits NULL even in
		// a TEXT PRIMARY KEY unless NOT NULL is separately specified.
		var missing bool
		if err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM prior."+table.name+" WHERE "+table.columns[0]+" IS NULL)").Scan(&missing); err != nil {
			return p, nil, err
		}
		if missing {
			return p, nil, fmt.Errorf("null key in %s", table.name)
		}
		p.Rows[table.name] = count
	}
	if err = tx.QueryRowContext(ctx, "SELECT count(*) FROM prior.memories WHERE status='active'").Scan(&p.Active); err != nil {
		return p, nil, err
	}
	hasMeta := !slices.Contains(p.CreateTables, "meta")
	if p.Backlog, err = inventory(ctx, tx, hasMeta); err != nil {
		return p, nil, err
	}
	p.Legacy = p.Rows["memories"]
	if !slices.Contains(p.CreateTables, "memory_observations") {
		err = tx.QueryRowContext(ctx, `SELECT count(*) FROM prior.memories m WHERE NOT EXISTS
		    (SELECT 1 FROM prior.memory_observations o WHERE o.memory_id=m.id)`).Scan(&p.Legacy)
		if err != nil {
			return p, nil, err
		}
	}
	p.Attribute = true
	if hasMeta {
		err = tx.QueryRowContext(ctx, `SELECT NOT EXISTS(SELECT 1 FROM prior.meta WHERE key=? AND value<>'')`, sessionBackfillKey).Scan(&p.Attribute)
		if err != nil {
			return p, nil, err
		}
	}
	var invalid bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM prior.memory_embeddings
	    WHERE typeof(dim)<>'integer' OR dim<0 OR typeof(vector)<>'blob' OR length(vector)<>4*dim)`).Scan(&invalid); err != nil {
		return p, nil, err
	}
	if invalid {
		return p, nil, errors.New("invalid stored embedding dimensions or storage type")
	}
	if !slices.Contains(p.AddColumns, "events.content_blob") {
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM prior.events WHERE content_blob IS NOT NULL
		    AND (typeof(content_blob)<>'blob' OR length(content_blob)<2 OR substr(content_blob,1,1)<>x'01'))`).Scan(&invalid); err != nil {
			return p, nil, err
		}
		if invalid {
			return p, nil, errors.New("invalid stored event codec header")
		}
	}
	return p, tables, nil
}

// CheckMigration performs the same preflight against a disposable in-memory
// reference schema. No migration or model calls run in this mode.
func CheckMigration(ctx context.Context, source string) (MigrationPlan, error) {
	return checkMigration(ctx, source, nil)
}

// An optional read-only inspection sees exactly the database view whose
// schema, keys and storage were validated, including committed WAL frames.
func checkMigration(ctx context.Context, source string, inspect func(*sql.Tx, MigrationPlan) error) (MigrationPlan, error) {
	var p MigrationPlan
	abs, err := existing(source)
	if err != nil {
		return p, err
	}
	db, err := sql.Open("sqlite", "file::memory:?cache=private&_pragma=trusted_schema(0)")
	if err != nil {
		return p, err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return p, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, initialSchema); err != nil {
		return p, err
	}
	if _, err = tx.ExecContext(ctx, "PRAGMA query_only=ON"); err != nil {
		return p, err
	}
	p, _, err = planMigration(ctx, tx, abs)
	if err == nil && inspect != nil {
		err = inspect(tx, p)
	}
	return p, err
}

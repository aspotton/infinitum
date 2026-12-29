package store

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMigrateHistoricalEvidence(t *testing.T) {
	path, db := migrationSource(t, oldSchema()+`
		INSERT INTO events(id,session_id,event_type,created_at) VALUES
		    ('z','late','message.user','2023'),('a','first','message.user','2023');
		INSERT INTO memories(rowid,id,memory_type,content,observation_count,created_at,updated_at,superseded_by,status)
		  VALUES(-2,'one','fact','café',7,'2023','2024',NULL,'active'),
		        (0,'old','fact','archive',3,'2023','2025','one','superseded');
		INSERT INTO memory_sources VALUES('one','z'),('one','a');
		WITH RECURSIVE ids(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM ids WHERE i<520)
		INSERT INTO memories(id,memory_type,content,created_at,updated_at) SELECT 'm'||i,'fact','sample','2024','2024' FROM ids;`)
	ctx := t.Context()
	dest := filepath.Join(t.TempDir(), "first.db")
	r, err := Migrate(ctx, path, dest)
	if err != nil {
		t.Fatal(err)
	}
	if r.Observations != 522 || r.Links != 2 || r.Sessions != 1 || r.Indexed != 521 || r.VerifiedRows != 526 {
		t.Fatalf("%+v", r)
	}
	var count int
	if err := db.QueryRow("SELECT count(*) FROM sqlite_schema WHERE name='meta'").Scan(&count); err != nil || count != 0 {
		t.Fatal("modified source", count, err)
	}
	check, err := Open(dest)
	if err != nil {
		t.Fatal(err)
	}
	defer check.Close()
	for _, stmt := range []string{
		`SELECT count(*) FROM memories WHERE rowid=-2 AND id='one' AND observation_count=7 AND updated_at='2024' AND observed_at IS NULL`,
		`SELECT count(*) FROM memories WHERE rowid=0 AND id='old' AND status='superseded' AND superseded_by='one'`,
		`SELECT count(*) FROM memory_observations WHERE memory_id='one' AND evidence_type='legacy' AND evidence_weight=0.5 AND session_id='first'`,
		`SELECT count(*) FROM memory_observations WHERE memory_id='old' AND session_id IS NULL`,
		`SELECT count(*) FROM memories_fts WHERE memories_fts MATCH 'cafe OR archive'`,
	} {
		if err := check.db.QueryRow(stmt).Scan(&count); err != nil || count != 1 {
			t.Fatal(stmt, count, err)
		}
	}
	again, err := Migrate(ctx, dest, filepath.Join(t.TempDir(), "second.db"))
	if err != nil || again.Observations+again.Sessions+again.Links != 0 || again.Plan.Attribute ||
		len(again.Plan.AddColumns)+len(again.Plan.CreateTables)+len(again.Plan.CreateIndexes) != 0 {
		t.Fatal(again, err)
	}
}

func TestMigrationPinnedReadOnlySource(t *testing.T) {
	// A concurrent WAL commit after preflight must not become part of the
	// snapshot being copied. The attached file itself must reject writes.
	path, db := migrationSource(t, "PRAGMA journal_mode=WAL;"+initialSchema)
	ctx := t.Context()
	err := buildStore(ctx, filepath.Join(t.TempDir(), "out.db"), func(tx *sql.Tx) error {
		if _, _, err := planMigration(ctx, tx, path); err != nil {
			return err
		}
		if _, err := db.Exec("INSERT INTO meta VALUES('after','latest')"); err != nil {
			return err
		}
		var count int
		if err := tx.QueryRow("SELECT count(*) FROM prior.meta").Scan(&count); err != nil {
			return err
		}
		if count != 0 {
			return errors.New("prior snapshot changed during migration")
		}
		if _, err := tx.Exec("INSERT INTO prior.meta VALUES('test','ignored')"); err == nil || !strings.Contains(err.Error(), "readonly") {
			return errors.New("attached input not read-only")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestMigrationRollbackAndRefusal(t *testing.T) {
	ctx := t.Context()
	path, db := migrationSource(t, initialSchema+`
	    INSERT INTO memories(id,memory_type,content,created_at,updated_at)
	        VALUES('a','fact','ok','2023','2024'),('b','fact','test','2024','2024');
	    INSERT INTO memory_observations(id,memory_id,observed_at,evidence_type,fingerprint)
	        VALUES('obs1','a','2024','test','COLLISION');`)
	dir := t.TempDir()
	dest := filepath.Join(dir, "migrated.db")
	// Force a UNIQUE failure after initial copy, before any publication.
	if _, err := db.Exec("UPDATE memory_observations SET fingerprint=?", legacyFingerprint("b")); err != nil {
		t.Fatal(err)
	}
	if _, err := Migrate(ctx, path, dest); err == nil || !strings.Contains(err.Error(), "backfill evidence") {
		t.Fatal(err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatal(entries, err)
	}
	if _, err := db.Exec("UPDATE memory_observations SET fingerprint='restored'"); err != nil {
		t.Fatal(err)
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	err := buildStore(cancelCtx, dest, func(tx *sql.Tx) error {
		if _, err := tx.Exec("INSERT INTO main.meta VALUES('key','value')"); err != nil {
			return err
		}
		cancel()
		return cancelCtx.Err()
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatal(entries, err)
	}
	if _, err = Migrate(ctx, path, dest); err != nil {
		t.Fatal("retry", err)
	}
	for _, target := range []string{path, dest} {
		if _, err = Migrate(ctx, path, target); err == nil {
			t.Fatal("overwrote", target)
		}
	}
}

func TestMigrationDetectsRowMutation(t *testing.T) {
	ctx := t.Context()
	path, _ := migrationSource(t, initialSchema+`INSERT INTO jobs(id,job_type,status,payload_json,created_at,run_after)
	    VALUES('j','learn_interaction','pending','{}','past','past')`)
	dest := filepath.Join(t.TempDir(), "out.db")
	err := buildStore(ctx, dest, func(tx *sql.Tx) error {
		_, tables, err := planMigration(ctx, tx, path)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(`INSERT INTO main.jobs SELECT * FROM prior.jobs; UPDATE main.jobs SET status='done'`); err != nil {
			return err
		}
		for _, table := range tables {
			if table.name == "jobs" {
				return table.verify(ctx, tx, false)
			}
		}
		return errors.New("jobs absent")
	})
	if err == nil || !strings.Contains(err.Error(), "row differs in jobs") {
		t.Fatal(err)
	}
	if _, err = os.Stat(dest); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
}

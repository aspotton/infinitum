package store

import (
	"bytes"
	"database/sql"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func migrationSource(t *testing.T, schema string) (string, *sql.DB) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "source ?mode=memory#1.db")
	db, err := sql.Open("sqlite", uri(path, "mode=rwc"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(1)
	if _, err = db.Exec(schema); err != nil {
		t.Fatal(err)
	}
	return path, db
}

// Mirror the nullable column additions, including old ALTER ordering.
func oldSchema() string {
	s := initialSchema
	for _, col := range []string{"user_id", "project_id", "cwd", "valid_from", "valid_until", "observed_at"} {
		s = strings.ReplaceAll(s, "    "+col+" TEXT,\n", "")
	}
	s = strings.Replace(s, ",\n    content_blob BLOB", "", 1)
	s = s[:strings.Index(s, "CREATE TABLE memory_observations")] + s[strings.Index(s, "CREATE TABLE memory_embeddings"):]
	return s[:strings.Index(s, "CREATE TABLE meta")]
}

func TestMigrationPreflight(t *testing.T) {
	ctx := t.Context()
	path, db := migrationSource(t, oldSchema())
	if _, err := db.Exec(`INSERT INTO memories(id,memory_type,content,created_at,updated_at) VALUES('m','fact','private','past','past')`); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := CheckMigration(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.AddColumns) != 10 || !slices.Equal(plan.CreateTables, []string{"memory_observations", "memory_observation_sources", "meta"}) ||
		len(plan.CreateIndexes) != 5 || plan.SourceFTS || !plan.Attribute || plan.Legacy != 1 || plan.Active != 1 {
		t.Fatal(plan)
	}
	if after, err := os.ReadFile(path); err != nil || !bytes.Equal(before, after) {
		t.Fatal("source changed", err)
	}
	if _, err := db.Exec(`ALTER TABLE events ADD COLUMN user_id TEXT;
	    ALTER TABLE memories ADD COLUMN valid_from TEXT;`); err != nil {
		t.Fatal(err)
	}
	if plan, err = CheckMigration(ctx, path); err != nil || len(plan.AddColumns) != 8 {
		t.Fatal(plan, err)
	}
}

func TestMigrationRejectsUnknownOrBrokenStores(t *testing.T) {
	for name, change := range map[string]string{
		"null-key":  "INSERT INTO meta VALUES(NULL,'value')",
		"unrelated": "CREATE TABLE other(n)",
		"required":  "DROP TABLE requests",
		"column":    "ALTER TABLE memories ADD COLUMN domain TEXT",
		"ledger":    "DROP TABLE memory_observation_sources",
		"trigger":   "CREATE TRIGGER hidden AFTER UPDATE ON jobs BEGIN SELECT 1; END",
		"view":      "CREATE VIEW derived AS SELECT * FROM jobs",
		"key":       "PRAGMA foreign_keys=OFF; INSERT INTO memory_sources VALUES('missing','missing')",
		"future":    "PRAGMA user_version=2",
		"app":       "PRAGMA application_id=99",
		"index":     "DROP INDEX idx_events_request; CREATE INDEX idx_events_request ON events(role)",
		"vector": `INSERT INTO memories(id,memory_type,content,created_at,updated_at) VALUES('m','fact','text','t','t');
		    INSERT INTO memory_embeddings VALUES('m','model',2,x'00000000','t')`,
		"blob": `INSERT INTO events(id,session_id,event_type,created_at,content_blob) VALUES('e','s','x','t',x'ff00')`,
	} {
		t.Run(name, func(t *testing.T) {
			path, _ := migrationSource(t, initialSchema+change)
			if _, err := CheckMigration(t.Context(), path); err == nil {
				t.Fatal("accepted invalid schema or data")
			}
			dest := filepath.Join(t.TempDir(), "target.db")
			if _, err := Migrate(t.Context(), path, dest); err == nil {
				t.Fatal("published invalid schema or data")
			}
			if _, err := os.Lstat(dest); !os.IsNotExist(err) {
				t.Fatal("destination exists", err)
			}
		})
	}
	for _, change := range [][2]string{{"user_id TEXT", "user_id BLOB"}, {"fingerprint TEXT NOT NULL UNIQUE", "fingerprint TEXT NOT NULL"}, {"'unicode61'", "'porter'"}} {
		path, _ := migrationSource(t, strings.ReplaceAll(initialSchema, change[0], change[1]))
		if _, err := CheckMigration(t.Context(), path); err == nil {
			t.Fatal("accepted modified definition", change)
		}
	}
}

func TestMigrationSeesWALAndJobMarkers(t *testing.T) {
	path, db := migrationSource(t, "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;"+initialSchema)
	if _, err := db.Exec(`INSERT INTO jobs(id,job_type,status,payload_json,created_at,run_after) VALUES
	('a','learn_interaction','pending','{}','t','t'),('b','learn_interaction','running','{}','t','t'),
	('c','refresh_topic_summary','pending','{}','t','t'),('d','consolidate_topic','pending','{}','t','t'),
	('e','go_prepare_interaction','staged','{}','t','t'),('f','unknown','pending','{}','t','t'),
	('g','learn_interaction','failed','{}','t','t');
	INSERT INTO meta VALUES('go_learn_eligible|a','1'),('go_evolve_eligible|a','r'),
	    ('go_summary_job|c','{}'),('go_consolidation_job|d','{}'),('observation_session_backfill_done','1')`); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(path + "-wal"); err != nil || info.Size() == 0 {
		t.Fatal("expected WAL", err)
	}
	p, err := CheckMigration(t.Context(), path)
	if err != nil || p.Backlog != (JobInventory{Pending: 4, Running: 1, Preparation: 1, Failed: 1, Enrolled: 3, Unenrolled: 2}) ||
		len(p.AddColumns)+len(p.CreateTables)+len(p.CreateIndexes) != 0 || !p.SourceFTS || p.Attribute {
		t.Fatal(p, err)
	}
}

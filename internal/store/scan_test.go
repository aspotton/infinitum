package store

import (
	"database/sql"
	"path/filepath"
	"testing"
)

// The scan ceiling has one home, so the truncation flag every consumer reads is
// decided here: one probe row past the ceiling is fetched and dropped, never
// scored. A store that exactly fills the ceiling read everything, which is the
// difference between a complete scan whose indexes a later selective request may
// reuse and a capped one that must not claim them.
func TestScanTruncationFlag(t *testing.T) {
	path := filepath.Join(t.TempDir(), "scan.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`CREATE TABLE memories(id TEXT PRIMARY KEY,memory_type,topic,content,status,importance,
		confidence,observation_count,created_at,updated_at,last_accessed_at,superseded_by,valid_from,
		valid_until,observed_at,metadata_json);
		CREATE TABLE events(id,user_id,project_id,cwd,content_blob);
		CREATE TABLE memory_observations(id,session_id);
		CREATE TABLE memory_sources(memory_id,event_id);`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`INSERT INTO memories(id,memory_type,topic,content,status,importance,confidence,
		observation_count,created_at,updated_at,metadata_json)
		SELECT printf('m%06d',x),'fact','t','c','active',.5,.5,1,'2026-01-01','2026-01-01','{}'
		FROM (WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<?) SELECT x FROM c)`,
		scanLimit)
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	rows, truncated, err := s.Candidates(nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != scanLimit || truncated {
		t.Fatalf("exact ceiling: %d rows, truncated=%t", len(rows), truncated)
	}
	if _, only, err := s.Candidates([]string{rows[0].Memory.ID}, false); err != nil || only {
		t.Fatalf("selective read claimed truncation: %v truncated=%t", err, only)
	}
	s.Close()

	db, err = sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(`INSERT INTO memories VALUES('zzz','fact','t','c','active',.5,.5,1,
		'2026-01-01','2026-01-01',null,null,null,null,null,'{}')`); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	rows, truncated, err = s.Candidates(nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != scanLimit || !truncated {
		t.Fatalf("one row past the ceiling: %d rows, truncated=%t", len(rows), truncated)
	}
}

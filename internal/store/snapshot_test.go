package store

import (
	"bytes"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Keep a live writer and uncheckpointed WAL frames while copying. Include
// URI metacharacters so a path cannot override mode=ro or select another DB.
func TestSnapshotWAL(t *testing.T) {
	dir := t.TempDir()
	live := filepath.Join(dir, "a ?mode=rwc #1.db")
	dest := filepath.Join(dir, "test ?x.db")
	db, err := sql.Open("sqlite", uri(live, "mode=rwc"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = db.Exec(`PRAGMA journal_mode=WAL;
        PRAGMA wal_autocheckpoint=0;
        CREATE TABLE memories(valid_until TEXT);
        CREATE TABLE events(content_blob BLOB);
        CREATE TABLE memory_observations(session_id TEXT);
        CREATE TABLE jobs(status TEXT);
        INSERT INTO jobs VALUES('running');
        CREATE VIRTUAL TABLE memories_fts USING fts5(content, tokenize='unicode61');
        INSERT INTO memories_fts VALUES('café');`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(live + "-wal"); err != nil {
		t.Fatal(err)
	}
	if s, err := Open(live); err == nil {
		s.Close()
		t.Fatal("accepted a live database")
	}
	if err = Backup(t.Context(), live, dest); err != nil {
		t.Fatal(err)
	}
	if err = Backup(t.Context(), live, dest); err == nil {
		t.Fatal("overwrote destination")
	}
	info, err := os.Stat(dest)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("non-private snapshot %v %v", info, err)
	}
	before, err := os.ReadFile(dest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("UPDATE jobs SET status='done'"); err != nil {
		t.Fatal(err)
	}
	s, err := Open(dest)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if !s.FTS {
		t.Fatal("missing FTS")
	}
	var status string
	err = s.db.QueryRow("SELECT status FROM jobs").Scan(&status)
	if err != nil || status != "running" {
		t.Fatalf("WAL change missing or job mutated: %q %v", status, err)
	}
	var hits int
	err = s.db.QueryRow("SELECT count(*) FROM memories_fts WHERE memories_fts MATCH 'cafe'").Scan(&hits)
	if err != nil || hits != 1 {
		t.Fatalf("unicode61 hits=%d %v", hits, err)
	}
	for _, pragma := range []string{"query_only", "foreign_keys"} {
		var n int
		if err = s.db.QueryRow("PRAGMA " + pragma).Scan(&n); err != nil || n != 1 {
			t.Errorf("%s not set", pragma)
		}
	}
	for _, query := range []string{"DELETE FROM jobs", "CREATE TABLE forbidden(x)"} {
		if _, err = s.db.Exec(query); err == nil {
			t.Fatalf("permitted %s", query)
		}
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(dest)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("snapshot changed")
	}
	if err = noSidecars(dest); err != nil {
		t.Fatal(err)
	}
}

func TestMissingFileIsNotCreated(t *testing.T) {
	p := filepath.Join(t.TempDir(), "missing.db")
	if _, err := Open(p); err == nil {
		t.Fatal("accepted missing file")
	}
	if _, err := os.Stat(p); !os.IsNotExist(err) {
		t.Fatal("created missing file")
	}
}

func TestEventCodec(t *testing.T) {
	for _, n := range []int{0, 2048, 2049, 10000} {
		text := strings.Repeat("💬", n)
		plain, blob, err := EncodeEvent(text)
		if err != nil || (blob != nil) != (n > 2048) {
			t.Fatalf("threshold %d: %v", n, err)
		}
		got, err := DecodeEvent(plain, blob)
		if err != nil || got != text {
			t.Fatalf("decode %d: %v", n, err)
		}
	}
	for _, blob := range [][]byte{{}, {2, 1}, {1, 0xff}} {
		if _, err := DecodeEvent("do not use", blob); err == nil {
			t.Fatal("accepted corrupt blob")
		}
	}
	for _, b := range [][]byte{{1, 2}, {0, 0, 128, 127}, {0, 0, 192, 127}} {
		if _, err := decodeVector(b, 1); err == nil {
			t.Fatal("accepted invalid vector")
		}
	}
}

func TestCachedMemoryClone(t *testing.T) {
	date := "2026-12-26"
	m := Memory{Sources: []string{"event"}, Metadata: []byte("{}"), Accessed: &date, From: &date, Until: &date, Observed: &date, SupersededBy: &date}
	copy := m.Clone()
	copy.Sources[0] = "replaced"
	copy.Metadata[0] = '!'
	for _, v := range []*string{copy.Accessed, copy.From, copy.Until, copy.Observed, copy.SupersededBy} {
		*v = "replaced"
	}
	if m.Sources[0] != "event" || string(m.Metadata) != "{}" || date != "2026-12-26" {
		t.Fatal("memory alias escaped cache")
	}
}

func TestSQLiteFileURI(t *testing.T) {
	for path, want := range map[string]string{
		"C:/My Files/a#1.db": "file:///C:/My%20Files/a%231.db?mode=ro",
		"/var/one ?/a.db":    "file:///var/one%20%3F/a.db?mode=ro",
	} {
		if got := fileURI(path, "mode=ro"); got != want {
			t.Fatalf("%s: %s", path, got)
		}
	}
}

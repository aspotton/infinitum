package store

import (
	"database/sql"
	"maps"
	"path/filepath"
	"strings"
	"testing"
)

// Exercise the exact SQL filters at both saturation boundaries, including
// cases where the SQL and Unicode interpretations of whitespace differ.
func TestWarmFiltersAgreeWithSQL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "filters.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = db.Exec(`CREATE TABLE memories(id TEXT PRIMARY KEY, status TEXT,memory_type TEXT, importance REAL,content TEXT,topic TEXT,valid_until TEXT);
	CREATE TABLE events(content_blob);
	CREATE TABLE memory_observations(session_id);
	CREATE VIRTUAL TABLE memories_fts USING fts5(memory_id UNINDEXED,content,topic);`)
	if err != nil {
		t.Fatal(err)
	}
	var rows []Candidate
	texts := []string{"", "abc", "abcd", "abcde", "ab\x00control", "\t\n\r \v\f note", "😃字äç", "a\u00a0b\u00a0c", "prefix needle", "abcdefghijkl", "\x00xxxx", strings.Repeat("a", 8192), strings.Repeat("b", 8193)}
	for i, text := range texts {
		m := Memory{ID: string(rune('A' + i)), Content: text, Topic: texts[len(texts)-1-i], Type: "fact", Importance: .85}
		switch i {
		case 2:
			m.Type = "goal"
		case 4:
			m.Type = "decision"
		case 5:
			m.Type = "goal"
			m.Importance = .849
		}
		_, err = db.Exec("insert into memories values(?,'active',?,?,?,?,null)", m.ID, m.Type, m.Importance, m.Content, m.Topic)
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, Candidate{Memory: m})
	}
	if _, err = db.Exec("insert into memories_fts select id,content,topic from memories"); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	index := NewScanFilters(rows)
	for _, norm := range []string{"", "x", "xy", "xyz", "ß", "x\x00yz", "many words here"} {
		for _, terms := range [][]string{nil, {"needle"}, {"unmatched"}} {
			for limit := 1; limit <= len(rows)+1; limit++ {
				want, reason, err := s.Shortlist(terms, norm, limit, nil)
				if err != nil {
					t.Fatal(err)
				}
				got, actual, err := s.Shortlist(terms, norm, limit, index)
				if err != nil || reason != actual || !maps.Equal(got, want) || (got == nil) != (want == nil) {
					t.Fatalf("norm=%q terms=%v cap=%d: SQL %s %v, cache %s %v (%v)", norm, terms, limit, reason, want, actual, got, err)
				}
			}
		}
	}
}

package store

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func recordingFile(t *testing.T, journal string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "record ?#δ.db")
	db, err := sql.Open("sqlite", uri(path, "mode=rwc"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = db.Exec("PRAGMA journal_mode=" + journal + `;
        CREATE TABLE memories(id TEXT PRIMARY KEY,valid_until TEXT);
        INSERT INTO memories(id) VALUES ('first'), ('second');
        CREATE TABLE memory_observations(session_id TEXT);
        CREATE TABLE requests(id TEXT PRIMARY KEY,session_id TEXT,user_id TEXT,project_id TEXT,cwd TEXT,query TEXT,model TEXT,created_at TEXT);
        CREATE TABLE events(id TEXT PRIMARY KEY,session_id TEXT,user_id TEXT,project_id TEXT,cwd TEXT,request_id TEXT,event_type TEXT,role TEXT,content TEXT,metadata_json TEXT,created_at TEXT,content_blob BLOB);
        CREATE TABLE request_memories(request_id TEXT REFERENCES requests(id),memory_id TEXT REFERENCES memories(id),rank INTEGER,score REAL,tokens INTEGER,PRIMARY KEY(request_id,memory_id));`)
	if err != nil {
		t.Fatal(err)
	}
	return path
}

func testEvent(id string) NewEvent {
	return NewEvent{ID: id, Type: "message.user", Role: "user", Content: "test", Metadata: []byte("{}"), CreatedAt: "2026-12-20T12:00:00+00:00"}
}

func TestRecordingTransactions(t *testing.T) {
	ctx := t.Context()
	path := recordingFile(t, "WAL")
	writer, err := OpenRecorder(path)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	r := Request{ID: "r", Session: "s", Context: Context{Project: "project"}, Query: "test", Model: "chat", CreatedAt: testEvent("a").CreatedAt}
	a, b := testEvent("a"), testEvent("b")
	a.Type, a.Role, a.Content = "request.received", "", strings.Repeat("🌎", 2049)
	links := []Injection{{"second", .8, 22}, {"absent", .7, 19}}
	if err := writer.RecordRequest(ctx, r, a, b, links); err == nil {
		t.Fatal("ignored invalid memory link")
	}
	for _, table := range []string{"requests", "events", "request_memories"} {
		var n int
		if err := writer.db.QueryRow("SELECT count(*) FROM " + table).Scan(&n); err != nil || n != 0 {
			t.Fatal(table, n, err)
		}
	}
	links[1].ID = "first"
	if err := writer.RecordRequest(ctx, r, a, b, links); err != nil {
		t.Fatal(err)
	}
	if err := writer.RecordRequest(ctx, r, a, b, nil); err == nil {
		t.Fatal("duplicate accepted")
	}
	if err := writer.AppendEvents(ctx, "absent", testEvent("c")); err == nil {
		t.Fatal("orphan accepted")
	}
	if err := writer.AppendEvents(ctx, "r", testEvent("c"), b); err == nil {
		t.Fatal("duplicate event accepted")
	}
	if err := writer.AppendEvents(ctx, "r", testEvent("c")); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.AppendEvents(ctx, "r", testEvent("d")); err == nil {
		t.Fatal("snapshot accepted write")
	}
	for _, e := range []NewEvent{a, b, testEvent("c")} {
		got, err := db.Event(e.ID)
		if err != nil || got.Content != e.Content || got.SessionID != "s" || got.UserID != nil || got.CWD != nil || got.ProjectID == nil || *got.ProjectID != "project" || *got.RequestID != "r" {
			t.Fatal(e.ID, err)
		}
	}
	for i, link := range links {
		var rank, tokens int
		var score float64
		err := db.db.QueryRow("SELECT rank,score,tokens FROM request_memories WHERE request_id='r' AND memory_id=?", link.ID).Scan(&rank, &score, &tokens)
		if err != nil || rank != i+1 || score != link.Score || tokens != link.Tokens {
			t.Fatal(i, rank, score, tokens, err)
		}
	}
}

func TestRecordingLocks(t *testing.T) {
	for _, mode := range []string{"DELETE", "WAL"} {
		t.Run(mode, func(t *testing.T) {
			path := recordingFile(t, mode)
			w, err := OpenRecorder(path)
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			if other, err := OpenRecorder(path); err == nil {
				other.Close()
				t.Fatal("second writer acquired lock")
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			w, err = OpenRecorder(path)
			if err != nil {
				t.Fatal(err)
			}
			w.Close()
		})
	}
}

func TestRecordingConcurrentRequests(t *testing.T) {
	w, err := OpenRecorder(recordingFile(t, "WAL"))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := w.RecordRequest(ctx, Request{ID: "cancelled"}, testEvent("a"), testEvent("b"), nil); err == nil {
		t.Fatal("cancelled request committed")
	}
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			id := fmt.Sprint(i)
			if err := w.RecordRequest(t.Context(), Request{ID: id, Session: id}, testEvent(id+"a"), testEvent(id+"b"), []Injection{{"first", .5, 8}}); err != nil {
				t.Error(err)
			}
			if err := w.AppendEvents(t.Context(), id, testEvent(id+"c")); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	var n int
	if err := w.db.QueryRow("SELECT count(*) FROM events WHERE request_id=session_id").Scan(&n); err != nil || n != 48 {
		t.Fatal(n, err)
	}
}

func TestRecordingRefusesMissingOrIncompatibleDatabase(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "absent.db")
	if db, err := OpenRecorder(missing); err == nil {
		db.Close()
		t.Fatal("created empty database")
	}
	for _, change := range []string{
		"DROP TABLE request_memories",
		"ALTER TABLE events DROP COLUMN metadata_json",
		"CREATE TRIGGER unexpected AFTER INSERT ON events BEGIN DELETE FROM memories; END",
	} {
		path := recordingFile(t, "DELETE")
		db, err := sql.Open("sqlite", uri(path, "mode=rw"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(change); err != nil {
			t.Fatal(err)
		}
		db.Close()
		if w, err := OpenRecorder(path); err == nil {
			w.Close()
			t.Fatal("accepted", change)
		}
	}
}

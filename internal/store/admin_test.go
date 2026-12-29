package store

import (
	"errors"
	"math"
	"path/filepath"
	"testing"
	"time"
)

func TestAdminAtomicWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.db")
	ctx := t.Context()
	if err := Initialize(ctx, path); err != nil {
		t.Fatal(err)
	}
	s, err := OpenRecorder(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	a, err := s.OpenAdmin()
	if err != nil {
		t.Fatal(err)
	}
	row := MemoryRow{Type: "fact", Topic: "reports", Content: "report data", Confidence: 1, Importance: .5, Meta: "{}", VectorModel: "local", Vector: []float32{1, float32(math.NaN())}}
	// Vector validation occurs after evidence and FTS writes.
	before := s.Generation()
	if _, err := a.Create(ctx, row, time.Now()); !errors.Is(err, ErrInvalidEmbedding) {
		t.Fatal(err)
	}
	for _, table := range []string{"memories", "memories_fts", "memory_observations", "memory_embeddings"} {
		var n int
		if err := s.db.QueryRow("SELECT count(*) FROM " + table).Scan(&n); err != nil || n != 0 {
			t.Fatal(table, n, err)
		}
	}
	if before != s.Generation() {
		t.Fatal("rolled back create changed generation")
	}
	row.Vector[1] = 0
	m, err := a.Create(ctx, row, time.Now())
	if err != nil || s.Generation() != before+1 {
		t.Fatal(m, err)
	}
	if _, err = s.db.Exec("DROP TABLE memories_fts"); err != nil {
		t.Fatal(err)
	}
	if err = a.Archive(ctx, m.ID, time.Now()); err == nil {
		t.Fatal("archive succeeded without index")
	}
	detail, err := s.Detail(m.ID)
	if err != nil || detail.Status != "active" || s.Generation() != before+1 {
		t.Fatal(detail, err)
	}
}

func TestManualSessionGuard(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "fresh.db")
	if err := Initialize(ctx, path); err != nil {
		t.Fatal(err)
	}
	db, err := OpenRecorder(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	a, err := db.OpenAdmin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.db.Exec(`INSERT INTO events(id,session_id,event_type,created_at) VALUES('e','chat','message.user','2026-01-01')`); err != nil {
		t.Fatal(err)
	}
	row := MemoryRow{Type: "fact", Content: "manual", Meta: "{}", Sources: []string{"e"}}
	if _, err = a.Create(ctx, row, time.Now()); err != nil {
		t.Fatal(err)
	}
	var marker string
	if err = db.db.QueryRow("SELECT value FROM meta WHERE key=?", sessionBackfillKey).Scan(&marker); err != nil || marker != "1" {
		t.Fatal(marker, err)
	}
	if _, err = db.db.Exec("DELETE FROM meta WHERE key=?", sessionBackfillKey); err != nil {
		t.Fatal(err)
	}
	if _, err = a.Create(ctx, row, time.Now()); !errors.Is(err, ErrLegacySessions) {
		t.Fatal(err)
	}
}

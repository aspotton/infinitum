package store

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestInitializeExclusivePublication(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "new ?mode=memory#trial.db")
	ctx := t.Context()
	results := make(chan error, 2)
	for range 2 {
		go func() { results <- Initialize(ctx, path) }()
	}
	var created, refused int
	for range 2 {
		switch err := <-results; {
		case err == nil:
			created++
		case errors.Is(err, os.ErrExist):
			refused++
		default:
			t.Fatal(err)
		}
	}
	if created != 1 || refused != 1 {
		t.Fatal(created, refused)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 {
		t.Fatal(entries, err)
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0600 {
		t.Fatal(info, err)
	}
	s, err := OpenRecorder(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var mode string
	if err := s.db.QueryRow("PRAGMA journal_mode").Scan(&mode); err != nil || mode != "wal" || !s.FTS {
		t.Fatal(mode, s.FTS, err)
	}
	cfg := consolidationConfig()
	cfg.Learning.Summary.Run = true
	cfg.Learning.Maintenance = true
	q, prepared, learned, err := s.OpenEvolution(ctx, cfg)
	if err != nil || prepared != 0 || learned != 0 {
		t.Fatal(prepared, learned, err)
	}
	schedulePage(t, q, false)
}

func TestInitializeRefusesExistingFilesAndSidecars(t *testing.T) {
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		path := filepath.Join(t.TempDir(), "trial.db")
		if err := os.WriteFile(path+suffix, []byte("preserve"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := Initialize(t.Context(), path); err == nil {
			t.Fatal("accepted existing", suffix)
		}
		if data, err := os.ReadFile(path + suffix); err != nil || string(data) != "preserve" {
			t.Fatal(err, string(data))
		}
		if suffix != "" {
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("created main file beside", suffix)
			}
		}
	}
	dir := t.TempDir()
	dest := filepath.Join(dir, "dangling")
	if err := os.Symlink("missing", dest); err != nil {
		t.Fatal(err)
	}
	if err := Initialize(t.Context(), dest); !errors.Is(err, os.ErrExist) {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "missing")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
}

func TestInitializeCancellation(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := Initialize(ctx, filepath.Join(dir, "canceled.db")); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatal(entries, err)
	}
}

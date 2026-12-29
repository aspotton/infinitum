// Package store reads Infinitum snapshots and provides opt-in recording and
// learning on a dedicated database. Explicit database creation and migration publish new files only.
// Opening a store never migrates it or claims existing Python jobs.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"

	"modernc.org/sqlite"
)

// _pragma DSN values double as SQL text, so reject multi-statement pragmas
// process-wide before any connection opens. Our DSNs are fixed constants.
func init() { sqlite.StrictPragmas(true) }

type Snapshot struct {
	db        *sql.DB
	FTS       bool
	recording bool
	// generation counts successful memory-corpus commits. Corpus caches stamp
	// it at build time and revalidate lazily (see internal/recall generation
	// guards); learning, archival and vector writes advance it.
	generation        atomic.Uint64
	summaryGeneration atomic.Uint64
	accesses          atomic.Uint64
}

func (s *Snapshot) Close() error { return s.db.Close() }

// Generation is the corpus coherence stamp. It never resets within a process.
func (s *Snapshot) Generation() uint64 { return s.generation.Load() }

// ContextGeneration invalidates compiled session blocks for either kind of
// commit. Summary writes leave the vector and scan caches valid.
func (s *Snapshot) ContextGeneration() uint64 { return s.Generation() + s.summaryGeneration.Load() }

func uri(path string, query string) string {
	// SQLite expects a drive as part of the path (file:///C:/...), never
	// as the URI authority. Keep URL escaping for spaces, # and ?.
	return fileURI(filepath.ToSlash(path), query)
}

func fileURI(path, query string) string {
	if len(path) >= 3 && path[1:3] == ":/" {
		path = "/" + path
	}
	return (&url.URL{Scheme: "file", Path: path, RawQuery: query}).String()
}

func existing(path string) (string, error) {
	if path == "" {
		return "", errors.New("an explicit database path is required")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	abs, err = filepath.EvalSymlinks(abs)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(abs)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || info.Size() < 100 {
		return "", fmt.Errorf("expected a nonempty SQLite file: %s", path)
	}
	return abs, nil
}

// Immutable mode ignores WAL changes. Never silently read a stale main file.
func noSidecars(path string) error {
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		_, err := os.Lstat(path + suffix)
		if err == nil {
			return fmt.Errorf("found %s sidecar: use snapshot to make a standalone backup", suffix)
		}
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

func Open(path string) (*Snapshot, error) {
	abs, err := existing(path)
	if err != nil {
		return nil, err
	}
	if err = noSidecars(abs); err != nil {
		return nil, err
	}
	return openStore(abs, false)
}

// OpenRecorder requires a dedicated, existing copy. A single exclusive SQLite
// connection keeps the memory corpus stable for the lifetime of the caches.
// Unlike immutable snapshots, the writer must honor WAL and crash recovery.
func OpenRecorder(path string) (*Snapshot, error) {
	abs, err := existing(path)
	if err != nil {
		return nil, err
	}
	return openStore(abs, true)
}

func openStore(abs string, recording bool) (*Snapshot, error) {
	mode := "mode=ro&immutable=1&_pragma=query_only(1)"
	if recording {
		mode = "mode=rw&_pragma=locking_mode(EXCLUSIVE)&_pragma=synchronous(FULL)&_pragma=busy_timeout(1000)"
	}
	db, err := sql.Open("sqlite", uri(abs, mode+"&_pragma=foreign_keys(1)&_pragma=trusted_schema(0)"))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if recording {
		if err := checkWriter(db); err != nil {
			db.Close()
			return nil, fmt.Errorf("cannot open dedicated recording copy: %w", err)
		}
	}
	var fts bool
	// Force schema resolution now, including additive columns, without DDL.
	err = db.QueryRow(`SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='memories_fts'),
      (SELECT m.valid_until FROM memories m LIMIT 0),
      (SELECT e.content_blob FROM events e LIMIT 0),
      (SELECT o.session_id FROM memory_observations o LIMIT 0)`).Scan(&fts, new(any), new(any), new(any))
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("incompatible Infinitum snapshot: %w", err)
	}
	return &Snapshot{db: db, FTS: fts, recording: recording}, nil
}

// Backup uses SQLite's online backup API with a read-only source (including
// committed WAL frames). Only publish a complete, owner-only, new file.
func Backup(ctx context.Context, source, dest string) error {
	if dest == "" {
		return errors.New("a new output filename is required")
	}
	abs, err := existing(source)
	if err != nil {
		return err
	}
	return publishNew(ctx, dest, func(tmp string) error {
		return copyDatabase(ctx, abs, tmp)
	})
}

func copyDatabase(ctx context.Context, abs, tmp string) error {
	db, err := sql.Open("sqlite", uri(abs, "mode=ro&_pragma=query_only(1)&_pragma=busy_timeout(5000)"))
	if err != nil {
		return err
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	err = conn.Raw(func(c any) (result error) {
		src, ok := c.(interface {
			NewBackup(string) (*sqlite.Backup, error)
		})
		if !ok {
			return errors.New("SQLite online backup unavailable")
		}
		b, err := src.NewBackup(uri(tmp, "mode=rwc"))
		if err != nil {
			return err
		}
		defer func() { result = errors.Join(result, b.Finish()) }()
		for more := true; more; {
			if err = ctx.Err(); err != nil {
				return err
			}
			more, err = b.Step(256)
			if err != nil {
				return err
			}
		}
		return nil
	})
	return err
}

// Build and verify privately on the destination filesystem. Never open the
// destination for writing, even when initialising a fresh store.
func publishNew(ctx context.Context, dest string, build func(string) error) error {
	if dest == "" {
		return errors.New("a new output filename is required")
	}
	target, err := filepath.Abs(dest)
	if err != nil {
		return err
	}
	// A new file named like another database's absent journal could be
	// overwritten by SQLite or interfere with that database's recovery.
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		if strings.HasSuffix(target, suffix) {
			return fmt.Errorf("reserved SQLite sidecar suffix %s", suffix)
		}
	}
	if err = noSidecars(target); err != nil {
		return err
	}
	if _, err = os.Lstat(target); err == nil {
		return os.ErrExist
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	dir, err := os.MkdirTemp(filepath.Dir(target), ".infinitum-db-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	tmp := filepath.Join(dir, "snapshot.db")
	if err := build(tmp); err != nil {
		return err
	}
	if err = os.Chmod(tmp, 0600); err != nil {
		return err
	}
	s, err := Open(tmp)
	if err != nil {
		return err
	}
	if err = s.Close(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := noSidecars(target); err != nil {
		return err
	}
	// Same filesystem. Link fails atomically if a concurrent backup won.
	return os.Link(tmp, target)
}

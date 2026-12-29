package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// Admin can only be obtained from a validated recorder. Manual operations
// never enqueue learning jobs or inherit the caller's chat session.
type Admin struct{ store *Snapshot }

func (s *Snapshot) OpenAdmin() (*Admin, error) {
	if !s.Recording() {
		return nil, errors.New("admin writes require a recorder")
	}
	if err := checkLearner(s.db, s.FTS); err != nil {
		return nil, err
	}
	var n int
	if err := s.db.QueryRow("SELECT count(*) FROM sqlite_schema WHERE type='trigger' AND lower(tbl_name)='topics'").Scan(&n); err != nil {
		return nil, err
	}
	if n != 0 {
		return nil, errors.New("unexpected triggers on topics")
	}
	return &Admin{s}, nil
}

var ErrSources = errors.New("invalid source event IDs")

// Check the immutable source set before any embedding request. SQLite also
// enforces the foreign keys when inserting both links in the transaction.
func (a *Admin) ValidateSources(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	if len(ids) > 1000 {
		return ErrSources
	}
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	var count int
	if err := a.store.db.QueryRowContext(ctx, "SELECT count(*) FROM events WHERE id IN ("+placeholders(len(args))+")", args...).Scan(&count); err != nil {
		return err
	}
	if count != len(ids) {
		return ErrSources
	}
	return nil
}

var ErrLegacySessions = errors.New("migrate legacy session attribution before adding manual sources")

// On a fresh Go store, Python has never run its one-shot session backfill.
// Record the vacuous pass before adding intentionally sessionless evidence.
// Never skip a real pending attribution or rewrite old evidence here.
func guardManualSession(ctx context.Context, tx *sql.Tx) error {
	var done bool
	if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM meta WHERE key=? AND value<>'')", sessionBackfillKey).Scan(&done); err != nil || done {
		return err
	}
	var pending bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM memory_observations o
        JOIN memory_observation_sources os ON os.observation_id=o.id WHERE o.session_id IS NULL)`).Scan(&pending); err != nil {
		return err
	}
	if pending {
		return ErrLegacySessions
	}
	_, err := tx.ExecContext(ctx, putMeta, sessionBackfillKey, "1")
	return err
}

func (a *Admin) Create(ctx context.Context, row MemoryRow, now time.Time) (Memory, error) {
	s := a.store
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Memory{}, err
	}
	defer tx.Rollback()
	if len(row.Sources) > 0 {
		if err = guardManualSession(ctx, tx); err != nil {
			return Memory{}, err
		}
	}
	row.Session = nil
	id, err := createWithEvidence(ctx, tx, s, row, ISOTime(now), "manual_admin")
	if err != nil {
		return Memory{}, err
	}
	m, err := scanMemory(tx.QueryRowContext(ctx, memorySelect+"WHERE id=?", id))
	if err != nil {
		return Memory{}, err
	}
	m.Sources = append(m.Sources, row.Sources...)
	// Same generation fence as CommitLearn, before releasing the connection.
	s.generation.Add(1)
	return m, tx.Commit()
}

func (a *Admin) Archive(ctx context.Context, id string, now time.Time) error {
	s := a.store
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var topic, status string
	if err = tx.QueryRowContext(ctx, "SELECT topic,status FROM memories WHERE id=?", id).Scan(&topic, &status); err != nil {
		return err
	}
	stamp := ISOTime(now)
	if _, err = tx.ExecContext(ctx, "UPDATE memories SET status='archived',updated_at=? WHERE id=?", stamp, id); err != nil {
		return err
	}
	// An existing compiled summary can repeat a fact after archival. Clear it
	// in the same transaction without granting permission to enqueue model work.
	if status == "active" {
		if _, err = tx.ExecContext(ctx, clearSummary, stamp, topic, topic); err != nil {
			return err
		}
	}
	if s.FTS {
		if _, err = tx.ExecContext(ctx, deleteFTSMemory, id); err != nil {
			return err
		}
	}
	s.generation.Add(1)
	return tx.Commit()
}

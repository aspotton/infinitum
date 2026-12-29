package store

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
)

//go:embed schema.sql
var initialSchema string

// Initialize creates a new, empty database only. It never executes DDL against
// an operator-supplied file. Build in private, close WAL, then verify and link.
func Initialize(ctx context.Context, dest string) error {
	return buildStore(ctx, dest, nil)
}

// buildStore keeps DDL and any import in one private transaction. The last
// connection closes and checkpoints WAL before publishNew verifies the file.
func buildStore(ctx context.Context, dest string, populate func(*sql.Tx) error) error {
	return publishNew(ctx, dest, func(tmp string) (err error) {
		db, err := sql.Open("sqlite", uri(tmp, "mode=rwc&_pragma=foreign_keys(1)&_pragma=trusted_schema(0)&_pragma=synchronous(FULL)"))
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, db.Close()) }()
		db.SetMaxOpenConns(1)
		var mode string
		if err = db.QueryRowContext(ctx, "PRAGMA journal_mode=WAL").Scan(&mode); err != nil {
			return err
		}
		if mode != "wal" {
			return fmt.Errorf("cannot enable SQLite WAL on this filesystem (got %q)", mode)
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if _, err = tx.ExecContext(ctx, initialSchema); err != nil {
			return fmt.Errorf("initialize SQLite schema: %w", err)
		}
		if populate != nil {
			if err := populate(tx); err != nil {
				return err
			}
		}
		return tx.Commit()
	})
}

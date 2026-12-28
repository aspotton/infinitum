package store

import (
	"context"
	"database/sql"
)

// The helpers below exist only for cross-package integration tests (the
// internal/learn pipeline). Product code never calls them. They expose the
// single already-open connection rather than adding product behavior, so
// the exclusive-ownership and single-pool rules stay intact in tests.

func (s *Snapshot) ExecForTest(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return s.db.ExecContext(ctx, query, args...)
}

func (s *Snapshot) QueryRowForTest(ctx context.Context, query string, args ...any) *sql.Row {
	return s.db.QueryRowContext(ctx, query, args...)
}

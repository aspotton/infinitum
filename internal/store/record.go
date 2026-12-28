package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// Never replace an existing request,
// event or link, even on a deterministic replay with colliding identifiers.
const insertRequest = `INSERT INTO requests(id, session_id, user_id, project_id, cwd, query, model, created_at)
VALUES (?, ?, NULLIF(?,''), NULLIF(?,''), NULLIF(?,''), ?, ?, ?)`
const insertInjection = `INSERT INTO request_memories(request_id, memory_id, rank, score, tokens)
VALUES (?, ?, ?, ?, ?)`
const insertEvent = `INSERT INTO events(id, session_id, user_id, project_id, cwd, request_id, event_type,
role, content, metadata_json, created_at, content_blob)
SELECT ?, session_id, user_id, project_id, cwd, id, ?, NULLIF(?,''), ?, ?, ?, ?
FROM requests WHERE id=?`

func checkWriter(db *sql.DB) error {
	// Acquire ownership before accepting HTTP. EXCLUSIVE locking mode retains
	// the lock between short transactions, including on WAL databases.
	if _, err := db.Exec("BEGIN EXCLUSIVE; COMMIT"); err != nil {
		return fmt.Errorf("exclusive SQLite lock required: %w", err)
	}
	var triggers int
	if err := db.QueryRow(`SELECT count(*) FROM sqlite_schema WHERE type='trigger'
        AND lower(tbl_name) IN ('requests','events','request_memories')`).Scan(&triggers); err != nil {
		return err
	}
	if triggers != 0 {
		return errors.New("unexpected triggers on recording tables")
	}
	for _, stmt := range []string{insertRequest, insertEvent, insertInjection} {
		// Resolve every target column and foreign key without making a probe write.
		rows, err := db.Query("EXPLAIN "+stmt, make([]any, strings.Count(stmt, "?"))...)
		if err != nil {
			return fmt.Errorf("incompatible recording schema: %w", err)
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}
	return nil
}

func (s *Snapshot) Recording() bool { return s.recording }

type Request struct {
	Touch                                bool // Fresh foreground selection in maintenance mode only.
	ID, Session, Query, Model, CreatedAt string
	Context                              Context
}

type Injection struct {
	ID     string
	Score  float64
	Tokens int
}

type NewEvent struct {
	ID, Type, Role, Content, CreatedAt string
	Metadata                           json.RawMessage
}

// RecordRequest commits the original messages, user turn and exact ordered
// selection together. No transaction is held across an upstream request.
func (s *Snapshot) RecordRequest(ctx context.Context, r Request, received, user NewEvent, links []Injection) error {
	return s.record(ctx, r.ID, &r, []NewEvent{received, user}, links, nil)
}

// AppendEvents inherits provenance from the original request, including NULLs.
func (s *Snapshot) AppendEvents(ctx context.Context, requestID string, events ...NewEvent) error {
	return s.record(ctx, requestID, nil, events, nil, nil)
}

func (s *Snapshot) record(ctx context.Context, id string, req *Request, events []NewEvent, links []Injection, job *InteractionJob) error {
	if !s.recording {
		return errors.New("read-only snapshot")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Compress before taking the single connection. Slow compression must not
	// hold up reads, and a codec failure must not leave a partial request.
	blobs := make([][]byte, len(events))
	texts := make([]string, len(events))
	for i, e := range events {
		if !json.Valid(e.Metadata) {
			return errors.New("invalid event metadata")
		}
		var err error
		texts[i], blobs[i], err = EncodeEvent(e.Content)
		if err != nil {
			return err
		}
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if req != nil {
		c := req.Context
		if _, err = tx.ExecContext(ctx, insertRequest, id, req.Session, c.User, c.Project, c.CWD, req.Query, req.Model, req.CreatedAt); err != nil {
			return err
		}
	}
	for i, e := range events {
		result, err := tx.ExecContext(ctx, insertEvent, e.ID, e.Type, e.Role, texts[i], string(e.Metadata), e.CreatedAt, blobs[i], id)
		if err != nil {
			return err
		}
		if n, err := result.RowsAffected(); err != nil || n != 1 {
			return errors.New("missing or ambiguous event request")
		}
	}
	var touched int64
	for i, link := range links {
		if _, err = tx.ExecContext(ctx, insertInjection, id, link.ID, i+1, link.Score, link.Tokens); err != nil {
			return err
		}
		if req != nil && req.Touch {
			result, err := tx.ExecContext(ctx, touchMemory, req.CreatedAt, link.ID, req.CreatedAt)
			if err != nil {
				return err
			}
			n, err := result.RowsAffected()
			if err != nil {
				return err
			}
			touched += n
		}
	}
	if job != nil {
		if err := job.stage(ctx, tx, id, events); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if touched > 0 {
		s.accesses.Add(uint64(touched))
	}
	return nil
}

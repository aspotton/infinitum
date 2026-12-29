package store

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
)

// Page positions use the original SQLite timestamps. The second key makes
// ordering stable when several rows were committed at the same instant.
type Position [2]string
type Page struct {
	Limit  int
	Before *Position
}

type TopicRow struct {
	Topic   string `json:"topic"`
	Summary string `json:"summary"`
	Count   int    `json:"memory_count"`
	Updated string `json:"updated_at"`
}

type filter struct{ column, value string }

func (p Page) query(selectSQL, stamp, key string, filters ...filter) (string, []any) {
	var clauses []string
	var args []any
	for _, f := range filters {
		if f.value != "" {
			clauses = append(clauses, f.column+"=?")
			args = append(args, f.value)
		}
	}
	if p.Before != nil {
		clauses = append(clauses, "("+stamp+","+key+") < (?,?)")
		args = append(args, p.Before[0], p.Before[1])
	}
	if len(clauses) > 0 {
		selectSQL += " WHERE " + strings.Join(clauses, " AND ")
	}
	return selectSQL + " ORDER BY " + stamp + " DESC," + key + " DESC LIMIT ?", append(args, p.Limit+1)
}

func (s *Snapshot) ListTopics(ctx context.Context, p Page) ([]TopicRow, error) {
	query, args := p.query("SELECT topic,summary,memory_count,updated_at FROM topics", "updated_at", "topic")
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []TopicRow{}
	for rows.Next() {
		var t TopicRow
		if err = rows.Scan(&t.Topic, &t.Summary, &t.Count, &t.Updated); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

func (s *Snapshot) ListMemories(ctx context.Context, p Page, status string) ([]Memory, error) {
	query, args := p.query(memorySelect, "updated_at", "id", filter{"status", status})
	// Read the page and all its links from the same view. A join before LIMIT
	// would let one well-sourced memory consume the rest of a page.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Memory{}
	ids := []any{}
	index := map[string]int{}
	for rows.Next() {
		m, err := scanMemory(rows)
		if err != nil {
			return nil, err
		}
		index[m.ID] = len(out)
		out = append(out, m)
		ids = append(ids, m.ID)
	}
	if err = rows.Err(); err != nil || len(ids) == 0 {
		return out, err
	}
	links, err := tx.QueryContext(ctx, "SELECT memory_id,event_id FROM memory_sources WHERE memory_id IN ("+placeholders(len(ids))+") ORDER BY event_id", ids...)
	if err != nil {
		return nil, err
	}
	defer links.Close()
	for links.Next() {
		var id, event string
		if err = links.Scan(&id, &event); err != nil {
			return nil, err
		}
		m := &out[index[id]]
		m.Sources = append(m.Sources, event)
	}
	return out, links.Err()
}

const eventSelect = `SELECT id, session_id, user_id, project_id, cwd, request_id, event_type,
        role, content, metadata_json, created_at, content_blob, content_blob IS NOT NULL FROM events `

type storedEvent struct {
	Event
	blob []byte
}

func scanEvent(r scanner) (storedEvent, error) {
	var e storedEvent
	var metadata string
	var compressed bool
	err := r.Scan(&e.ID, &e.SessionID, &e.UserID, &e.ProjectID, &e.CWD, &e.RequestID, &e.Type, &e.Role, &e.Content, &metadata, &e.CreatedAt, &e.blob, &compressed)
	if err != nil {
		return e, err
	}
	if compressed && len(e.blob) == 0 {
		return e, errors.New("empty event blob")
	}
	e.Metadata = json.RawMessage(metadata)
	return e, nil
}

func (s *Snapshot) ListEvents(ctx context.Context, p Page, session, user, project string) ([]Event, bool, error) {
	query, args := p.query(eventSelect, "created_at", "id", filter{"session_id", session}, filter{"user_id", user}, filter{"project_id", project})
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	// The recorder has one connection. Release it before XZ decoding. Stop
	// early on unusually large histories, keeping a lookahead for the cursor.
	var raw []storedEvent
	size := 0
	for rows.Next() {
		e, err := scanEvent(rows)
		if err != nil {
			return nil, false, err
		}
		raw = append(raw, e)
		if size >= maxEventBytes {
			break
		}
		size += len(e.Content) + len(e.Metadata) + len(e.blob)
	}
	if err = rows.Err(); err != nil {
		return nil, false, err
	}
	if err = rows.Close(); err != nil {
		return nil, false, err
	}
	out := []Event{}
	size = 0
	for i, e := range raw {
		if err = ctx.Err(); err != nil {
			return nil, false, err
		}
		if i >= p.Limit || size >= maxEventBytes {
			return out, true, nil
		}
		e.Content, err = DecodeEvent(e.Content, e.blob)
		if err != nil {
			return nil, false, err
		}
		size += len(e.Content) + len(e.Metadata)
		if size > maxEventBytes && i > 0 {
			return out, true, nil
		}
		out = append(out, e.Event)
	}
	return out, false, nil
}

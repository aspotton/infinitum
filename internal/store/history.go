package store

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
)

type Event struct {
	ID        string          `json:"id"`
	SessionID string          `json:"session_id"`
	UserID    *string         `json:"user_id"`
	ProjectID *string         `json:"project_id"`
	CWD       *string         `json:"cwd"`
	RequestID *string         `json:"request_id"`
	Type      string          `json:"event_type"`
	Role      *string         `json:"role"`
	Content   string          `json:"content"`
	Metadata  json.RawMessage `json:"metadata"`
	CreatedAt string          `json:"created_at"`
}

func (s *Snapshot) Event(id string) (Event, error) {
	return s.EventContext(context.Background(), id)
}

func (s *Snapshot) EventContext(ctx context.Context, id string) (Event, error) {
	var e Event
	var blob []byte
	var meta string
	var compressed bool
	err := s.db.QueryRowContext(ctx, `SELECT id, session_id, user_id, project_id, cwd, request_id, event_type,
        role, content, metadata_json, created_at, content_blob, content_blob IS NOT NULL
        FROM events WHERE id=?`, id).Scan(&e.ID, &e.SessionID, &e.UserID, &e.ProjectID, &e.CWD, &e.RequestID, &e.Type, &e.Role, &e.Content, &meta, &e.CreatedAt, &blob, &compressed)
	if err != nil {
		return Event{}, err
	}
	e.Metadata = json.RawMessage(meta)
	if compressed && len(blob) == 0 {
		return Event{}, fmt.Errorf("empty event blob for %s", id)
	}
	e.Content, err = DecodeEvent(e.Content, blob)
	return e, err
}

type Memory struct {
	ID           string          `json:"id"`
	Type         string          `json:"memory_type"`
	Topic        string          `json:"topic"`
	Content      string          `json:"content"`
	Status       string          `json:"status"`
	Importance   float64         `json:"importance"`
	Confidence   float64         `json:"confidence"`
	Count        int             `json:"observation_count"`
	Created      string          `json:"created_at"`
	Updated      string          `json:"updated_at"`
	Accessed     *string         `json:"last_accessed_at"`
	SupersededBy *string         `json:"superseded_by"`
	From         *string         `json:"valid_from"`
	Until        *string         `json:"valid_until"`
	Observed     *string         `json:"observed_at"`
	Metadata     json.RawMessage `json:"metadata"`
	Sources      []string        `json:"source_event_ids"`
}

type Observation struct {
	ID          string          `json:"id"`
	MemoryID    string          `json:"memory_id"`
	Observed    string          `json:"observed_at"`
	Session     *string         `json:"session_id"`
	Type        string          `json:"evidence_type"`
	Weight      float64         `json:"evidence_weight"`
	Confidence  *float64        `json:"confidence"`
	Fingerprint string          `json:"fingerprint"`
	Metadata    json.RawMessage `json:"metadata"`
	Sources     []string        `json:"source_event_ids"`
}

type Detail struct {
	Memory
	Observations []Observation `json:"observations"`
}

const memorySelect = `SELECT id,memory_type,topic,content,status,importance,confidence,observation_count,
    created_at,updated_at,last_accessed_at,superseded_by,valid_from,valid_until,observed_at,metadata_json
    FROM memories `

type scanner interface{ Scan(...any) error }

func scanMemory(r scanner) (Memory, error) {
	var m Memory
	var meta string
	err := r.Scan(&m.ID, &m.Type, &m.Topic, &m.Content, &m.Status, &m.Importance, &m.Confidence, &m.Count, &m.Created, &m.Updated, &m.Accessed, &m.SupersededBy, &m.From, &m.Until, &m.Observed, &meta)
	m.Metadata = json.RawMessage(meta)
	m.Sources = []string{}
	return m, err
}

func (s *Snapshot) Detail(id string) (Detail, error) {
	m, err := scanMemory(s.db.QueryRow(memorySelect+"WHERE id=?", id))
	if err != nil {
		return Detail{}, err
	}
	m.Sources, err = s.strings("SELECT event_id FROM memory_sources WHERE memory_id=? ORDER BY event_id", id)
	if err != nil {
		return Detail{}, err
	}
	detail := Detail{m, []Observation{}}
	rows, err := s.db.Query(`SELECT o.id,o.observed_at,o.session_id,o.evidence_type,o.evidence_weight,
       o.confidence,o.fingerprint,o.metadata_json,s.event_id
       FROM memory_observations o LEFT JOIN memory_observation_sources s ON s.observation_id=o.id
       WHERE o.memory_id=? ORDER BY o.observed_at,o.id,s.event_id`, id)
	if err != nil {
		return Detail{}, err
	}
	defer rows.Close()
	for rows.Next() {
		o := Observation{MemoryID: id, Sources: []string{}}
		var meta string
		var src *string
		if err := rows.Scan(&o.ID, &o.Observed, &o.Session, &o.Type, &o.Weight, &o.Confidence, &o.Fingerprint, &meta, &src); err != nil {
			return Detail{}, err
		}
		o.Metadata = json.RawMessage(meta)
		n := len(detail.Observations)
		if n == 0 || detail.Observations[n-1].ID != o.ID {
			detail.Observations = append(detail.Observations, o)
			n++
		}
		if src != nil {
			last := &detail.Observations[n-1]
			last.Sources = append(last.Sources, *src)
		}
	}
	return detail, rows.Err()
}

func (s *Snapshot) strings(query string, args ...any) ([]string, error) {
	rows, err := s.db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []string{}
	for rows.Next() {
		var str string
		if err = rows.Scan(&str); err != nil {
			return nil, err
		}
		result = append(result, str)
	}
	return result, rows.Err()
}

// Inspect verifies every event and vector without dumping their contents.
type Report struct {
	Counts        map[string]int `json:"counts"`
	Jobs          map[string]int `json:"jobs"`
	FTS           bool           `json:"fts5"`
	EventsDigest  string         `json:"events_sha256"`
	VectorsDigest string         `json:"vectors_sha256"`
}

func (s *Snapshot) Inspect() (Report, error) {
	r := Report{Counts: map[string]int{}, Jobs: map[string]int{}, FTS: s.FTS}
	for _, table := range strings.Fields("memories memory_sources memory_observations memory_observation_sources topics topic_updates requests request_memories meta") {
		var n int
		if err := s.db.QueryRow("SELECT count(*) FROM " + table).Scan(&n); err != nil {
			return r, err
		}
		r.Counts[table] = n
	}
	var bad int
	if err := s.db.QueryRow("SELECT COUNT(*) FROM pragma_foreign_key_check").Scan(&bad); err != nil {
		return r, err
	}
	if bad != 0 {
		return r, fmt.Errorf("%d broken foreign keys", bad)
	}
	if r.FTS {
		var n int
		if err := s.db.QueryRow("SELECT COUNT(*) FROM memories_fts WHERE memories_fts MATCH 'infinitum'").Scan(&n); err != nil {
			return r, err
		}
	}
	jobs, err := s.db.Query("SELECT status,count(*) FROM jobs GROUP BY status")
	if err != nil {
		return r, err
	}
	defer jobs.Close()
	for jobs.Next() {
		var k string
		var n int
		if err = jobs.Scan(&k, &n); err != nil {
			return r, err
		}
		r.Jobs[k] = n
	}
	if err = jobs.Err(); err != nil {
		return r, err
	}
	events, err := s.db.Query("SELECT id,content,content_blob,content_blob IS NOT NULL FROM events ORDER BY id")
	if err != nil {
		return r, err
	}
	defer events.Close()
	h := sha256.New()
	r.Counts["events"], r.Counts["compressed_events"] = 0, 0
	for events.Next() {
		var id, plain string
		var blob []byte
		var compressed bool
		if err = events.Scan(&id, &plain, &blob, &compressed); err != nil {
			return r, err
		}
		if compressed {
			if len(blob) == 0 {
				return r, fmt.Errorf("empty event blob for %s", id)
			}
			r.Counts["compressed_events"]++
		}
		text, err := DecodeEvent(plain, blob)
		if err != nil {
			return r, fmt.Errorf("event %s: %w", id, err)
		}
		fmt.Fprintf(h, "%d:%s%d:%s", len(id), id, len(text), text)
		r.Counts["events"]++
	}
	if err = events.Err(); err != nil {
		return r, err
	}
	r.EventsDigest = fmt.Sprintf("%x", h.Sum(nil))
	h.Reset()
	r.Counts["memory_embeddings"] = 0
	err = s.eachVector(func(id, model string, raw []byte, _ []float32) {
		fmt.Fprintf(h, "%d:%s%d:%s%d:", len(id), id, len(model), model, len(raw))
		h.Write(raw)
		r.Counts["memory_embeddings"]++
	})
	r.VectorsDigest = fmt.Sprintf("%x", h.Sum(nil))
	return r, err
}

func (s *Snapshot) eachVector(visit func(string, string, []byte, []float32)) error {
	rows, err := s.db.Query("SELECT memory_id,model,dim,vector FROM memory_embeddings ORDER BY memory_id")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, model string
		var raw []byte
		var dim int
		if err = rows.Scan(&id, &model, &dim, &raw); err != nil {
			return err
		}
		v, err := decodeVector(raw, dim)
		if err != nil {
			return fmt.Errorf("memory %s: %w", id, err)
		}
		visit(id, model, raw, v)
	}
	return rows.Err()
}

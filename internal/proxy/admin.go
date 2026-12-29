package proxy

import (
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/aspotton/infinitum/internal/store"
)

// EnableAdminWrites must run before binding the listener or starting workers.
func (s *Server) EnableAdminWrites() error {
	if s.admin != nil {
		return errors.New("admin writes already enabled")
	}
	a, err := s.db.OpenAdmin()
	if err != nil {
		return err
	}
	s.admin = a
	s.mux.HandleFunc("POST /memory", s.create)
	s.mux.HandleFunc("DELETE /memory/{id}", s.archive)
	return nil
}

func manualInput(body object) (store.MemoryRow, bool) {
	row := store.MemoryRow{Type: "fact", Topic: "general", Meta: "{}", Importance: .5, Confidence: 1}
	if body["content"] == nil {
		return row, false
	}
	for key, target := range map[string]any{"content": &row.Content, "topic": &row.Topic, "memory_type": &row.Type,
		"importance": &row.Importance, "confidence": &row.Confidence} {
		if raw, ok := body[key]; ok && (string(raw) == "null" || json.Unmarshal(raw, target) != nil) {
			return row, false
		}
	}
	if row.Importance < 0 || row.Importance > 1 || row.Confidence < 0 || row.Confidence > 1 {
		return row, false
	}
	switch row.Type {
	case "fact", "decision", "preference", "goal", "procedure", "lesson", "episodic":
	default:
		return row, false
	}
	if raw, ok := body["metadata"]; ok {
		var meta object
		if json.Unmarshal(raw, &meta) != nil || meta == nil {
			return row, false
		}
		row.Meta = string(raw)
	}
	if raw, ok := body["source_event_ids"]; ok {
		var ids []*string
		if json.Unmarshal(raw, &ids) != nil || ids == nil || len(ids) > 1000 {
			return row, false
		}
		for _, id := range ids {
			if id == nil {
				return row, false
			}
			row.Sources = append(row.Sources, *id)
		}
	}
	return row, true
}

func (s *Server) create(w http.ResponseWriter, r *http.Request) {
	var body object
	if !readJSON(w, r, &body) {
		return
	}
	row, ok := manualInput(body)
	if !ok {
		writeJSON(w, 422, fields{"detail": "invalid memory"})
		return
	}
	if err := s.admin.ValidateSources(r.Context(), row.Sources); err != nil {
		if errors.Is(err, store.ErrSources) {
			writeJSON(w, 422, fields{"detail": "source event IDs must exist and be unique"})
		} else {
			problem(w, 500, "source check failed")
		}
		return
	}
	if s.cfg.Embeddings.Enabled {
		t := s.start(w, r)
		defer t.end()
		row.Vector = t.embed(row.Content)
		row.VectorModel = s.cfg.Embeddings.Model
	}
	m, err := s.admin.Create(r.Context(), row, s.stamp())
	if errors.Is(err, store.ErrLegacySessions) {
		writeJSON(w, 409, fields{"detail": store.ErrLegacySessions.Error()})
		return
	}
	if err != nil {
		problem(w, 500, "memory creation failed")
		return
	}
	wireMemory(&m)
	// The Python create response echoes the submitted memory. Its derived
	// observed_at is exposed on subsequent list and detail reads.
	m.Observed = nil
	writeJSON(w, 200, m)
}

func (s *Server) archive(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	err := s.admin.Archive(r.Context(), id, s.stamp())
	if errors.Is(err, sql.ErrNoRows) {
		writeJSON(w, 404, fields{"detail": "memory not found"})
		return
	}
	if err != nil {
		problem(w, 500, "memory archive failed")
		return
	}
	writeJSON(w, 200, fields{"id": id, "status": "archived"})
}

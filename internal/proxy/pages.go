package proxy

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"

	"github.com/aspotton/infinitum/internal/store"
)

func (s *Server) requestContext(w http.ResponseWriter, r *http.Request) {
	u, derived := resolve(r.Header, s.cfg.Affinity)
	parent := first(r.Header, []string{"X-Infinitum-Parent-Session-Id", "X-Parent-Session-Id"}, 2048)
	nullable := func(v string) any {
		if v == "" {
			return nil
		}
		return v
	}
	writeJSON(w, 200, fields{"user_id": nullable(u.User), "project_id": nullable(u.Project), "cwd": nullable(u.CWD),
		"project_derived_from_cwd": derived, "parent_session_id": nullable(parent), "subsession": parent != ""})
}

func pageParams(w http.ResponseWriter, r *http.Request) (store.Page, bool) {
	q := r.URL.Query()
	p := store.Page{Limit: 100}
	if q.Has("limit") {
		n, err := strconv.Atoi(q.Get("limit"))
		if err != nil || n < 1 || n > 1000 {
			writeJSON(w, 422, fields{"detail": "limit must be an integer from 1 to 1000"})
			return p, false
		}
		p.Limit = n
	}
	if q.Has("offset") {
		if _, err := strconv.Atoi(q.Get("offset")); err != nil {
			writeJSON(w, 422, fields{"detail": "invalid offset"})
		} else {
			writeJSON(w, 400, fields{"detail": "offset pagination is not supported; use the cursor from the X-Next-Cursor response header"})
		}
		return p, false
	}
	if q.Has("cursor") {
		raw, err := base64.URLEncoding.DecodeString(q.Get("cursor"))
		var pair []*string
		if err != nil || json.Unmarshal(raw, &pair) != nil || len(pair) != 2 || pair[0] == nil || pair[1] == nil {
			writeJSON(w, 400, fields{"detail": "invalid cursor"})
			return p, false
		}
		p.Before = &store.Position{*pair[0], *pair[1]}
	}
	return p, true
}

func nextPage(w http.ResponseWriter, stamp, id string) {
	data, _ := json.Marshal(store.Position{stamp, id})
	w.Header().Set("X-Next-Cursor", base64.URLEncoding.EncodeToString(data))
}

// Use UTC Z on the wire for datetime fields only. Keep the stored timestamp
// in SQLite comparisons and cursors, including its original offset.
func wireTime(v string) string {
	if before, ok := strings.CutSuffix(v, "+00:00"); ok {
		return before + "Z"
	}
	return v
}

func wireMemory(m *store.Memory) {
	m.Created = wireTime(m.Created)
	m.Updated = wireTime(m.Updated)
	if m.Accessed != nil {
		*m.Accessed = wireTime(*m.Accessed)
	}
}

func (s *Server) list(w http.ResponseWriter, r *http.Request) {
	p, ok := pageParams(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	ctx := r.Context()
	switch r.URL.Path {
	case "/memory":
		ms, err := s.db.ListMemories(ctx, p, q.Get("status"))
		if err != nil {
			problem(w, 500, "memory list unavailable")
			return
		}
		if len(ms) > p.Limit {
			ms = ms[:p.Limit]
			last := ms[len(ms)-1]
			nextPage(w, last.Updated, last.ID)
		}
		for i := range ms {
			wireMemory(&ms[i])
		}
		writeJSON(w, 200, ms)
	case "/topics":
		ts, err := s.db.ListTopics(ctx, p)
		if err != nil {
			problem(w, 500, "topic list unavailable")
			return
		}
		if len(ts) > p.Limit {
			ts = ts[:p.Limit]
			last := ts[len(ts)-1]
			nextPage(w, last.Updated, last.Topic)
		}
		for i := range ts {
			ts[i].Updated = wireTime(ts[i].Updated)
		}
		writeJSON(w, 200, ts)
	case "/events":
		es, more, err := s.db.ListEvents(ctx, p, q.Get("session_id"), q.Get("user_id"), q.Get("project_id"))
		if err != nil {
			problem(w, 500, "event list unavailable")
			return
		}
		if more {
			last := es[len(es)-1]
			nextPage(w, last.CreatedAt, last.ID)
		}
		for i := range es {
			es[i].CreatedAt = wireTime(es[i].CreatedAt)
		}
		writeJSON(w, 200, es)
	}
}

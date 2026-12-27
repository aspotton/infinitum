package proxy

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aspotton/infinitum/internal/store"
)

func recordingServer(t *testing.T, handler http.HandlerFunc) *Server {
	t.Helper()
	return setupDatabase(t, handler, nil, time.Date(2026, 12, 24, 18, 0, 0, 0, time.UTC), true, fixture(t, true))
}

func TestRecordPrivateToolAndRejection(t *testing.T) {
	var rounds atomic.Int32
	s := recordingServer(t, func(w http.ResponseWriter, r *http.Request) {
		if rounds.Add(1) == 1 {
			result := completion(tool(0, "a", searchTool, `{"query":"reports"}`), tool(1, "b", "infinitum_unknown", "{}"))
			io.WriteString(w, strings.Replace(result, "checking", "checking<infinitum_memory>secret</infinitum_memory>", 1))
			return
		}
		if !strings.Contains(string(bodyOf(r)["messages"]), "secret") {
			t.Error("upstream history was sanitized")
		}
		io.WriteString(w, answer)
	})
	w := send(s, chatPath, prompt, map[string]string{"Authorization": "Bearer do-not-log", "X-Infinitum-Learning": "off", "X-Infinitum-User-Id": "alice"})
	if w.Code != 200 || rounds.Load() != 2 || w.Header().Get("X-Infinitum-Mode") != "record" {
		t.Fatal(w.Code, w.Body)
	}
	for i, kind := range []string{"request.received", "message.user", "memory.tool_call", "memory.tool_call", "message.assistant"} {
		e, err := s.db.Event(fmt.Sprintf("evt_0001_%05d", i+1))
		if err != nil || e.Type != kind || *e.RequestID != w.Header().Get("X-Infinitum-Request-Id") || *e.UserID != "alice" || e.SessionID != "ses_0001_00001" {
			t.Fatal(e, err)
		}
		meta := read[object](e.Metadata)
		if strings.Contains(e.Content, "do-not-log") || strings.Contains(e.Content, "infinitum_memory>") || strings.Contains(string(e.Metadata), "secret") {
			t.Fatal("unsanitized archive", e)
		}
		if i == 2 && (e.Content != `{"query":"reports"}` || read[int](meta["result_chars"]) <= 0) {
			t.Fatal(e)
		}
		if i == 3 && !read[bool](meta["rejected"]) {
			t.Fatal(e)
		}
		if i == 4 && e.Content != "final answer" {
			t.Fatal(e)
		}
	}
	if s.answers.Load() != 1 || s.recorded.Load() != 1 || s.recordFailures.Load() != 0 {
		t.Fatal("wrong counters")
	}
}

func TestRecordStreamToolEvidence(t *testing.T) {
	var rounds atomic.Int32
	s := recordingServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		if rounds.Add(1) == 1 {
			io.WriteString(w, callDelta(tool(0, "private", getTool, `{"memory_id":"m1"}`))+done)
			return
		}
		io.WriteString(w, delta(fields{"content": "hi<infinitum_memory>echo</infinitum_memory>"})+
			callDelta(tool(0, "stripped", getTool, `{"memory_id":`), tool(1, "public", "weather", "{}"))+
			callDelta(tool(0, "", "", `"m1"}`))+done)
	})
	w := send(s, chatPath, streamed, nil)
	if w.Code != 200 || strings.Contains(w.Body.String(), "stripped") || !strings.Contains(w.Body.String(), "weather") || strings.Count(w.Body.String(), done) != 1 {
		t.Fatal(w.Body)
	}
	for _, id := range []string{"evt_0001_00003", "evt_0001_00004"} {
		event, err := s.db.Event(id)
		if err != nil || event.Type != "memory.tool_call" || event.Content != `{"memory_id":"m1"}` {
			t.Fatal(event, err)
		}
		if read[bool](read[object](event.Metadata)["stripped"]) != (id == "evt_0001_00004") {
			t.Fatal(event)
		}
	}
	event, err := s.db.Event("evt_0001_00005")
	meta := read[object](event.Metadata)
	if err != nil || event.Type != "message.assistant" || event.Content != "hi" || !read[bool](meta["stream_complete"]) || len(read[[]object](meta["tool_call_chunks"])) != 3 || s.answers.Load() != 1 {
		t.Fatal(event, err)
	}
}

type disconnect struct {
	*httptest.ResponseRecorder
	cancel context.CancelFunc
}

func (w disconnect) Write(p []byte) (int, error) {
	w.cancel()
	return 0, io.ErrClosedPipe
}

func TestRecordDisconnect(t *testing.T) {
	s := recordingServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, delta(fields{"content": "partial [DONE] literal"})+done)
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, chatPath, strings.NewReader(streamed))
	s.ServeHTTP(disconnect{httptest.NewRecorder(), cancel}, r)
	event, err := s.db.Event("evt_0001_00003")
	if err != nil || event.Content != "partial [DONE] literal" || string(event.Metadata) != `{"stream_complete":false}` || s.answers.Load() != 1 {
		t.Fatal(event, err)
	}
}

func TestRecordingFailuresStopForwarding(t *testing.T) {
	s := recordingServer(t, func(w http.ResponseWriter, r *http.Request) { t.Error("forwarded after failed history write") })
	first := store.NewEvent{ID: "one", Metadata: []byte("{}")}
	second := store.NewEvent{ID: "two", Metadata: []byte("{}")}
	if err := s.db.RecordRequest(t.Context(), store.Request{ID: "req_0001_00001"}, first, second, nil); err != nil {
		t.Fatal(err)
	}
	w := send(s, chatPath, prompt, nil)
	if w.Code != 500 || s.recordFailures.Load() != 1 || s.recorded.Load() != 0 || strings.Contains(w.Body.String(), "UNIQUE") {
		t.Fatal(w.Code, w.Body)
	}
}

func TestRecordingTerminalFailure(t *testing.T) {
	db := fixture(t, true)
	s := setupDatabase(t, func(w http.ResponseWriter, r *http.Request) {
		// Deliberately collide with the next event. No partial success.
		if err := db.AppendEvents(r.Context(), "req_0001_00001", store.NewEvent{ID: "evt_0001_00003", Metadata: []byte("{}")}); err != nil {
			t.Error(err)
		}
		io.WriteString(w, answer)
	}, nil, time.Date(2026, 12, 24, 18, 0, 0, 0, time.UTC), true, db)
	w := send(s, chatPath, prompt, nil)
	if w.Code != 500 || s.recordFailures.Load() != 1 || s.answers.Load() != 0 || strings.Contains(w.Body.String(), "final answer") {
		t.Fatal(w.Code, w.Body)
	}
}

func TestRecordRequestValidation(t *testing.T) {
	s := recordingServer(t, func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected upstream") })
	if w := send(s, chatPath, `{"messages":null}`, nil); w.Code != 400 {
		t.Fatal(w.Code)
	}
	if w := send(s, "/memory", `{}`, nil); w.Code != 405 {
		t.Fatal(w.Code)
	}
	if w := send(s, "/memory/search", `{"query":"reports"}`, nil); w.Code != 200 {
		t.Fatal(w.Code)
	}
	if s.recorded.Load() != 0 || s.answers.Load() != 0 {
		t.Fatal("unexpected recording")
	}
	if _, err := s.db.Event("evt_0001_00001"); err != sql.ErrNoRows {
		t.Fatal(err)
	}
}

package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/aspotton/infinitum/internal/jobs"
	"github.com/aspotton/infinitum/internal/recall"
	"github.com/aspotton/infinitum/internal/store"
)

var errRecord = errors.New("interaction recording failed")

func (t *turn) recordingError(err error) error {
	if err == nil {
		return nil
	}
	t.recordFailures.Add(1)
	// Never send SQLite errors, message content or provider data to clients.
	log.Printf("id=%s recording failed (%T)", t.id, err)
	return errRecord
}

func (t *turn) recordID(prefix string, counter *atomic.Uint64) string {
	if !t.testIDs {
		return fmt.Sprintf("%s_%x", prefix, randKey())
	}
	return fmt.Sprintf("%s_%04d_%05d", prefix, t.ordinal, counter.Add(1))
}

func (t *turn) timestamp() string {
	return store.ISOTime(t.stamp())
}

func (t *turn) event(kind, role, text string, metadata fields) store.NewEvent {
	return store.NewEvent{
		ID: t.recordID("evt", &t.eventSequence), Type: kind, Role: role,
		Content: text, Metadata: raw(metadata), CreatedAt: t.timestamp(),
	}
}

func (t *turn) recordStart(body object, messages []recall.Message, session *string, stream bool, links []store.Injection) error {
	if !t.db.Recording() {
		return nil
	}
	sessionID := ""
	if session != nil {
		sessionID = *session
	} else {
		sessionID = t.recordID("ses", &t.sessionSequence)
	}
	req := store.Request{
		ID: t.id, Session: sessionID, Context: t.identity, Query: recall.LatestUser(messages),
		Model: read[string](body["model"]), CreatedAt: t.timestamp(),
	}
	parent := first(t.r.Header, []string{"X-Infinitum-Parent-Session-Id", "X-Parent-Session-Id"}, 2048)
	t.streamWanted = stream
	compact := fields{}
	for key, v := range map[string]string{"user_id": t.identity.User, "project_id": t.identity.Project, "cwd": t.identity.CWD} {
		if v != "" {
			compact[key] = v
		}
	}
	if t.derived {
		compact["project_derived_from_cwd"] = true
	}
	metadata := fields{"model": req.Model, "stream": stream, "subsession": parent != "", "request_context": compact}
	if parent != "" {
		metadata["parent_session_id"] = parent
	}
	// Archive the caller's original messages array. Never serialize the
	// prepared body, injected memories, HTTP headers or credentials.
	received := t.event("request.received", "", string(body["messages"]), metadata)
	user := t.event("message.user", "user", req.Query, fields{})
	if err := t.db.RecordRequest(t.r.Context(), req, received, user, links); err != nil {
		return t.recordingError(err)
	}
	if t.jobs != nil {
		if jobs.Eligible(t.r.Header.Get("X-Infinitum-Learning"), parent != "", t.cfg.Learning.SkipSubsessions) {
			t.preparation = &store.InteractionJob{Request: t.id, Received: received.ID, User: user.ID}
		} else {
			t.skipReason = jobs.SkipReason(t.r.Header.Get("X-Infinitum-Learning"), parent != "", t.cfg.Learning.SkipSubsessions)
		}
		t.chatTracked = true
	}
	t.recordedEvents.Add(2)
	t.recordedLinks.Add(uint64(len(links)))
	t.recorded.Add(1)
	return nil
}

// Terminal writes must outlive client disconnects, but must not hold up
// shutdown indefinitely. Each call commits before a terminal response or
// the next private tool round is sent.
func (t *turn) appendRecords(events []store.NewEvent) error {
	return t.commitRecords(events, nil)
}

func (t *turn) commitRecords(events []store.NewEvent, job *store.InteractionJob) error {
	if len(events) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.r.Context()), 5*time.Second)
	defer cancel()
	var err error
	if job != nil {
		err = t.jobs.AppendAnswer(ctx, t.id, events, *job)
	} else {
		err = t.db.AppendEvents(ctx, t.id, events...)
	}
	if err != nil {
		return t.recordingError(err)
	}
	t.recordedEvents.Add(uint64(len(events)))
	return nil
}

func (t *turn) recordAnswer(text string, meta fields, events []store.NewEvent, complete bool) error {
	if !t.db.Recording() {
		return nil
	}
	answer := t.event("message.assistant", "assistant", recall.StripMemoryBlock(text), meta)
	var job *store.InteractionJob
	if complete && t.preparation != nil {
		job = t.preparation
		job.ID = t.recordID("job", &t.jobSequence)
		job.Assistant = answer.ID
	}
	if err := t.commitRecords(append(events, answer), job); err != nil {
		return err
	}
	if job != nil {
		t.jobStaged = true
	} else if t.preparation != nil && !complete {
		t.streamIncomplete = true
	}
	t.answers.Add(1)
	return nil
}

func assistantText(content json.RawMessage) string {
	if len(content) == 0 || content[0] != '[' {
		return read[string](content)
	}
	var parts []string
	for _, part := range read[[]object](content) {
		if text := read[*string](part["text"]); text != nil {
			parts = append(parts, *text)
		}
	}
	return strings.Join(parts, "\n")
}

func toolArguments(fn object) string {
	args := fn["arguments"]
	if len(args) > 0 && args[0] != '"' {
		return string(args)
	}
	return read[string](args)
}

// Only the durable copy of the assistant message is sanitized. tool_calls
// remains intact in the archive even when private calls are filtered on wire.
func (t *turn) toolEvents(message object, results []string, stripped bool) ([]store.NewEvent, error) {
	if !t.db.Recording() || !t.guard || message == nil {
		return nil, nil
	}
	calls := read[[]object](message["tool_calls"])
	if len(calls) == 0 {
		return nil, nil
	}
	msg := maps.Clone(message)
	msg["content"] = raw(recall.StripMemoryBlock(assistantText(msg["content"])))
	archived := raw(msg)
	var events []store.NewEvent
	remaining := maxBody
	for i, call := range calls {
		fn := read[object](call["function"])
		name := read[string](fn["name"])
		if !t.private(name) {
			continue
		}
		if len(archived) > remaining {
			return nil, t.recordingError(errors.New("tool archive exceeds limit"))
		}
		meta := fields{"name": name, "tool_call_id": call["id"], "assistant_message": archived}
		if stripped {
			meta["stripped"] = true
		} else {
			result := results[i]
			meta["result_chars"] = utf8.RuneCountInString(result)
			if name != searchTool && name != getTool {
				meta["rejected"], meta["result"] = true, result
			}
		}
		event := t.event("memory.tool_call", "tool", toolArguments(fn), meta)
		remaining -= len(event.Metadata) + len(event.Content)
		if remaining < 0 {
			return nil, t.recordingError(errors.New("tool archive exceeds limit"))
		}
		events = append(events, event)
	}
	return events, nil
}

func (t *turn) recordJSON(msg object) error {
	if !t.db.Recording() {
		return nil
	}
	events, err := t.toolEvents(msg, nil, true)
	if err != nil {
		return err
	}
	meta := fields{}
	for _, k := range []string{"tool_calls", "function_call"} {
		if v := msg[k]; len(v) > 0 && string(v) != "null" {
			meta[k] = v
		}
	}
	return t.recordAnswer(assistantText(msg["content"]), meta, events, msg != nil)
}

func (t *turn) recordStream(s *streamRound, complete bool) error {
	meta := fields{"stream_complete": complete}
	if len(s.toolChunks) > 0 {
		meta["tool_call_chunks"] = s.toolChunks
	}
	var message object
	if len(s.calls) > 0 {
		message = s.assistant()
	}
	events, err := t.toolEvents(message, nil, true)
	if err != nil {
		return err
	}
	return t.recordAnswer(s.content.String(), meta, events, complete)
}

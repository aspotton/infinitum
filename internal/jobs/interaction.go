// Package jobs prepares durable learn_interaction inputs. It never invokes a
// model or claims an already prepared learning, summary or consolidation job.
package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/aspotton/infinitum/internal/recall"
	"github.com/aspotton/infinitum/internal/store"
)

func Eligible(header string, parent, skipSubsessions bool) bool {
	switch strings.ToLower(strings.TrimSpace(header)) {
	case "off", "false", "0":
		return false
	case "on", "true", "1":
		return true
	default:
		return !parent || !skipSubsessions
	}
}

// SkipReason names the mutually exclusive pre-enqueue reason a chat was not
// enrolled: explicit off outranks sub-session suppression, matching the
// header precedence. An empty string means the chat is eligible.
func SkipReason(header string, parent, skipSubsessions bool) string {
	switch strings.ToLower(strings.TrimSpace(header)) {
	case "off", "false", "0":
		return "learning_off"
	case "on", "true", "1":
		return ""
	default:
		if parent && skipSubsessions {
			return "subsession_suppressed"
		}
		return ""
	}
}

type eventSource interface {
	EventContext(context.Context, string) (store.Event, error)
}

// Resolve immutable evidence by ID outside the claim transaction. Do not
// accidentally feed another request's history or proxy-injected text to a job.
func prepare(ctx context.Context, db eventSource, c *store.Claim) ([]byte, error) {
	var j store.InteractionJob
	if json.Unmarshal([]byte(c.Payload), &j) != nil || j.Request == "" {
		return nil, errors.New("invalid job references")
	}
	event := func(id, kind string) (store.Event, error) {
		e, err := db.EventContext(ctx, id)
		if err != nil {
			return store.Event{}, err
		}
		if e.Type != kind || e.RequestID == nil || *e.RequestID != j.Request || e.ID != id {
			return store.Event{}, errors.New("invalid event provenance")
		}
		return e, nil
	}
	received, err := event(j.Received, "request.received")
	if err != nil {
		return nil, err
	}
	user, err := event(j.User, "message.user")
	if err != nil {
		return nil, err
	}
	answer, err := event(j.Assistant, "message.assistant")
	if err != nil {
		return nil, err
	}
	if received.SessionID != answer.SessionID || received.SessionID != user.SessionID {
		return nil, errors.New("mismatched event sessions")
	}
	var meta struct {
		Model   string
		Context struct {
			Derived bool `json:"project_derived_from_cwd"`
		} `json:"request_context"`
	}
	var messages []recall.Message
	if json.Unmarshal(received.Metadata, &meta) != nil || json.Unmarshal([]byte(received.Content), &messages) != nil {
		return nil, errors.New("invalid request archive")
	}
	payload := map[string]any{
		"request_id": j.Request, "session_id": received.SessionID, "model": meta.Model,
		"user_text": user.Content, "assistant_text": answer.Content,
		"source_event_ids": []string{user.ID, answer.ID},
		"request_context": map[string]any{
			"user_id": received.UserID, "project_id": received.ProjectID, "cwd": received.CWD,
			"project_derived_from_cwd": meta.Context.Derived,
		},
	}
	if text := recall.ToolResults(messages); text != "" {
		payload["tool_results"] = text
	}
	return json.Marshal(payload)
}

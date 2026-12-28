// Package jobs prepares durable learn_interaction inputs. It never invokes a
// model or claims an already prepared learning, summary or consolidation job.
package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/aspotton/infinitum/internal/learn"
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
// accidentally feed another request's history or proxy-injected text to a
// job. The payload content itself is the shared learn projection of the
// three cited events, so recovery validates a row against the exact rules
// that produced it (PR #69 second review finding 3).
func prepare(ctx context.Context, db eventSource, c *store.Claim) ([]byte, error) {
	var j store.InteractionJob
	if json.Unmarshal([]byte(c.Payload), &j) != nil || j.Request == "" {
		return nil, errors.New("invalid job references")
	}
	event := func(id string) (store.Event, error) {
		e, err := db.EventContext(ctx, id)
		if err != nil {
			return store.Event{}, err
		}
		if e.ID != id {
			return store.Event{}, errors.New("invalid event provenance")
		}
		return e, nil
	}
	received, err := event(j.Received)
	if err != nil {
		return nil, err
	}
	user, err := event(j.User)
	if err != nil {
		return nil, err
	}
	answer, err := event(j.Assistant)
	if err != nil {
		return nil, err
	}
	proj, err := learn.ProjectEvidence(j.Request, learn.TurnEvidence{Received: received, User: user, Answer: answer})
	if err != nil {
		return nil, err
	}
	payload := map[string]any{
		"request_id": j.Request, "session_id": proj.SessionID, "model": proj.Model,
		"user_text": proj.UserText, "assistant_text": proj.AssistantText,
		"source_event_ids": []string{user.ID, answer.ID},
		"request_context": map[string]any{
			"user_id": received.UserID, "project_id": received.ProjectID, "cwd": received.CWD,
			"project_derived_from_cwd": proj.Context.Derived,
		},
	}
	if proj.ToolResults != "" {
		payload["tool_results"] = proj.ToolResults
	}
	return json.Marshal(payload)
}

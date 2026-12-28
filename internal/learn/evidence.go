package learn

import (
	"encoding/json"
	"errors"

	"github.com/aspotton/infinitum/internal/recall"
	"github.com/aspotton/infinitum/internal/store"
)

// TurnEvidence is the trio of recorded events that own one enrolled chat:
// the unfiltered request archive and the terminal user and assistant
// messages. The archive itself never reaches an extraction prompt; only this
// file's derivation reads it.
type TurnEvidence struct {
	Received, User, Answer store.Event
}

// Projection is the deterministic derivation of the learn payload fields
// from the three authoritative recorded events: session, model, sanitized
// texts, compact request context, capped current-turn tool results and the
// exact source pair. jobs.prepare writes payloads through it and the
// recovery provenance gate replays the very same function, so preparation
// and recovery can never drift (PR #69 second review finding 3; locked
// decision DEC-9c060b6460: compare-and-reject, never reconstruct).
type Projection struct {
	SessionID, Model, UserText, AssistantText, ToolResults string
	Context                                                requestContext
}

// ProjectEvidence validates the structural rules (one request, one session,
// exactly the expected event types) and derives the payload content from
// them. The model is compared against the same source preparation reads —
// the request.received metadata — never a different column.
func ProjectEvidence(requestID string, ev TurnEvidence) (Projection, error) {
	for _, e := range []store.Event{ev.Received, ev.User, ev.Answer} {
		if e.RequestID == nil || *e.RequestID != requestID {
			return Projection{}, errors.New("invalid event provenance")
		}
	}
	if ev.Received.Type != "request.received" || ev.User.Type != "message.user" || ev.Answer.Type != "message.assistant" {
		return Projection{}, errors.New("unexpected evidence types")
	}
	if ev.Received.SessionID != ev.User.SessionID || ev.Received.SessionID != ev.Answer.SessionID {
		return Projection{}, errors.New("mismatched event sessions")
	}
	var meta struct {
		Model   string
		Context struct {
			Derived bool `json:"project_derived_from_cwd"`
		} `json:"request_context"`
	}
	var messages []recall.Message
	if json.Unmarshal(ev.Received.Metadata, &meta) != nil || json.Unmarshal([]byte(ev.Received.Content), &messages) != nil {
		return Projection{}, errors.New("invalid request archive")
	}
	return Projection{
		SessionID: ev.Received.SessionID, Model: meta.Model,
		UserText: ev.User.Content, AssistantText: ev.Answer.Content,
		ToolResults: recall.ToolResults(messages),
		// Nullable columns and empty strings are one value here: the
		// payload encodes the pointer shape, the comparison dereferences,
		// so NULL-vs-"" storage drift never rejects an authentic row.
		Context: requestContext{User: deref(ev.Received.UserID), Project: deref(ev.Received.ProjectID),
			CWD: deref(ev.Received.CWD), Derived: meta.Context.Derived},
	}, nil
}

func deref(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

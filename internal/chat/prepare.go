// Package chat prepares a chat request for offline comparison or live forwarding.
package chat

import (
	_ "embed"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"

	"github.com/aspotton/infinitum/internal/recall"
)

// Canonical order and tool definitions are frozen from memory_tools.py.
//
//go:embed tools.json
var definitions []byte

type Request struct {
	recall.Input
	Session   *string                    `json:"session_id"`
	MemoryOff bool                       `json:"memory_off"`
	Body      map[string]json.RawMessage `json:"body"`
}

func ToolName(raw json.RawMessage) string {
	var t struct {
		Function struct {
			Name string `json:"name"`
		} `json:"function"`
	}
	if json.Unmarshal(raw, &t) != nil {
		return ""
	}
	return t.Function.Name
}

func addTools(body map[string]json.RawMessage) ([]string, error) {
	var tools, defs []json.RawMessage
	if raw, ok := body["tools"]; ok {
		if err := json.Unmarshal(raw, &tools); err != nil {
			return nil, errors.New("tools must be an array")
		}
	}
	if err := json.Unmarshal(definitions, &defs); err != nil {
		return nil, err
	}
	owned := map[string]bool{}
	for _, tool := range tools {
		owned[ToolName(tool)] = true
	}
	var names []string
	for _, def := range defs {
		name := ToolName(def)
		if !owned[name] {
			names = append(names, name)
			tools = append(tools, def)
		}
	}
	if len(names) > 0 {
		raw, err := json.Marshal(tools)
		if err != nil {
			return nil, err
		}
		body["tools"] = raw
	}
	slices.Sort(names)
	return names, nil
}

// Prepare preserves client-defined functions and unknown provider fields.
// The hint is per request and must never leak into a session's cached block.
func Prepare(engine *recall.Engine, req Request) (map[string]json.RawMessage, error) {
	body, _, err := PrepareDetailed(engine, req)
	return body, err
}

func PrepareDetailed(engine *recall.Engine, req Request) (map[string]json.RawMessage, recall.Compiled, error) {
	var msgs []recall.Message
	if json.Unmarshal(req.Body["messages"], &msgs) != nil || msgs == nil {
		return nil, recall.Compiled{}, errors.New("messages must be an array")
	}
	body := maps.Clone(req.Body)
	if req.MemoryOff {
		return body, recall.Compiled{}, nil
	}
	compiled, err := engine.Compile(recall.CompileRequest{Input: req.Input, Session: req.Session, Messages: msgs})
	if err != nil {
		return nil, recall.Compiled{}, err
	}
	if engine.ToolsEnabled() {
		names, err := addTools(body)
		if err != nil {
			return nil, recall.Compiled{}, err
		}
		if len(names) > 0 && len(compiled.IDs) > 0 {
			hint := "\n\nDeeper detail is available via the " + strings.Join(names, " and ") +
				" tools using the memory ids above. Those are the only memory tools that exist; use them" +
				" for any memory lookup; never invent another memory tool name."
			compiled.Messages = engine.Inject(msgs, compiled.Text+hint)
		}
	}
	body["messages"], err = json.Marshal(compiled.Messages)
	return body, compiled, err
}

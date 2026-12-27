package proxy

import (
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/aspotton/infinitum/internal/chat"
	"github.com/aspotton/infinitum/internal/recall"
)

const (
	maxRounds        = 4
	maxToolChars     = 8000
	searchTool       = "infinitum_memory_search"
	getTool          = "infinitum_memory_get"
	finalInstruction = "[Infinitum] You have reached the tool-round limit; the memory tools are no longer available. Write the complete final answer for the user's question NOW, using only the tool results already present in this conversation. Do not announce further tool calls."
)

// raw is only used with internally constructed values and validated JSON fragments.
func raw(v any) json.RawMessage {
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return data
}

func read[T any](data json.RawMessage) T { var v T; _ = json.Unmarshal(data, &v); return v }

func (t *turn) configureTools(tools json.RawMessage, enabled bool) {
	t.guard = enabled
	t.client = make(map[string]bool)
	if !enabled {
		return
	}
	for _, def := range read[[]json.RawMessage](tools) {
		t.client[chat.ToolName(def)] = true
	}
	t.injected = []string{}
	for _, name := range []string{getTool, searchTool} {
		if !t.client[name] {
			t.injected = append(t.injected, name)
		}
	}
}

func (t *turn) private(name string) bool {
	return t.guard && !t.client[name] && strings.HasPrefix(strings.ToLower(name), "infinitum_")
}

func (t *turn) execute(name, args string) string {
	if !slices.Contains(t.injected, name) {
		t.rejected++
		return string(raw(fields{"error": fmt.Sprintf("unknown memory tool '%s'", clip(name, 256)), "available_memory_tools": t.injected, "hint": "answer from the results above, or call one of these tools"}))
	}
	var input object
	if args == "" {
		args = "{}"
	}
	if json.Unmarshal([]byte(args), &input) != nil || input == nil {
		return `{"error":"invalid arguments"}`
	}
	if name == getTool {
		detail, err := t.db.Detail(read[string](input["memory_id"]))
		if err != nil {
			return `{"error":"not found"}`
		}
		buf := raw(detail.Memory)
		if utf8.RuneCount(buf) <= maxToolChars {
			return string(buf)
		}
		obj := read[object](buf)
		obj["truncated"] = raw(true)
		obj["content"] = raw("")
		room := maxToolChars - utf8.RuneCount(raw(obj))
		if room < 0 {
			return `{"error":"memory metadata too large","truncated":true}`
		}
		// Find a rune boundary that fits including JSON escaping.
		r := []rune(clip(detail.Content, room))
		for {
			obj["content"] = raw(string(r))
			buf = raw(obj)
			excess := utf8.RuneCount(buf) - maxToolChars
			if excess <= 0 {
				return string(buf)
			}
			r = r[:max(0, len(r)-excess)]
		}
	}
	q := clip(read[string](input["query"]), 512)
	limit := read[int](input["limit"])
	if limit == 0 {
		limit, _ = strconv.Atoi(read[string](input["limit"]))
	}
	if limit < 1 {
		limit = 10
	}
	result, err := t.engine.Search(recall.Query{Input: recall.Input{Context: t.identity}, Query: q, Limit: min(limit, 50), View: "all"})
	if err != nil {
		return `{"error":"memory search failed"}`
	}
	items := []fields{}
	payload := fields{"results": items}
	for _, hit := range result.Hits {
		m := hit.Memory
		item := fields{"id": m.ID, "memory_type": m.Type, "topic": m.Topic, "status": m.Status, "score": math.RoundToEven(hit.Score*1000) / 1000, "content": m.Content}
		next := append(items, item)
		payload["results"] = next
		if utf8.RuneCount(raw(payload)) > maxToolChars {
			payload["truncated"] = true
			payload["results"] = items
			for len(items) > 0 && utf8.RuneCount(raw(payload)) > maxToolChars {
				items = items[:len(items)-1]
				payload["results"] = items
			}
			break
		}
		items = next
	}
	return string(raw(payload))
}

// Only a pure private round can be executed locally. Mixed calls belong to
// the client and are forwarded after removing all private calls.
func (t *turn) follow(body object, message object) error {
	start := len(t.results)
	t.rounds++
	msgs := append(read[[]json.RawMessage](body["messages"]), raw(message))
	for _, call := range read[[]object](message["tool_calls"]) {
		if t.r.Context().Err() != nil {
			return t.r.Context().Err()
		}
		f := read[object](call["function"])
		args := toolArguments(f)
		res := t.execute(read[string](f["name"]), args)
		t.results = append(t.results, res)
		msgs = append(msgs, raw(fields{"role": "tool", "tool_call_id": call["id"], "content": res}))
	}
	if t.rounds == maxRounds {
		tools := read[[]json.RawMessage](body["tools"])
		tools = slices.DeleteFunc(tools, func(tool json.RawMessage) bool { return slices.Contains(t.injected, chat.ToolName(tool)) })
		if len(tools) > 0 {
			body["tools"] = raw(tools)
		} else {
			delete(body, "tools")
		}
		body["tool_choice"] = raw("none")
		msgs = append(msgs, raw(fields{"role": "user", "content": finalInstruction}))
	}
	body["messages"] = raw(msgs)
	events, err := t.toolEvents(message, t.results[start:], false)
	if err != nil {
		return err
	}
	return t.appendRecords(events)
}

func (t *turn) synthesizedContent() string {
	return "Based on the retrieved memories:\n\n" + strings.Join(t.results, "\n\n")
}

func (t *turn) synthesize(model string, stream bool) []byte {
	choice := fields{"index": 0, "finish_reason": "stop"}
	msg := fields{"role": "assistant", "content": t.synthesizedContent()}
	response := fields{"id": "chatcmpl_" + t.id, "object": "chat.completion", "created": t.stamp().Unix(), "model": model, "choices": []fields{choice}}
	if stream {
		choice["delta"] = msg
		response["object"] = "chat.completion.chunk"
		return []byte("data: " + string(raw(response)) + "\n\ndata: [DONE]\n\n")
	}
	choice["message"] = msg
	return raw(response)
}

func (t *turn) classify(data []byte, forced bool, model string) (object, []byte, error) {
	if !t.guard && !t.db.Recording() {
		return nil, data, nil
	}
	var resp object
	if err := json.Unmarshal(data, &resp); err != nil {
		if !t.guard {
			return nil, data, t.recordJSON(nil)
		}
		return nil, nil, err
	}
	choices := read[[]object](resp["choices"])
	var original object
	if t.db.Recording() && len(choices) > 0 {
		original = read[object](choices[0]["message"])
	}
	if !t.guard {
		return nil, data, t.recordJSON(original)
	}
	changed := false
	for i, choice := range choices {
		msg := read[object](choice["message"])
		calls := read[[]json.RawMessage](msg["tool_calls"])
		kept := slices.DeleteFunc(slices.Clone(calls), func(c json.RawMessage) bool { return t.private(chat.ToolName(c)) })
		if len(choices) == 1 && len(kept) == 0 {
			if forced && (len(calls) > 0 || strings.TrimSpace(read[string](msg["content"])) == "") {
				return nil, t.synthesize(model, false), t.recordAnswer(t.synthesizedContent(), fields{}, nil, true)
			}
			if len(calls) > 0 {
				return msg, nil, nil
			}
		}
		if len(kept) == len(calls) {
			continue
		}
		t.rejected += len(calls) - len(kept)
		changed = true
		if len(kept) > 0 {
			msg["tool_calls"] = raw(kept)
		} else {
			delete(msg, "tool_calls")
		}
		choices[i]["message"] = raw(msg)
	}
	if changed {
		resp["choices"] = raw(choices)
		data = raw(resp)
	}
	return nil, data, t.recordJSON(original)
}

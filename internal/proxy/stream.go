package proxy

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
)

// Read a complete SSE event, independent of network chunk boundaries. Keep
// original bytes (including CRLF) for frames that need no tool filtering.
func nextEvent(r *bufio.Reader) ([]byte, error) {
	var event []byte
	lineStart := 0
	for {
		line, err := r.ReadSlice('\n')
		if len(event)+len(line) > maxBody {
			return nil, errors.New("oversized SSE event")
		}
		event = append(event, line...)
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err == io.EOF && len(event) > 0 {
			return event, nil
		}
		if err != nil {
			return nil, err
		}
		if bytes.Equal(event[lineStart:], []byte("\n")) || bytes.Equal(event[lineStart:], []byte("\r\n")) {
			return event, nil
		}
		lineStart = len(event)
	}
}

func dataField(event []byte) []byte {
	var lines [][]byte
	for line := range bytes.SplitSeq(event, []byte("\n")) {
		if value, ok := bytes.CutPrefix(line, []byte("data:")); ok {
			lines = append(lines, bytes.TrimSuffix(bytes.TrimPrefix(value, []byte(" ")), []byte("\r")))
		}
	}
	return bytes.TrimSpace(bytes.Join(lines, []byte("\n")))
}

type fragment struct {
	id, name  string
	arguments strings.Builder
}
type frame struct {
	wire    []byte
	indexes []int
}
type streamRound struct {
	calls                 map[int]*fragment
	current               int
	content               strings.Builder
	held                  []frame
	done, visible, failed bool
	recording, guarded    bool
	toolChunks            []json.RawMessage
}

// Call names and arguments may arrive on different lines. Freeze at the
// first tool fragment and classify using the complete name before forwarding.
func (s *streamRound) collect(event []byte, reasonFields []string) (frame, error) {
	f := frame{wire: event}
	data := dataField(event)
	if len(data) == 0 {
		return f, nil
	}
	if bytes.Equal(data, []byte("[DONE]")) {
		s.done = true
		return f, nil
	}
	var chunk struct {
		Choices []struct {
			Delta object `json:"delta"`
		} `json:"choices"`
		Error json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal(data, &chunk); err != nil {
		if !s.guarded {
			s.failed = true
			return f, nil
		}
		return f, err
	}
	if len(chunk.Error) > 0 && string(chunk.Error) != "null" {
		s.failed = true
	}
	if s.guarded && len(chunk.Choices) > 1 {
		return f, errors.New("multiple streaming choices with private tools")
	}
	if len(chunk.Choices) == 0 {
		return f, nil
	}
	d := chunk.Choices[0].Delta
	if v := read[string](d["content"]); v != "" {
		s.content.WriteString(v)
		s.visible = true
	}
	for _, k := range reasonFields {
		if read[string](d[k]) != "" {
			s.visible = true
		}
	}
	if d["tool_calls"] == nil {
		return f, nil
	}
	if s.recording {
		s.toolChunks = append(s.toolChunks, read[[]json.RawMessage](d["tool_calls"])...)
	}
	if !s.guarded {
		return f, nil
	}
	var calls []object
	if err := json.Unmarshal(d["tool_calls"], &calls); err != nil {
		return f, err
	}
	for _, c := range calls {
		id := read[string](c["id"])
		if idx := read[*int](c["index"]); idx != nil {
			s.current = *idx
		} else if id != "" && s.calls[s.current] != nil && id != s.calls[s.current].id {
			s.current++
		}
		idx := s.current
		f.indexes = append(f.indexes, idx)
		part := s.calls[idx]
		if part == nil {
			part = &fragment{id: id}
			s.calls[idx] = part
		}
		if part.id == "" {
			part.id = id
		}
		fn := read[object](c["function"])
		name := read[string](fn["name"])
		if name != "" && part.name != name {
			part.name += name
		}
		part.arguments.WriteString(read[string](fn["arguments"]))
	}
	return f, nil
}

func (s *streamRound) assistant() object {
	calls := []fields{}
	for _, idx := range slices.Sorted(maps.Keys(s.calls)) {
		call := s.calls[idx]
		calls = append(calls, fields{"id": call.id, "type": "function", "function": fields{"name": call.name, "arguments": call.arguments.String()}})
	}
	msg := object{"role": raw("assistant"), "tool_calls": raw(calls)}
	if s.content.Len() > 0 {
		msg["content"] = raw(s.content.String())
	}
	return msg
}

func (f frame) filtered(hidden map[int]bool) []byte {
	if !slices.ContainsFunc(f.indexes, func(idx int) bool { return hidden[idx] }) {
		return f.wire
	}
	chunk := read[object](dataField(f.wire))
	choices := read[[]object](chunk["choices"])
	d := read[object](choices[0]["delta"])
	calls := read[[]json.RawMessage](d["tool_calls"])
	kept := calls[:0]
	for i, c := range calls {
		if !hidden[f.indexes[i]] {
			kept = append(kept, c)
		}
	}
	if len(kept) == 0 {
		delete(d, "tool_calls")
	} else {
		d["tool_calls"] = raw(kept)
	}
	choices[0]["delta"] = raw(d)
	chunk["choices"] = raw(choices)
	return []byte("data: " + string(raw(chunk)) + "\n\n")
}

func (t *turn) stream(w http.ResponseWriter, resp *http.Response, forced bool, model string) (object, error) {
	send := func(chunk []byte) error {
		if !t.streamStarted {
			copyHeaders(w, resp)
			t.debugHeaders(w.Header())
			w.Header().Set("X-Accel-Buffering", "no")
			w.WriteHeader(resp.StatusCode)
			t.streamStarted = true
		}
		if _, err := w.Write(chunk); err != nil {
			return err
		}
		return http.NewResponseController(w).Flush()
	}
	if !t.guard && !t.db.Recording() {
		buf := make([]byte, 32<<10)
		for {
			n, err := resp.Body.Read(buf)
			if n > 0 {
				if e := send(buf[:n]); e != nil {
					return nil, e
				}
			}
			if err == io.EOF {
				return nil, nil
			}
			if err != nil {
				return nil, err
			}
		}
	}
	s := streamRound{calls: map[int]*fragment{}, recording: t.db.Recording(), guarded: t.guard}
	// If reading or sending fails mid-stream, preserve partial evidence once.
	// Private rounds are logged separately and never become final answers.
	terminal := false
	defer func() {
		if s.recording && !terminal && (s.content.Len() != 0 || len(s.toolChunks) > 0) {
			_ = t.recordStream(&s, false)
		}
	}()
	input := bufio.NewReader(resp.Body)
	size := 0
	for !s.done {
		event, err := nextEvent(input)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		size += len(event)
		if size > maxBody {
			return nil, errors.New("oversized guarded stream")
		}
		f, err := s.collect(event, t.cfg.Memory.ReasoningFields)
		if err != nil {
			return nil, err
		}
		s.held = append(s.held, f)
		if !s.done && (!t.guard || (!forced && t.cfg.Memory.StreamReasoning == "live" && s.visible && len(s.calls) == 0)) {
			for _, held := range s.held {
				if err := send(held.wire); err != nil {
					return nil, err
				}
			}
			s.held = nil
		}
	}
	hidden := map[int]bool{}
	for idx, c := range s.calls {
		if t.private(c.name) {
			hidden[idx] = true
		}
	}
	onlyPrivate := len(hidden) > 0 && len(hidden) == len(s.calls)
	if onlyPrivate && !s.done {
		return nil, errors.New("incomplete tool call stream")
	}
	if onlyPrivate && !forced {
		terminal = true
		return s.assistant(), nil
	}
	t.rejected += len(hidden)
	terminal = true
	if forced && s.done && (onlyPrivate || len(s.calls) == 0 && strings.TrimSpace(s.content.String()) == "") {
		if err := t.recordAnswer(t.synthesizedContent(), fields{"stream_complete": true}, nil, true); err != nil {
			return nil, err
		}
		if err := send(t.synthesize(model, true)); err != nil {
			return nil, err
		}
	} else {
		if s.recording {
			if err := t.recordStream(&s, s.done && !s.failed); err != nil {
				return nil, err
			}
		}
		for _, f := range s.held {
			if err := send(f.filtered(hidden)); err != nil {
				return nil, err
			}
		}
	}
	if t.debug && s.done && (len(t.injected) > 0 || t.rounds > 0) {
		comments := fmt.Sprintf(": x-infinitum-memory-tool-calls %d\n", t.rounds)
		if t.rejected > 0 {
			comments += fmt.Sprintf(": x-infinitum-memory-tool-rejects %d\n", t.rejected)
		}
		if err := send([]byte(comments + "\n")); err != nil {
			return nil, err
		}
	}
	return nil, nil
}

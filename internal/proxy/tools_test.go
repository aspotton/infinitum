package proxy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/aspotton/infinitum/internal/config"
)

func tool(index int, id, name, args string) fields {
	return fields{"index": index, "id": id, "type": "function", "function": fields{"name": name, "arguments": args}}
}

func completion(calls ...fields) string {
	return string(raw(fields{"choices": []fields{{"message": fields{"role": "assistant", "content": "checking", "tool_calls": calls}, "finish_reason": "tool_calls"}}}))
}

func delta(d fields) string {
	return "data: " + string(raw(fields{"choices": []fields{{"delta": d}}})) + "\r\n\r\n"
}

func callDelta(calls ...fields) string { return delta(fields{"tool_calls": calls}) }

const done = "data: [DONE]\n\n"

func TestPrivateToolsAndRejection(t *testing.T) {
	var calls atomic.Int32
	s := setup(t, func(w http.ResponseWriter, r *http.Request) {
		b := bodyOf(r)
		switch calls.Add(1) {
		case 1:
			io.WriteString(w, completion(tool(0, "a", searchTool, `{"query":"reports"}`), tool(1, "b", getTool, `{"memory_id":"m1"}`), tool(2, "c", "infinitum_missing", "{}"), tool(3, "d", getTool, "oops")))
		case 2:
			m := read[[]object](b["messages"])
			if len(m) < 5 {
				t.Error("missing tool results")
				return
			}
			for i, match := range []string{"reports", "café", "unknown memory tool", "invalid arguments"} {
				v := m[len(m)-4+i]
				if read[string](v["role"]) != "tool" || !strings.Contains(read[string](v["content"]), match) {
					t.Error("bad transcript", i, string(raw(v)))
				}
			}
			io.WriteString(w, answer)
		default:
			t.Error("extra round")
		}
	}, nil)
	w := send(s, chatPath, prompt, map[string]string{"X-Infinitum-Debug": "true"})
	if w.Body.String() != answer || w.Header().Get("X-Infinitum-Memory-Tool-Calls") != "1" || w.Header().Get("X-Infinitum-Memory-Tool-Rejects") != "1" {
		t.Fatal(w)
	}
}

func TestStreamPrivateThenMixed(t *testing.T) {
	for _, mode := range []string{"live", "buffered"} {
		t.Run(mode, func(t *testing.T) {
			var rounds atomic.Int32
			s := setup(t, func(w http.ResponseWriter, r *http.Request) {
				b := bodyOf(r)
				w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
				var response string
				if rounds.Add(1) == 1 {
					response = delta(fields{"reasoning_content": "checking"}) +
						callDelta(tool(0, "hidden", "infinitum_memory_", `{"que`)) +
						callDelta(tool(0, "", "search", `ry":"reports"}`)) + done
				} else {
					msgs := read[[]object](b["messages"])
					if !strings.Contains(read[string](msgs[len(msgs)-1]["content"]), "café") {
						t.Error("missing search result")
					}
					response = delta(fields{"content": "visible"}) +
						callDelta(tool(0, "hidden_2", getTool, `{"memory_id":`), tool(1, "visible_id", "weather", `{"city":`)) +
						callDelta(tool(0, "", "", `"secret_arg"}`), tool(1, "", "", `"Madrid"}`)) + done
				}
				for i := range len(response) {
					_, _ = w.Write([]byte{response[i]})
					w.(http.Flusher).Flush()
				}
			}, func(c *config.Config) { c.Memory.StreamReasoning = mode })
			w := send(s, chatPath, streamed, map[string]string{"X-Infinitum-Debug": "true"})
			out := w.Body.String()
			if rounds.Load() != 2 || strings.Count(out, done) != 1 || strings.Contains(out, "infinitum_") || strings.Contains(out, "hidden") ||
				strings.Contains(out, "secret_arg") || !strings.Contains(out, "Madrid") || !strings.Contains(out, "visible_id") ||
				!strings.Contains(out, "x-infinitum-memory-tool-calls 1") || !strings.Contains(out, "x-infinitum-memory-tool-rejects 1") ||
				strings.Contains(out, "checking") != (mode == "live") {
				t.Fatal(out)
			}
		})
	}
}

func TestClientOwnedAndDisabled(t *testing.T) {
	client := `{"messages":[],"tools":[{"type":"function","function":{"name":"infinitum_memory_get"}}]}`
	resp := completion(tool(0, "a", getTool, "{}"))
	s := setup(t, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, resp) }, nil)
	if w := send(s, chatPath, client, nil); w.Body.String() != resp {
		t.Fatal(w.Body)
	}
	if w := send(s, chatPath, prompt, map[string]string{"X-Infinitum-Memory": "off"}); w.Body.String() != resp {
		t.Fatal(w.Body)
	}
}

func TestToolLoopCap(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprint(stream), func(t *testing.T) {
			var rounds atomic.Int32
			s := setup(t, func(w http.ResponseWriter, r *http.Request) {
				b := bodyOf(r)
				n := rounds.Add(1)
				if n == 5 && (read[string](b["tool_choice"]) != "none" || b["tools"] != nil || !bytes.Contains(b["messages"], []byte("tool-round limit"))) {
					t.Error("missing forced answer")
				}
				c := tool(0, "a", getTool, `{"memory_id":"m1"}`)
				if stream {
					w.Header().Set("Content-Type", "text/event-stream")
					io.WriteString(w, callDelta(c)+done)
				} else {
					io.WriteString(w, completion(c))
				}
			}, nil)
			input := prompt
			if stream {
				input = streamed
			}
			w := send(s, chatPath, input, nil)
			out := w.Body.String()
			if rounds.Load() != 5 || !strings.Contains(out, "café") || strings.Contains(out, getTool) || stream && strings.Count(out, done) != 1 || !stream && !json.Valid(w.Body.Bytes()) {
				t.Fatal(rounds.Load(), out)
			}
		})
	}
}

func TestStreamErrors(t *testing.T) {
	for _, tc := range []string{"first", "later", "visible", "partial"} {
		t.Run(tc, func(t *testing.T) {
			var rounds atomic.Int32
			s := setup(t, func(w http.ResponseWriter, r *http.Request) {
				if rounds.Add(1) > 1 || tc == "first" {
					w.WriteHeader(429)
					io.WriteString(w, "retry later")
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				if tc == "visible" {
					io.WriteString(w, delta(fields{"reasoning": "start"}))
				}
				io.WriteString(w, callDelta(tool(0, "a", getTool, `{"memory_id":"m1"}`)))
				if tc != "partial" {
					io.WriteString(w, done)
				}
			}, nil)
			w := send(s, chatPath, streamed, nil)
			out := w.Body.String()
			switch tc {
			case "first", "later":
				if w.Code != 429 || out != "retry later" {
					t.Fatal(w)
				}
			case "visible":
				if w.Code != 200 || strings.Count(out, done) != 1 || !strings.Contains(out, "upstream_error") || strings.Contains(out, getTool) {
					t.Fatal(w)
				}
			case "partial":
				if w.Code != 502 || rounds.Load() != 1 || strings.Contains(out, getTool) {
					t.Fatal(w)
				}
			}
		})
	}
}

package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/aspotton/infinitum/internal/chat"
	"github.com/aspotton/infinitum/internal/recall"
)

func (t *turn) call(method, route string, body []byte) (*http.Response, func(), error) {
	c := t.cfg.Upstream
	ctx, cancel := context.WithTimeout(t.r.Context(), duration(c.Timeout))
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(c.BaseURL, "/")+"/"+route, bytes.NewReader(body))
	if err != nil {
		cancel()
		return nil, nil, err
	}
	req.Header = upstreamHeaders(t.r.Header, t.cfg, t.identity)
	start := time.Now()
	resp, err := t.http.Do(req)
	if t.firstByte == 0 {
		t.firstByte = time.Since(start)
	}
	if err != nil {
		cancel()
		t.upstream += time.Since(start)
		return nil, nil, err
	}
	return resp, func() {
		resp.Body.Close()
		cancel()
		t.upstream += time.Since(start)
	}, nil
}

func copyHeaders(w http.ResponseWriter, resp *http.Response) {
	for _, key := range []string{"Content-Type", "X-Request-Id", "OpenAI-Processing-Ms", "OpenAI-Version", "Retry-After"} {
		if v := resp.Header.Get(key); v != "" {
			w.Header().Set(key, v)
		}
	}
}

func buffer(r io.Reader) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, maxBody+1))
	if len(b) > maxBody {
		return nil, errors.New("response too large")
	}
	return b, err
}

func forward(w http.ResponseWriter, resp *http.Response) error {
	data, err := buffer(resp.Body)
	if err != nil {
		return err
	}
	copyHeaders(w, resp)
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(data)
	return nil
}

func (s *Server) models(w http.ResponseWriter, r *http.Request) {
	t := s.start(w, r)
	defer t.end()
	resp, closeBody, err := t.call(http.MethodGet, "models", nil)
	if err != nil {
		problem(w, 502, "upstream unavailable")
		return
	}
	defer closeBody()
	t.debugHeaders(w.Header())
	if err := forward(w, resp); err != nil {
		problem(w, 502, "upstream read failed")
	}
}

func (s *Server) completion(w http.ResponseWriter, r *http.Request) {
	var body object
	if !readJSON(w, r, &body) {
		return
	}
	var messages []recall.Message
	if json.Unmarshal(body["messages"], &messages) != nil || messages == nil {
		problem(w, 400, "messages must be an array")
		return
	}
	for _, m := range messages {
		if m == nil {
			problem(w, 400, "invalid message")
			return
		}
	}
	var stream bool
	if v := body["stream"]; v != nil && json.Unmarshal(v, &stream) != nil {
		problem(w, 400, "stream must be a boolean")
		return
	}
	t := s.start(w, r)
	defer t.end()
	off := false
	switch strings.ToLower(r.Header.Get("X-Infinitum-Memory")) {
	case "0", "false", "off":
		off = true
	}
	t.configureTools(body["tools"], !off && t.engine.ToolsEnabled())
	if t.guard && read[int](body["n"]) > 1 {
		problem(w, 400, "memory tools require n=1")
		return
	}
	if t.guard && body["tools"] != nil {
		var tools []json.RawMessage
		if json.Unmarshal(body["tools"], &tools) != nil {
			problem(w, 400, "tools must be an array")
			return
		}
	}
	clientSession := session(r.Header, body["metadata"])
	start := time.Now()
	prepared, block, err := chat.PrepareDetailed(t.engine, chat.Request{
		Body: body, Session: clientSession,
		Input: recall.Input{Context: t.identity}, MemoryOff: off,
	})
	t.compile = time.Since(start) - t.embedding - t.retrieval
	if err != nil {
		problem(w, 500, "context compilation failed")
		return
	}
	if err := t.recordStart(body, messages, clientSession, stream, block.Injections); err != nil {
		problem(w, 500, errRecord.Error())
		return
	}
	t.trace = block.Trace
	if off {
		t.trace.Mode = "off"
	}
	if t.debug && !off {
		w.Header().Set("X-Infinitum-Memories-Injected", strconv.Itoa(len(block.IDs)))
		w.Header().Set("X-Infinitum-Memory-Tokens", strconv.Itoa(block.Tokens))
		w.Header().Set("X-Infinitum-Memory-Budget", strconv.Itoa(block.Available))
	}
	for attempt := 0; attempt <= maxRounds; attempt++ {
		if r.Context().Err() != nil {
			return
		}
		msg, err := t.round(w, prepared, stream, attempt == maxRounds)
		if err == nil && msg != nil {
			err = t.follow(prepared, msg)
		}
		if err != nil {
			if r.Context().Err() != nil {
				return
			}
			status, kind, message := 502, "upstream_error", "upstream request failed"
			if errors.Is(err, errRecord) {
				status, kind, message = 500, "infinitum_error", errRecord.Error()
			}
			if t.streamStarted {
				payload := raw(fields{"error": fields{"message": message, "type": kind}})
				_, _ = io.WriteString(w, "data: "+string(payload)+"\n\ndata: [DONE]\n\n")
			} else {
				problem(w, status, message)
			}
			return
		}
		if msg == nil {
			return
		}
	}
}

func (t *turn) round(w http.ResponseWriter, body object, stream, forced bool) (object, error) {
	resp, closeBody, err := t.call(http.MethodPost, "chat/completions", raw(body))
	if err != nil {
		return nil, err
	}
	defer closeBody()
	if resp.StatusCode/100 != 2 {
		if t.streamStarted {
			return nil, errors.New("later upstream round failed")
		}
		return nil, forward(w, resp)
	}
	model := read[string](body["model"])
	if stream && strings.HasPrefix(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") {
		return t.stream(w, resp, forced, model)
	}
	if t.streamStarted {
		return nil, errors.New("upstream switched out of SSE")
	}
	data, err := buffer(resp.Body)
	if err != nil {
		return nil, err
	}
	msg, data, err := t.classify(data, forced, model)
	if err != nil || msg != nil {
		return msg, err
	}
	copyHeaders(w, resp)
	t.debugHeaders(w.Header())
	if t.debug && (len(t.injected) > 0 || t.rounds > 0) {
		w.Header().Set("X-Infinitum-Memory-Tool-Calls", strconv.Itoa(t.rounds))
	}
	if t.debug && t.rejected > 0 {
		w.Header().Set("X-Infinitum-Memory-Tool-Rejects", strconv.Itoa(t.rejected))
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(data)
	return nil, nil
}

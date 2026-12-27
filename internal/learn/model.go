package learn

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	maxLearningResponse  = 8 << 20
	maxEmbeddingResponse = 4 << 20
)

// ErrConfig marks a terminal configuration problem (a 4xx naming
// max_tokens). The worker fails the job without entering a retry loop;
// retrying an identical request against an identical refusal is pointless.
var ErrConfig = errors.New("learning model rejected the request configuration")

type chatResponse struct {
	Choices []struct {
		Message struct {
			Content          json.RawMessage `json:"content"`
			ToolCalls        json.RawMessage `json:"tool_calls"`
			FunctionCall     json.RawMessage `json:"function_call"`
			ReasoningContent *string         `json:"reasoning_content"`
			Reasoning        *string         `json:"reasoning"`
		} `json:"message"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage struct {
		CompletionTokens any `json:"completion_tokens"`
	} `json:"usage"`
}

// chatCompletion mirrors upstream.py::learning_chat_completion: extra_body
// is merged first and the core non-streaming fields win, so an extension can
// never turn this call into a stream or replace its messages or model. Only
// configured credentials are used, never a caller bearer token, and no
// prompt, body or provider error text is logged or returned.
func (l *Learner) chatCompletion(ctx context.Context, model, prompt string) (*chatResponse, error) {
	base := l.cfg.Learning.BaseURL
	if base == "" {
		base = l.cfg.Upstream.BaseURL
	}
	// An unset extra_body keeps the reference default that suppresses
	// automatic tool parsing; an explicitly empty map merges nothing.
	body := clone(l.cfg.Learning.ExtraBody)
	if l.cfg.Learning.ExtraBody == nil {
		body["tool_choice"] = "none"
	}
	body["model"] = model
	body["messages"] = []map[string]string{
		{"role": "system", "content": "You are a conservative persistent-memory extraction engine. Output strict JSON directly in assistant content. Do not call tools or functions."},
		{"role": "user", "content": prompt},
	}
	body["temperature"] = 0.0
	body["stream"] = false
	if l.cfg.Learning.MaxTokens > 0 {
		body["max_tokens"] = l.cfg.Learning.MaxTokens
	}
	data, err := json.Marshal(body)
	if err != nil {
		return nil, errors.New("unserializable learning request")
	}
	reqCtx, cancel := context.WithTimeout(ctx, l.learningTimeout())
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost,
		strings.TrimRight(base, "/")+"/chat/completions", bytes.NewReader(data))
	if err != nil {
		return nil, errors.New("invalid learning endpoint")
	}
	req.Header.Set("Content-Type", "application/json")
	if key := firstNonEmpty(l.cfg.Learning.APIKey, l.cfg.Upstream.APIKey); key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	resp, err := l.http.Do(req)
	if err != nil {
		return nil, errors.New("learning model transport failed")
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxLearningResponse+1))
	if err != nil || len(raw) > maxLearningResponse {
		return nil, errors.New("learning model response unreadable")
	}
	if resp.StatusCode >= 400 && resp.StatusCode < 500 &&
		(strings.Contains(string(raw), "max_tokens") || strings.Contains(string(raw), "max token")) {
		return nil, fmt.Errorf("%w: HTTP %d", ErrConfig, resp.StatusCode)
	}
	if resp.StatusCode/100 != 2 {
		return nil, fmt.Errorf("learning model returned HTTP %d", resp.StatusCode)
	}
	var out chatResponse
	if json.Unmarshal(raw, &out) != nil {
		return nil, errors.New("learning model response invalid")
	}
	return &out, nil
}

func (l *Learner) learningTimeout() time.Duration {
	return time.Duration(l.cfg.Learning.Timeout * float64(time.Second))
}

// embed mirrors EmbeddingClient.embed: disabled or blank input never calls
// the endpoint; any failure degrades to no vector rather than an error, so
// learning stays available without embeddings.
// embed mirrors EmbeddingClient.embed: disabled or blank input never calls
// the endpoint; any failure — including a non-finite result, which the
// reference stores but the learning write-set must reject — degrades to an
// empty vector so search proceeds without semantics and the row stays
// lexical. Empty, never nil, so engine.Search sees a completed call.
func (l *Learner) embed(text string) []float32 {
	if !l.cfg.Embeddings.Enabled || strings.TrimSpace(text) == "" {
		return []float32{}
	}
	if l.cfg.Embeddings.MaxInput > 0 {
		text = clipRunes(text, l.cfg.Embeddings.MaxInput)
	}
	body, _ := json.Marshal(map[string]any{"model": l.cfg.Embeddings.Model, "input": text})
	ctx, cancel := context.WithTimeout(context.Background(),
		time.Duration(l.cfg.Embeddings.Timeout*float64(time.Second)))
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		strings.TrimRight(l.cfg.Embeddings.BaseURL, "/")+"/embeddings", bytes.NewReader(body))
	if err != nil {
		return []float32{}
	}
	req.Header.Set("Content-Type", "application/json")
	if l.cfg.Embeddings.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+l.cfg.Embeddings.APIKey)
	}
	resp, err := l.http.Do(req)
	if err != nil {
		return []float32{}
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return []float32{}
	}
	var out struct {
		Data []struct {
			Embedding []float32 `json:"embedding"`
		} `json:"data"`
	}
	if json.NewDecoder(io.LimitReader(resp.Body, maxEmbeddingResponse)).Decode(&out) != nil ||
		len(out.Data) == 0 || len(out.Data[0].Embedding) == 0 {
		return []float32{}
	}
	if !allFinite(out.Data[0].Embedding) {
		return []float32{}
	}
	return out.Data[0].Embedding
}

func clipRunes(text string, limit int) string {
	r := []rune(text)
	if len(r) <= limit {
		return text
	}
	return string(r[:limit])
}

// ValidateBaseURL applies the same fixed-shape rules as the foreground:
// HTTP(S) without credentials, query or fragment.
func ValidateBaseURL(base string) error {
	u, err := url.Parse(base)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		(u.Scheme != "http" && u.Scheme != "https") {
		return errors.New("learning.base_url must be HTTP(S) without credentials, query or fragment")
	}
	return nil
}

// extractAssistant mirrors extract_nonstream_assistant: content is text or
// a text-part list; tool_calls and function_call are kept as untrusted data
// metadata only, and a call is never executed.
func extractAssistant(body *chatResponse) (string, map[string]json.RawMessage) {
	if body == nil || len(body.Choices) == 0 {
		return "", nil
	}
	message := body.Choices[0].Message
	var text string
	meta := map[string]json.RawMessage{}
	switch {
	case len(message.Content) == 0:
	case message.Content[0] == '[':
		var parts []json.RawMessage
		if json.Unmarshal(message.Content, &parts) == nil {
			var out []string
			for _, part := range parts {
				var obj struct {
					Text *string `json:"text"`
				}
				if json.Unmarshal(part, &obj) == nil && obj.Text != nil {
					out = append(out, *obj.Text)
				}
			}
			text = strings.Join(out, "\n")
		}
	default:
		_ = json.Unmarshal(message.Content, &text)
	}
	if len(message.ToolCalls) > 0 && string(message.ToolCalls) != "null" {
		meta["tool_calls"] = message.ToolCalls
	}
	if len(message.FunctionCall) > 0 && string(message.FunctionCall) != "null" {
		meta["function_call"] = message.FunctionCall
	}
	return text, meta
}

// responseDiagnostics reproduces learning.py::_response_diagnostics for
// log lines: finish reason shape only, never message content.
func responseDiagnostics(body *chatResponse) string {
	if body == nil || len(body.Choices) == 0 {
		return "finish_reason=None, tool_calls=0, tool_names=[], reasoning_chars=0, completion_tokens=None"
	}
	choice := body.Choices[0]
	names := []string{}
	var calls []struct {
		Function struct {
			Name string `json:"name"`
		} `json:"function"`
	}
	var fn struct {
		Name string `json:"name"`
	}
	if json.Unmarshal(choice.Message.ToolCalls, &calls) == nil {
		for _, call := range calls {
			names = append(names, clipRunes(call.Function.Name, 80))
		}
	}
	if json.Unmarshal(choice.Message.FunctionCall, &fn) == nil && fn.Name != "" {
		names = append(names, clipRunes(fn.Name, 80))
	}
	reasoning := choice.Message.ReasoningContent
	if reasoning == nil {
		reasoning = choice.Message.Reasoning
	}
	reasoningChars := 0
	if reasoning != nil {
		reasoningChars = len(*reasoning)
	}
	return fmt.Sprintf("finish_reason=%q, tool_calls=%d, tool_names=%v, reasoning_chars=%d, completion_tokens=%v",
		choice.FinishReason, len(calls), names, reasoningChars, choiceCompletionTokens(body))
}

func choiceCompletionTokens(body *chatResponse) any {
	if body.Usage.CompletionTokens == nil {
		return "None"
	}
	return body.Usage.CompletionTokens
}

func clone(in map[string]any) map[string]any {
	out := make(map[string]any, len(in)+1)
	for k, v := range in {
		out[k] = v
	}
	return out
}

func finite(x float32) bool { return !math.IsNaN(float64(x)) && !math.IsInf(float64(x), 0) }

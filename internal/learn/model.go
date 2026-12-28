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
	"strconv"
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
	return l.completion(ctx, model, "You are a conservative persistent-memory extraction engine. Output strict JSON directly in assistant content. Do not call tools or functions.", prompt, l.cfg.Learning.MaxTokens)
}

func (l *Learner) completion(ctx context.Context, model, system, prompt string, maxTokens int) (*chatResponse, error) {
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
		{"role": "system", "content": system},
		{"role": "user", "content": prompt},
	}
	body["temperature"] = 0.0
	body["stream"] = false
	if maxTokens > 0 {
		body["max_tokens"] = maxTokens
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

// MaxEmbeddingResponse bounds one embeddings response body on every path.
const MaxEmbeddingResponse = maxEmbeddingResponse

// embed mirrors EmbeddingClient.embed: disabled or blank input never calls
// the endpoint; any failure — including a non-finite or malformed result,
// which the reference stores but the learning write-set must reject —
// degrades to an empty vector so search proceeds without semantics and the
// row stays lexical. Empty, never nil, so engine.Search sees a completed
// call. The deadline is a child of the caller's context, so worker shutdown
// or cancellation interrupts a held embeddings response instead of waiting
// out the configured timeout (PR #69 defect 5).
// Embed uses the same input limits and transport for learning and startup backfill.
func (l *Learner) Embed(ctx context.Context, text string) []float32 {
	if !l.cfg.Embeddings.Enabled || strings.TrimSpace(text) == "" || ctx.Err() != nil {
		return []float32{}
	}
	if l.cfg.Embeddings.MaxInput > 0 {
		text = clipRunes(text, l.cfg.Embeddings.MaxInput)
	}
	body, _ := json.Marshal(map[string]any{"model": l.cfg.Embeddings.Model, "input": text})
	ctx, cancel := context.WithTimeout(ctx,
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
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxEmbeddingResponse+1))
	if err != nil || len(raw) > maxEmbeddingResponse {
		return []float32{}
	}
	vector, err := DecodeEmbedding(raw)
	if err != nil {
		return []float32{}
	}
	return vector
}

// DecodeEmbedding reads data[0].embedding from raw JSON before any float
// conversion (PR #69 defect 6, extended by the second review's finding 1):
// every component must be a strictly finite, float32-representable JSON
// number, and the body must be exactly one complete JSON document.
// Decoding straight into []float32 would silently turn a null element into
// 0.0, a single Decoder.Decode accepted vectors followed by trailing garbage,
// and a naked float32() of an out-of-range finite float64 stores a vector
// component the response encoder and the scorer can never represent. The
// response is untrusted data. Shared by the learning and foreground
// embedding paths so neither can accept a malformed vector.
func DecodeEmbedding(raw []byte) ([]float32, error) {
	// json.Unmarshal requires exactly one complete JSON value with at most
	// whitespace on either side (RFC 8259 whole-text rule; research claims
	// r1/r5): a trailing non-whitespace byte means the document is one
	// malformed document, never a vector plus something ignored.
	var out struct {
		Data []struct {
			Embedding []json.RawMessage `json:"embedding"`
		} `json:"data"`
	}
	if json.Unmarshal(raw, &out) != nil || len(out.Data) == 0 || len(out.Data[0].Embedding) == 0 {
		return nil, errors.New("embedding response has no vector")
	}
	vector := make([]float32, 0, len(out.Data[0].Embedding))
	for _, item := range out.Data[0].Embedding {
		number := bytes.TrimSpace(item)
		// Every element of a just-parsed document is a valid JSON value, so
		// a leading '-' or digit means it is a number token: null, a string
		// like "0.5" (which would decode straight into a json.Number, being
		// a string type), a bool, an object or an array is not (r8).
		if len(number) == 0 || (number[0] != '-' && (number[0] < '0' || number[0] > '9')) {
			return nil, errors.New("embedding component is not a number")
		}
		value, err := strconv.ParseFloat(string(number), 64)
		// Magnitude, not conversion behavior: float64→float32 overflow is
		// implementation-defined (r2), so a component outside the float32
		// representable range is rejected by comparison, never by inspecting
		// what the conversion happened to produce. ParseFloat already fails
		// range on literals beyond float64 (err) and never yields NaN for a
		// JSON token; the finite check keeps the comparison itself total.
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) ||
			value < -math.MaxFloat32 || value > math.MaxFloat32 {
			return nil, errors.New("embedding component is not finite")
		}
		vector = append(vector, float32(value))
	}
	return vector, nil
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
	return assistantParts(body, false)
}

// Only final text is eligible for a plain-text topic summary. Some
// providers put reasoning alongside it in separate text-bearing parts.
func assistantParts(body *chatResponse, finalOnly bool) (string, map[string]json.RawMessage) {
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
					Type string  `json:"type"`
					Text *string `json:"text"`
				}
				if json.Unmarshal(part, &obj) == nil && obj.Text != nil {
					if !finalOnly || obj.Type == "" || obj.Type == "text" || obj.Type == "output_text" {
						out = append(out, *obj.Text)
					}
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

// responseDiagnostics classifies a failed extraction response for the
// empty-answer warning line. Unlike Python _response_diagnostics
// (learning.py:859-889, which prints returned tool names) this is an
// intentional Go-stricter divergence: the response is untrusted data, so
// the line carries only counts, strictly typed numeric usage and a
// finish-reason category from a fixed allowlist - never a provider-supplied
// string of any kind (PR #69 defect 9; the divergence is documented in
// docs/GO_PORT.md).
func responseDiagnostics(body *chatResponse) string {
	if body == nil || len(body.Choices) == 0 {
		return "finish_reason=None, tool_calls=0, reasoning_chars=0, completion_tokens=None"
	}
	choice := body.Choices[0]
	calls := 0
	if raw := choice.Message.ToolCalls; len(raw) > 0 && string(raw) != "null" {
		var list []json.RawMessage
		if json.Unmarshal(raw, &list) == nil {
			calls = len(list)
		}
	} else if raw := choice.Message.FunctionCall; len(raw) > 0 && string(raw) != "null" {
		calls = 1
	}
	reasoning := choice.Message.ReasoningContent
	if reasoning == nil {
		reasoning = choice.Message.Reasoning
	}
	reasoningChars := 0
	if reasoning != nil {
		reasoningChars = len(*reasoning)
	}
	return fmt.Sprintf("finish_reason=%s, tool_calls=%d, reasoning_chars=%d, completion_tokens=%s",
		finishCategory(choice.FinishReason), calls, reasoningChars, completionTokensKind(body))
}

// finishCategory maps a provider finish reason onto the allowlisted
// categories; every other value, including unknown or hostile strings,
// collapses to a constant.
func finishCategory(reason string) string {
	switch reason {
	case "stop", "length", "tool_calls", "content_filter", "function_call":
		return reason
	case "":
		return "None"
	default:
		return "other"
	}
}

// completionTokensKind emits only an integer or a constant: a provider can
// put arbitrary content in usage fields, and it must never reach a log line.
func completionTokensKind(body *chatResponse) string {
	switch value := body.Usage.CompletionTokens.(type) {
	case nil:
		return "None"
	case float64:
		return strconv.FormatInt(int64(value), 10)
	default:
		return "invalid"
	}
}

func clone(in map[string]any) map[string]any {
	out := make(map[string]any, len(in)+1)
	for k, v := range in {
		out[k] = v
	}
	return out
}

func finite(x float32) bool { return !math.IsNaN(float64(x)) && !math.IsInf(float64(x), 0) }

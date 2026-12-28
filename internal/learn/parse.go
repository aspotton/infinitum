package learn

import (
	"encoding/json"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/aspotton/infinitum/internal/recall"
	"github.com/aspotton/infinitum/internal/store"
)

var braceJSON = regexp.MustCompile(`(?s)\{.*\}`)

// parseJSON mirrors MemoryLearner._parse_json: fenced content is unwrapped
// and a greedy brace scan is the fallback. The model output is untrusted.
func parseJSON(text string) map[string]any {
	text = strings.TrimSpace(text)
	if strings.HasPrefix(text, "```") {
		text = strings.TrimSpace(strings.Trim(text, "`"))
		if rest, ok := strings.CutPrefix(text, "json"); ok {
			text = strings.TrimSpace(rest)
		}
	}
	var obj map[string]any
	if json.Unmarshal([]byte(text), &obj) == nil {
		return obj
	}
	match := braceJSON.FindString(text)
	if match == "" {
		return nil
	}
	if json.Unmarshal([]byte(match), &obj) == nil {
		return obj
	}
	return nil
}

// payloadFromToolCalls recovers memory JSON from schema-shaped tool or
// function arguments (learning.py::_memory_payload_from_tool_calls). Only
// arguments that already match the memory-extraction shape are accepted;
// arbitrary tool calls are ignored and nothing is ever executed.
func payloadFromToolCalls(meta map[string]json.RawMessage) map[string]any {
	for _, payload := range toolArguments(meta) {
		if text, isString := payload.(string); isString {
			// Python first tries a strict json.loads of the string (which may
			// legitimately return a bare list), then the fenced fallback.
			var strict any
			if json.Unmarshal([]byte(text), &strict) == nil {
				payload = strict
			} else {
				payload = parseJSON(text)
			}
		}
		if list, isList := payload.([]any); isList {
			payload = map[string]any{"memories": list}
		}
		obj, isObject := payload.(map[string]any)
		if !isObject {
			continue
		}
		if _, isList := obj["memories"].([]any); obj["memories"] != nil && isList {
			return obj
		}
		// A single candidate object as arguments still needs the fields that
		// identify an actual memory record.
		content, _ := obj["content"].(string)
		if content != "" && truthy(obj["memory_type"]) {
			return map[string]any{"memories": []any{obj}}
		}
	}
	return nil
}

// Decode candidate arguments as data. No call is ever dispatched.
func toolArguments(meta map[string]json.RawMessage) []any {
	if meta == nil {
		return nil
	}
	var payloads []any
	if raw, ok := meta["tool_calls"]; ok {
		var calls []struct {
			Function struct {
				Arguments json.RawMessage `json:"arguments"`
			} `json:"function"`
		}
		if json.Unmarshal(raw, &calls) == nil {
			for _, call := range calls {
				payloads = append(payloads, decodeArguments(call.Function.Arguments))
			}
		}
	}
	if raw, ok := meta["function_call"]; ok {
		var fn struct {
			Arguments json.RawMessage `json:"arguments"`
		}
		if json.Unmarshal(raw, &fn) == nil {
			payloads = append(payloads, decodeArguments(fn.Arguments))
		}
	}
	return payloads
}

func truthy(value any) bool {
	switch v := value.(type) {
	case nil:
		return false
	case bool:
		return v
	case string:
		return v != ""
	case float64:
		return v != 0
	case []any:
		return len(v) > 0
	case map[string]any:
		return len(v) > 0
	}
	return true
}

func decodeArguments(raw json.RawMessage) any {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var str string
	if json.Unmarshal(raw, &str) == nil {
		return str
	}
	var anyValue any
	if json.Unmarshal(raw, &anyValue) != nil {
		return nil
	}
	return anyValue
}

// candidate is a validated proposal. The selected mode determines which operations are allowed.
// Invalid items are skipped individually so valid siblings are preserved.
type candidate struct {
	Type, Topic, Content   string
	Importance, Confidence float64
	Hint                   string
	Reinforces             *string
	Supersedes             []string
	Explicit               bool
	Reason                 string
	From, Until            *string
}

// validateCandidate mirrors MemoryCandidate.model_validate plus the
// post-processing in learn(): per-field rejection so valid siblings
// survive, whitespace compaction, lowercased normalized topics, canonical
// remapping, clamped finite scores and null temporal bounds the reference
// cannot parse.
func (l *Learner) validateCandidate(item any, counts []store.TopicCount) (candidate, bool) {
	fields, ok := item.(map[string]any)
	if !ok {
		return candidate{}, false
	}
	out := candidate{Type: "fact", Topic: "general", Importance: .5, Confidence: .7, Hint: "new", Supersedes: []string{}}
	if value, present := fields["memory_type"]; present {
		str, valid := value.(string)
		if !valid || !slices.Contains(memoryTypes, str) {
			return candidate{}, false
		}
		out.Type = str
	}
	if value, present := fields["topic"]; present {
		str, ok := value.(string)
		if !ok {
			return candidate{}, false
		}
		out.Topic = recall.CompactWhitespace(recall.Lower(str))
		if out.Topic == "" {
			out.Topic = "general"
		}
	}
	content, ok := fields["content"].(string)
	if !ok {
		return candidate{}, false
	}
	out.Content = recall.CompactWhitespace(content)
	if out.Content == "" {
		return candidate{}, false
	}
	out.Topic = canonicalTopic(out.Topic, counts, l.cfg.Memory.CanonicalFloor)
	for _, pair := range []struct {
		key  string
		dest *float64
	}{{"importance", &out.Importance}, {"confidence", &out.Confidence}} {
		if value, present := fields[pair.key]; present {
			number, ok := looseFloat(value)
			if !ok {
				return candidate{}, false
			}
			*pair.dest = clampPython(number)
		}
	}
	if value, present := fields["operation_hint"]; present {
		str, ok := value.(string)
		if !ok || str != "new" && str != "reinforce" && str != "supersede" {
			return candidate{}, false
		}
		out.Hint = str
	}
	if value, present := fields["reinforces_memory_id"]; present && value != nil {
		str, ok := value.(string)
		if !ok {
			return candidate{}, false
		}
		out.Reinforces = &str
	}
	if value, present := fields["supersedes_memory_ids"]; present {
		list, ok := value.([]any)
		if !ok {
			return candidate{}, false
		}
		for _, entry := range list {
			str, ok := entry.(string)
			if !ok {
				return candidate{}, false
			}
			out.Supersedes = append(out.Supersedes, str)
		}
	}
	if value, present := fields["explicit_correction"]; present {
		flag, ok := value.(bool)
		if !ok {
			return candidate{}, false
		}
		out.Explicit = flag
	}
	if value, present := fields["reason"]; present {
		str, ok := value.(string)
		if !ok {
			return candidate{}, false
		}
		out.Reason = str
	}
	for _, pair := range []struct {
		key  string
		dest **string
	}{{"valid_from", &out.From}, {"valid_until", &out.Until}} {
		if value, present := fields[pair.key]; present {
			str, _ := value.(string)
			if str != "" && parseISOAccepts(str) {
				keep := str
				*pair.dest = &keep
			}
		}
	}
	return out, true
}

var memoryTypes = []string{"fact", "decision", "preference", "goal", "procedure", "lesson", "episodic"}

// looseFloat accepts the numeric forms pydantic coerces for float fields:
// real numbers and numeric strings; booleans never coerce and non-finite
// numeric strings are rejected outright.
func looseFloat(value any) (float64, bool) {
	switch v := value.(type) {
	case float64:
		return v, true
	case string:
		out, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
		if err != nil || math.IsInf(out, 0) || math.IsNaN(out) {
			return 0, false
		}
		return out, true
	}
	return 0, false
}

// clampPython matches min(1.0, max(0.0, v)) for a possibly-NaN v: Python's
// max returns the first argument when the comparison is false, so NaN lands
// at 0.0. JSON Infinity literals never reach here through the decoder.
func clampPython(v float64) float64 {
	if math.IsNaN(v) {
		return 0
	}
	return min(1, max(0, v))
}

func parseISOAccepts(value string) bool {
	_, ok := parseISO(value)
	return ok
}

// parseISO proves parseability by datetime.fromisoformat (CPython 3.12):
// YYYY-MM-DD or YYYYMMDD, an optional time behind any single separator
// character, an optional Z or +/-HH[:MM[:SS]] offset. A naive value compares
// as UTC, as retrieval._temporal_bound assumes. Callers keep the original
// string; nothing here rewrites it.
func parseISO(value string) (time.Time, bool) {
	rest := value
	take := func(n int) (int, bool) {
		if len(rest) < n {
			return 0, false
		}
		text := rest[:n]
		rest = rest[n:]
		out := 0
		for _, r := range text {
			if r < '0' || r > '9' {
				return 0, false
			}
			out = out*10 + int(r-'0')
		}
		return out, true
	}
	var year, month, day int
	var ok bool
	if len(rest) == 8 && !strings.Contains(rest, "-") {
		if year, ok = take(4); !ok {
			return time.Time{}, false
		}
		if month, ok = take(2); !ok {
			return time.Time{}, false
		}
		if day, ok = take(2); !ok {
			return time.Time{}, false
		}
		if !validDate(year, month, day) {
			return time.Time{}, false
		}
		return time.Date(year, time.Month(month), day, 0, 0, 0, 0, time.UTC), true
	}
	if year, ok = take(4); !ok || !takeByte(&rest, '-') {
		return time.Time{}, false
	}
	if month, ok = take(2); !ok || !takeByte(&rest, '-') {
		return time.Time{}, false
	}
	if day, ok = take(2); !ok || !validDate(year, month, day) {
		return time.Time{}, false
	}
	hour, minute, second, micro := 0, 0, 0, 0
	if len(rest) > 0 {
		rest = rest[1:] // any single separator character is allowed
		count := 0
		for count < 2 && len(rest) > 0 && isDigit(rest[0]) {
			hour = hour*10 + int(rest[0]-'0')
			rest = rest[1:]
			count++
		}
		if count == 0 {
			return time.Time{}, false
		}
		for field := 0; field < 3; field++ {
			if len(rest) == 0 || rest[0] != ':' {
				break
			}
			rest = rest[1:]
			switch field {
			case 0:
				if minute, ok = take(2); !ok {
					return time.Time{}, false
				}
			case 1:
				if second, ok = take(2); !ok {
					return time.Time{}, false
				}
				if len(rest) > 0 && rest[0] == '.' {
					rest = rest[1:]
					digits := 0
					for len(rest) > 0 && isDigit(rest[0]) {
						if digits < 6 {
							micro = micro*10 + int(rest[0]-'0')
						}
						rest = rest[1:]
						digits++
					}
					for digits < 6 {
						micro *= 10
						digits++
					}
					if digits == 0 {
						return time.Time{}, false
					}
				}
				field = 2 // seconds ends the field chain
			}
		}
		if hour > 23 || minute > 59 || second > 59 {
			return time.Time{}, false
		}
	}
	if len(rest) == 0 {
		return time.Date(year, time.Month(month), day, hour, minute, second, micro*1000, time.UTC), true
	}
	if rest[0] == 'Z' || rest[0] == 'z' {
		if len(rest) != 1 {
			return time.Time{}, false
		}
		return time.Date(year, time.Month(month), day, hour, minute, second, micro*1000, time.UTC), true
	}
	if rest[0] != '+' && rest[0] != '-' {
		return time.Time{}, false
	}
	sign := rest[0]
	rest = rest[1:]
	var offsetHour, offsetMinute, offsetSecond int
	if offsetHour, ok = take(2); !ok {
		return time.Time{}, false
	}
	if len(rest) > 0 && rest[0] == ':' {
		rest = rest[1:]
	}
	for len(rest) > 0 {
		if offsetMinute, ok = take(2); !ok {
			return time.Time{}, false
		}
		if len(rest) > 0 && rest[0] == ':' {
			rest = rest[1:]
			if offsetSecond, ok = take(2); !ok {
				return time.Time{}, false
			}
		}
		break
	}
	if len(rest) != 0 || offsetHour > 23 || offsetMinute > 59 || offsetSecond > 59 {
		return time.Time{}, false
	}
	offset := time.Duration(offsetHour*3600+offsetMinute*60+offsetSecond) * time.Second
	if sign == '-' {
		offset = -offset
	}
	return time.Date(year, time.Month(month), day, hour, minute, second, micro*1000, time.UTC).Add(-offset), true
}

func validDate(year, month, day int) bool {
	if year == 0 || month < 1 || month > 12 || day < 1 {
		return false
	}
	days := []int{31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31}
	if month == 2 && year%4 == 0 && (year%100 != 0 || year%400 == 0) {
		return day <= 29
	}
	return day <= days[month-1]
}

func takeByte(rest *string, b byte) bool {
	if len(*rest) == 0 || (*rest)[0] != b {
		return false
	}
	*rest = (*rest)[1:]
	return true
}

func isDigit(b byte) bool { return b >= '0' && b <= '9' }

package recall

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/tiktoken-go/tokenizer/codec"
)

// Keep all request fields, including provider extensions, when injecting.
type Message map[string]json.RawMessage

func (m Message) str(key string) string {
	var val string
	_ = json.Unmarshal(m[key], &val)
	return val
}

func (m Message) text() string {
	var val any
	if json.Unmarshal(m["content"], &val) != nil {
		return ""
	}
	switch v := val.(type) {
	case string:
		return v
	case []any:
		var parts []string
		for _, raw := range v {
			switch p := raw.(type) {
			case string:
				parts = append(parts, p)
			case map[string]any:
				switch p["type"] {
				case "text", "input_text", "output_text":
					if s, ok := p["text"].(string); ok {
						parts = append(parts, s)
					}
				}
			}
		}
		return strings.Join(parts, "\n")
	}
	return ""
}

func queryFromMessages(messages []Message) string {
	var parts []string
	for i := len(messages) - 1; i >= 0 && len(parts) < 4; i-- {
		m := messages[i]
		role := m.str("role")
		if role != "user" && role != "assistant" && role != "tool" {
			continue
		}
		text := m.text()
		if role == "tool" && utf8.RuneCountInString(text) > 500 {
			text = string([]rune(text)[:500])
		}
		if text != "" {
			parts = append([]string{text}, parts...)
		}
	}
	return strings.Join(parts, "\n")
}

type counter func(string) (int, error)

// TextTokens measures one text using the engine's synchronized tokenizer.
func (e *Engine) TextTokens(text string) (int, error) { return e.tokens(text) }

func approximate(text string) (int, error) { return (utf8.RuneCountInString(text) + 2) / 3, nil }

func newCounter(name string) (counter, error) {
	switch name {
	case "fallback":
		return approximate, nil
	case "cl100k_base":
		return codec.NewCl100kBase().Count, nil
	default:
		return nil, fmt.Errorf("unsupported token counter %q", name)
	}
}

func (count counter) messages(messages []Message) (int, error) {
	total := 0
	for _, m := range messages {
		total += 6
		parts := []string{m.text(), m.str("name")}
		if raw := m["tool_calls"]; len(raw) > 0 {
			d := json.NewDecoder(bytes.NewReader(raw))
			d.UseNumber()
			repr, err := pythonRepr(d)
			if err != nil {
				return 0, err
			}
			if repr != "[]" && repr != "None" && repr != "{}" {
				parts = append(parts, repr)
			}
		}
		for _, s := range parts {
			n, err := count(s)
			if err != nil {
				return 0, err
			}
			total += n
		}
	}
	return total, nil
}

// Python's tokenizer budgets str(tool_calls), which preserves JSON key
// order, inserts spaces and quotes strings differently from json.Marshal.
func pythonRepr(d *json.Decoder) (string, error) {
	tok, err := d.Token()
	if err != nil {
		return "", err
	}
	switch t := tok.(type) {
	case json.Delim:
		var parts []string
		for d.More() {
			part, err := pythonRepr(d)
			if err != nil {
				return "", err
			}
			if t == '{' {
				v, err := pythonRepr(d)
				if err != nil {
					return "", err
				}
				part += ": " + v
			}
			parts = append(parts, part)
		}
		end, err := d.Token()
		if err != nil {
			return "", err
		}
		return string(t) + strings.Join(parts, ", ") + fmt.Sprint(end), nil
	case string:
		return quotePython(t), nil
	case nil:
		return "None", nil
	case bool:
		if t {
			return "True", nil
		}
		return "False", nil
	default:
		return fmt.Sprint(t), nil
	}
}

func quotePython(s string) string {
	quote := '\''
	if strings.ContainsRune(s, '\'') && !strings.ContainsRune(s, '"') {
		quote = '"'
	}
	var b strings.Builder
	b.WriteRune(quote)
	for _, r := range s {
		switch r {
		case quote, '\\':
			b.WriteRune('\\')
			b.WriteRune(r)
		case '\n':
			b.WriteString(`\n`)
		case '\t':
			b.WriteString(`\t`)
		case '\r':
			b.WriteString(`\r`)
		default:
			switch {
			case unicode.IsPrint(r):
				b.WriteRune(r)
			case r < 256:
				fmt.Fprintf(&b, `\x%02x`, r)
			case r < 65536:
				fmt.Fprintf(&b, `\u%04x`, r)
			default:
				fmt.Fprintf(&b, `\U%08x`, r)
			}
		}
	}
	b.WriteRune(quote)
	return b.String()
}

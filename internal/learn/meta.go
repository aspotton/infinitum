package learn

import (
	"strings"
	"unicode/utf16"
)

// originContext is the compact provenance block the reference stores under
// metadata.origin_context: only non-empty identity fields, and the derived
// marker only when set, in RequestContext.compact key order.
type originContext struct {
	User    string `json:"user_id,omitempty"`
	Project string `json:"project_id,omitempty"`
	CWD     string `json:"cwd,omitempty"`
	Derived bool   `json:"project_derived_from_cwd,omitempty"`
}

// memoryMeta renders metadata_json exactly as create_memory does with
// json.dumps(..., separators=(",",":")) under ensure_ascii: compact
// separators, insertion order, and \u escapes for everything non-ASCII or
// below 0x20, with astral characters as surrogate pairs.
func memoryMeta(reason string, origin originContext) string {
	var b strings.Builder
	b.WriteString(`{"extraction_reason":`)
	b.WriteString(pyString(reason))
	b.WriteString(`,"origin_context":{`)
	first := true
	for _, pair := range [][2]string{{"user_id", origin.User}, {"project_id", origin.Project}, {"cwd", origin.CWD}} {
		if pair[1] != "" {
			if !first {
				b.WriteByte(',')
			}
			b.WriteString(pyString(pair[0]))
			b.WriteByte(':')
			b.WriteString(pyString(pair[1]))
			first = false
		}
	}
	if origin.Derived {
		if !first {
			b.WriteByte(',')
		}
		b.WriteString(`"project_derived_from_cwd":true`)
	}
	b.WriteString("}}")
	return b.String()
}

// pyString quotes text with the escape table of Python's json encoder.
func pyString(value string) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range value {
		switch r {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		case 8:
			b.WriteString(`\b`)
		case 12:
			b.WriteString(`\f`)
		default:
			if r < 0x20 || r > 0x7e {
				if r <= 0xffff {
					b.WriteString(`\u`)
					b.WriteString(hex4(r))
				} else {
					hi, lo := utf16.EncodeRune(r)
					b.WriteString(`\u`)
					b.WriteString(hex4(rune(hi)))
					b.WriteString(`\u`)
					b.WriteString(hex4(rune(lo)))
				}
			} else {
				b.WriteRune(r)
			}
		}
	}
	b.WriteByte('"')
	return b.String()
}

func hex4(r rune) string {
	const digits = "0123456789abcdef"
	out := []byte{digits[byte(r>>12)&0xf], digits[byte(r>>8)&0xf], digits[byte(r>>4)&0xf], digits[byte(r)&0xf]}
	return string(out)
}

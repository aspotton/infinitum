package store

import (
	"cmp"
	"slices"
	"strings"
	"unicode/utf8"
)

// ScanFilters holds just the three query-independent parts of Shortlist.
// Build it only from the complete set of active rows. FTS stays in SQLite.
type ScanFilters struct {
	authority      []string
	content, topic []lengthEntry
}

type lengthEntry struct {
	id     string
	length int
}

func NewScanFilters(rows []Candidate) *ScanFilters {
	f := &ScanFilters{
		content: make([]lengthEntry, 0, len(rows)),
		topic:   make([]lengthEntry, 0, len(rows)),
	}
	for _, c := range rows {
		m := c.Memory
		if (m.Type == "decision" || m.Type == "goal") && m.Importance >= .85 {
			f.authority = append(f.authority, m.ID)
		}
		f.content = append(f.content, lengthEntry{m.ID, windowLength(m.Content)})
		f.topic = append(f.topic, lengthEntry{m.ID, windowLength(m.Topic)})
	}
	byLength := func(a, b lengthEntry) int { return cmp.Compare(a.length, b.length) }
	slices.SortFunc(f.content, byLength)
	slices.SortFunc(f.topic, byLength)
	return f
}

// SQLite LENGTH(text) stops at the first NUL. Mirrors the six ASCII
// whitespace removals in the SQL path, not Unicode normalization. Strings
// beyond the phrase limit always qualify, even if most characters are spaces.
func windowLength(s string) int {
	length, raw := 0, 0
	for _, r := range s {
		if r == 0 {
			break
		}
		raw++
		if raw > 8192 {
			return 0
		}
		if r != ' ' && (r < 9 || r > 13) {
			length++
		}
	}
	return length
}

func (f *ScanFilters) match(arm, norm string, limit int) (ids []string, saturated bool) {
	if arm == "authority" {
		return f.authority, len(f.authority) >= limit
	}
	entries := f.content
	if arm == "topic-length" {
		entries = f.topic
	}
	text, _, _ := strings.Cut(norm, "\x00")
	bound := 4 * utf8.RuneCountInString(text)
	// The limit-th entry tells us whether this arm alone forces a scan.
	// Avoid materializing a candidate list that would be discarded.
	if len(entries) >= limit && entries[limit-1].length <= bound {
		return nil, true
	}
	for _, e := range entries {
		if e.length > bound {
			break
		}
		ids = append(ids, e.id)
	}
	return ids, false
}

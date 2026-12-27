package recall

import (
	"encoding/json"
	"regexp"
	"strings"
	"unicode/utf8"
)

// LatestUser excludes the earlier conversation and tool results used in
// retrieval. A request with no user message has an empty recorded query.
func LatestUser(messages []Message) string {
	for i := len(messages) - 1; i >= 0; i-- {
		if messages[i].str("role") == "user" {
			return StripMemoryBlock(messages[i].text())
		}
	}
	return ""
}

// Match compiler.strip_memory_block. RE2 bounds the work on unterminated
// echoes. Only derived records pass through this filter, never the wire copy.
var (
	memoryPair = regexp.MustCompile(`(?s)<infinitum_memory>.*?</infinitum_memory>`)
	toolFooter = regexp.MustCompile(`(?s)\n*Deeper detail is available via the [\pL\pN_]+(?: and [\pL\pN_]+)? tools using the memory ids above\..*?tool name\.`)
)

func StripMemoryBlock(text string) string {
	if strings.Contains(text, "<infinitum_memory>") {
		text = memoryPair.ReplaceAllString(text, "")
	}
	if strings.Contains(text, "Deeper detail is available via the ") {
		text = toolFooter.ReplaceAllString(text, "")
	}
	before, _, _ := strings.Cut(text, openBlock)
	return before
}

// ToolResults matches routes.openai._tool_results. Only caller messages in
// the last turn are eligible, never the proxy's private retrieval rounds.
func ToolResults(messages []Message) string {
	for i := len(messages) - 1; i >= 0; i-- {
		if messages[i].str("role") == "user" {
			messages = messages[i+1:]
			break
		}
	}
	names := make(map[string]string)
	for _, m := range messages {
		if m.str("role") != "assistant" {
			continue
		}
		var calls []struct {
			ID       string
			Function struct{ Name string }
		}
		if json.Unmarshal(m["tool_calls"], &calls) != nil {
			continue
		}
		for _, call := range calls {
			if call.ID != "" && call.Function.Name != "" {
				names[call.ID] = call.Function.Name
			}
		}
	}
	const marker = " [truncated]"
	var entries []string
	total := 0
	for _, m := range messages {
		if m.str("role") != "tool" {
			continue
		}
		name := names[m.str("tool_call_id")]
		if name == "" {
			name = "tool"
		}
		content := strings.Join(strings.Fields(StripMemoryBlock(m.text())), " ")
		entry := "[" + name + "] " + content
		if utf8.RuneCountInString(entry) > 1200 {
			// Cap the entire entry even for an oversized tool name.
			entry = string([]rune(entry)[:1200-len(marker)]) + marker
		}
		if total > 0 {
			total++
		}
		total += utf8.RuneCountInString(entry)
		if total > 4000 {
			break
		}
		entries = append(entries, entry)
	}
	return strings.Join(entries, "\n")
}

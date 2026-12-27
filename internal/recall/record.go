package recall

import (
	"regexp"
	"strings"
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

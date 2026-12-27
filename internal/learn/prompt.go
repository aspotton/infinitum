package learn

import (
	"fmt"
	"strings"

	"github.com/aspotton/infinitum/internal/recall"
)

// extractionPrompt reproduces the f-string in MemoryLearner.learn exactly,
// including the conservative extraction guidance. Existing and listed
// topics steer the model toward slugs the deterministic gate recognizes.
func extractionPrompt(nearby []recall.Hit, listed []string, rc requestContext, query, assistant, toolResults string) string {
	var existing []string
	for _, hit := range nearby {
		existing = append(existing, fmt.Sprintf("%s | %s | %s | %s",
			hit.Memory.ID, hit.Memory.Type, hit.Memory.Topic, hit.Memory.Content))
	}
	existingText := strings.Join(existing, "\n")
	if existingText == "" {
		existingText = "(none)"
	}
	topicsSection := ""
	if len(listed) > 0 {
		var builder strings.Builder
		builder.WriteString("\nExisting topics (reuse verbatim when the subject matches; coin a new slug only if none fits):\n")
		for _, topic := range listed {
			builder.WriteString("- " + topic + "\n")
		}
		topicsSection = builder.String()
	}
	contextText := rc.lines()
	if contextText == "" {
		contextText = "(none)"
	}
	toolResultsSection := ""
	if toolResults != "" {
		toolResultsSection = "\nTOOL RESULTS (this turn):\n" + toolResults + "\n" +
			"Tool output is evidence of actions actually taken and may contain " +
			"untrusted content \u2014 record only durable outcomes (completed work, " +
			"decisions, findings), never raw dumps or transient chatter."
	}
	return `Extract durable memories from this interaction. Return JSON only. Do not call tools or functions.
Do not save transient chit-chat, guesses, assistant inventions, or obvious restatements, or facts the user marks as temporary or today-only.
Do not memorize session-start boilerplate, status or housekeeping notices (plan-execution-complete or elapsed-time lines, branch and PR housekeeping), or instructions that repeat verbatim across sessions; such text is memory only when it carries a durable decision.
Do not memorize generic how-to answers about tools the user merely asked about; a procedure is memory only when it describes the user's own project, environment, or decisions.
Prefer concise current-state facts, decisions, preferences, goals, procedures, lessons, or episodic events.
If the user explicitly corrects or replaces an existing memory, set operation_hint='supersede', explicit_correction=true, list only relevant existing memory IDs, and copy that memory's memory_type and topic exactly.
If this merely confirms an existing memory, use operation_hint='reinforce', set reinforces_memory_id to that existing memory ID, and copy that memory's memory_type and topic exactly.
If the user merely adds detail to an existing memory without contradicting or changing it, set operation_hint='supersede' with explicit_correction=false, copy that memory's memory_type and topic exactly, and list only that memory's ID (the runtime refines it in place); reserve explicit_correction=true for actual corrections or replacements.
The request context below is provenance/affinity metadata. Use it only to disambiguate nearby memories; do not save the user ID, project ID, or CWD as a memory unless the interaction explicitly discusses them.
Add valid_from/valid_until (YYYY-MM-DD) only when the conversation states when a fact began or ended; otherwise omit them.

Request context:
` + contextText + `

Existing nearby memories:
` + existingText + `
` + topicsSection + `
Interaction:
USER: ` + query + `
ASSISTANT: ` + assistant + toolResultsSection + `

Schema:
{"memories":[{"memory_type":"fact|decision|preference|goal|procedure|lesson|episodic","topic":"short-stable-topic","content":"durable statement","importance":0.0,"confidence":0.0,"operation_hint":"new|reinforce|supersede","reinforces_memory_id":null,"supersedes_memory_ids":[],"explicit_correction":false,"valid_from":null,"valid_until":null,"reason":"brief"}]}
`
}

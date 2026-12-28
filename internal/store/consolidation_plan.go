package store

// Members come from the deterministic cluster, never a model-provided list.
type ConsolidationDecision struct {
	Members  []string
	Survivor string
	Content  string
	Conflict bool
}

type ConsolidationPlan struct {
	Clusters  int
	Skipped   int
	Decisions []ConsolidationDecision
}

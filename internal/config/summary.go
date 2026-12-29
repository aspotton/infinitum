package config

import "errors"

// Summaries uses the Python YAML keys. Run is set by the Go runtime, independently
// of Enabled, since the Python default must not enable work on an imported DB.
type Summaries struct {
	Run       bool    `yaml:"-"`
	Enabled   bool    `yaml:"topic_summaries"`
	Min       int     `yaml:"topic_summary_min_memories"`
	Debounce  float64 `yaml:"topic_summary_debounce_seconds"`
	Threshold int     `yaml:"topic_summary_update_threshold"`
	Changed   int     `yaml:"topic_summary_max_changed_memories"`
	Context   int     `yaml:"topic_summary_context_memories"`
	Bootstrap int     `yaml:"topic_summary_bootstrap_max_memories"`
	Tokens    int     `yaml:"topic_summary_max_tokens"`
	Fallback  int     `yaml:"topic_summary_fallback_memories"`
}

func (s Summaries) Validate() error {
	if !s.Enabled {
		return errors.New("--topic-summaries requires learning.topic_summaries")
	}
	if !(s.Debounce >= 0 && s.Debounce <= 86400) || s.Min < 1 || s.Threshold < 1 ||
		s.Changed < 1 || s.Changed > 256 || s.Context < 0 || s.Context > 256 ||
		s.Bootstrap < 1 || s.Bootstrap > 256 || s.Fallback < 1 || s.Fallback > 256 || s.Tokens < 1 || s.Tokens > 65536 {
		return errors.New("invalid topic summary limits, threshold or debounce")
	}
	return nil
}

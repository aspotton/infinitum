package config

import (
	"errors"
	"strings"
)

// The Go runtime must opt in to merging independently of the Python setting.
type Consolidation struct {
	Run        bool    `yaml:"-"`
	Enabled    bool    `yaml:"consolidation"`
	Interval   float64 `yaml:"consolidation_interval_seconds"`
	MinChanged int     `yaml:"consolidation_min_changed_memories"`
	Limit      int     `yaml:"consolidation_max_memories_per_pass"`
	Tokens     int     `yaml:"consolidation_max_tokens"`
}

func (c Config) ValidateConsolidation() error {
	l := c.Learning
	s := l.Consolidation
	switch {
	case !l.Evolve:
		return errors.New("--consolidate requires --learn-evolve")
	case !s.Enabled:
		return errors.New("--consolidate requires learning.consolidation")
	case !c.Memory.Enabled:
		return errors.New("--consolidate requires memory.enabled")
	case strings.TrimSpace(l.Model) == "":
		return errors.New("--consolidate requires learning.model")
	case !(s.Interval >= 0 && s.Interval <= 9e9) || s.MinChanged < 1 || s.Limit < 2 || s.Limit > 256 || s.Tokens < 1 || s.Tokens > 65536:
		return errors.New("invalid consolidation interval, churn threshold, pass size or token budget")
	}
	return nil
}

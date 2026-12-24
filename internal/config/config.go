// Package config reads only the settings that affect offline retrieval.
// Database paths, upstream credentials and learner settings cannot start I/O.
package config

import (
	"errors"
	"os"
	"regexp"

	"go.yaml.in/yaml/v3"
)

type Memory struct {
	Tools      bool    `yaml:"tools_enabled"`
	Enabled    bool    `yaml:"enabled"`
	Candidates int     `yaml:"retrieve_candidates"`
	Threshold  int     `yaml:"full_scan_threshold"`
	Minimum    float64 `yaml:"minimum_retrieval_score"`
	Relevance  float64 `yaml:"minimum_relevance_score"`
	Inject     int     `yaml:"inject_max_memories"`
	Dedup      float64 `yaml:"dedup_similarity"`
	HalfLife   float64 `yaml:"freshness_half_life_days"`
}
type Context struct {
	Window    int    `yaml:"model_context_window"`
	Output    int    `yaml:"reserve_output_tokens"`
	Free      int    `yaml:"reserve_free_tokens"`
	MaxMemory int    `yaml:"max_memory_tokens"`
	Role      string `yaml:"memory_message_role"`
	Position  string `yaml:"inject_position"`
}
type Embeddings struct {
	Enabled bool   `yaml:"enabled"`
	Model   string `yaml:"model"`
}
type Affinity struct {
	Enabled bool    `yaml:"enabled"`
	User    float64 `yaml:"user_affinity_bonus"`
	Project float64 `yaml:"project_affinity_bonus"`
	CWD     float64 `yaml:"cwd_affinity_bonus"`
}
type Weights struct {
	Semantic   float64
	Lexical    float64
	Importance float64
	Confidence float64
	Freshness  float64
	Topic      float64
	Evidence   float64
}

func (w Weights) Total() float64 {
	return w.Semantic + w.Lexical + w.Importance + w.Confidence + w.Freshness + w.Topic + w.Evidence
}

type Config struct {
	Memory     Memory     `yaml:"memory"`
	Context    Context    `yaml:"context"`
	Embeddings Embeddings `yaml:"embeddings"`
	Affinity   Affinity   `yaml:"request_context"`
	Weights    Weights    `yaml:"retrieval_weights"`
}

func Defaults() Config {
	return Config{
		Memory:     Memory{Enabled: true, Tools: true, Candidates: 50, Threshold: 500, Minimum: .25, Relevance: .08, Inject: 8, Dedup: .88, HalfLife: 120},
		Context:    Context{Window: 262144, Output: 32768, Free: 16384, MaxMemory: 100000, Role: "system", Position: "suffix"},
		Embeddings: Embeddings{Model: "text-embedding-3-small"},
		Affinity:   Affinity{Enabled: true, User: .03, Project: .07, CWD: .01},
		Weights:    Weights{Semantic: .45, Lexical: .18, Importance: .14, Confidence: .10, Freshness: .05, Topic: .08},
	}
}

// Expand scalar values after parsing, so environment text cannot inject YAML
// keys. Empty-but-set variables stay empty, as with config.py::_expand_env.
var envPattern = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}`)

func expand(n *yaml.Node) {
	if n.Kind == yaml.ScalarNode && n.Tag == "!!str" && envPattern.MatchString(n.Value) {
		n.Value = envPattern.ReplaceAllStringFunc(n.Value, func(match string) string {
			groups := envPattern.FindStringSubmatch(match)
			if v, ok := os.LookupEnv(groups[1]); ok {
				return v
			}
			return groups[2]
		})
		n.Style = 0
		n.Tag = ""
	}
	for i, child := range n.Content {
		if n.Kind != yaml.MappingNode || i%2 == 1 {
			expand(child)
		}
	}
}

func Load(path string) (Config, error) {
	cfg := Defaults()
	if path == "" {
		return cfg, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	var doc yaml.Node
	if err = yaml.Unmarshal(data, &doc); err != nil {
		return Config{}, errors.New("invalid YAML config")
	}
	if len(doc.Content) > 0 {
		expand(&doc)
		if err = doc.Decode(&cfg); err != nil {
			return Config{}, errors.New("invalid retrieval or context setting")
		}
	}
	m, c := cfg.Memory, cfg.Context
	if !(cfg.Weights.Total() > 0) || m.Candidates < 1 || m.Candidates > 1_000_000 || m.Threshold < 0 || m.Inject < 1 ||
		c.Window < 0 || c.Output < 0 || c.Free < 0 || c.MaxMemory < 0 ||
		(c.Role != "developer" && c.Role != "system") || (c.Position != "suffix" && c.Position != "prefix") {
		return Config{}, errors.New("invalid retrieval weights, limits or injection settings")
	}
	return cfg, nil
}

// Package config reads retrieval and proxy settings. Go server controls are
// separate from the Python listener and database settings.
package config

import (
	"errors"
	"os"
	"regexp"
	"strings"

	"go.yaml.in/yaml/v3"
)

type Upstream struct {
	BaseURL     string  `yaml:"base_url"`
	APIKey      string  `yaml:"api_key"`
	Passthrough bool    `yaml:"passthrough_authorization"`
	Timeout     float64 `yaml:"timeout_seconds"`
}

// DefaultTopicSelection is shared by the learner and serve's flag defaults.
const DefaultTopicSelection = "relevance"

// Learning holds the queue settings used by the opt-in Go workers. The model
// keys matter only while extraction is enabled. ExtraBody stays
// nil until YAML names it, so the reference's tool_choice default survives.
type Learning struct {
	TopicSelection  string         `yaml:"-"` // Explicit Go runtime setting.
	Consolidation   Consolidation  `yaml:",inline"`
	Maintenance     bool           `yaml:"-"` // Explicit Go runtime setting.
	Summary         Summaries      `yaml:",inline"`
	Evolve          bool           `yaml:"-"` // Set by the Go startup plan.
	Enabled         bool           `yaml:"enabled"`
	SkipSubsessions bool           `yaml:"skip_subsessions"`
	SkipBusy        bool           `yaml:"skip_when_upstream_busy"`
	Grace           float64        `yaml:"upstream_idle_grace_seconds"`
	Poll            float64        `yaml:"poll_interval_seconds"`
	Timeout         float64        `yaml:"timeout_seconds"`
	Attempts        int            `yaml:"max_attempts"`
	Model           string         `yaml:"model"`
	BaseURL         string         `yaml:"base_url"`
	APIKey          string         `yaml:"api_key"`
	MaxTokens       int            `yaml:"max_tokens"`
	ExtraBody       map[string]any `yaml:"extra_body"`
}

type Memory struct {
	StreamReasoning   string   `yaml:"stream_reasoning"`
	ReasoningFields   []string `yaml:"reasoning_delta_fields"`
	Tools             bool     `yaml:"tools_enabled"`
	Enabled           bool     `yaml:"enabled"`
	Candidates        int      `yaml:"retrieve_candidates"`
	Threshold         int      `yaml:"full_scan_threshold"`
	Minimum           float64  `yaml:"minimum_retrieval_score"`
	Relevance         float64  `yaml:"minimum_relevance_score"`
	Inject            int      `yaml:"inject_max_memories"`
	Dedup             float64  `yaml:"dedup_similarity"`
	HalfLife          float64  `yaml:"freshness_half_life_days"`
	Reinforce         float64  `yaml:"reinforce_similarity"`
	ReinforceSemantic float64  `yaml:"reinforce_semantic_similarity"`
	HintMinScore      float64  `yaml:"reinforce_hint_min_score"`
	HintMinLexical    float64  `yaml:"reinforce_hint_min_lexical"`
	HintMinSemantic   float64  `yaml:"reinforce_hint_min_semantic"`
	SupersedeFloor    float64  `yaml:"supersede_similarity_floor"`
	EpisodicDays      float64  `yaml:"episodic_retention_days"`
	CanonicalFloor    float64  `yaml:"topic_canonical_floor"`
	PromptTopics      int      `yaml:"topic_canonicalization_prompt_topics"`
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
	BaseURL  string  `yaml:"base_url"`
	APIKey   string  `yaml:"api_key"`
	Timeout  float64 `yaml:"timeout_seconds"`
	MaxInput int     `yaml:"max_input_chars"`
	Enabled  bool    `yaml:"enabled"`
	Model    string  `yaml:"model"`
}
type Affinity struct {
	DeriveProject bool     `yaml:"derive_project_from_cwd"`
	Forward       bool     `yaml:"forward_to_headroom"`
	Users         []string `yaml:"user_headers"`
	Projects      []string `yaml:"project_headers"`
	Directories   []string `yaml:"cwd_headers"`
	Enabled       bool     `yaml:"enabled"`
	User          float64  `yaml:"user_affinity_bonus"`
	Project       float64  `yaml:"project_affinity_bonus"`
	CWD           float64  `yaml:"cwd_affinity_bonus"`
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
	Learning   Learning   `yaml:"learning"`
	Upstream   Upstream   `yaml:"upstream"`
	Memory     Memory     `yaml:"memory"`
	Context    Context    `yaml:"context"`
	Embeddings Embeddings `yaml:"embeddings"`
	Affinity   Affinity   `yaml:"request_context"`
	Weights    Weights    `yaml:"retrieval_weights"`
}

func Defaults() Config {
	return Config{
		Learning:   Learning{TopicSelection: DefaultTopicSelection, Consolidation: Consolidation{Interval: 604800, MinChanged: 8, Limit: 60, Tokens: 2048}, Summary: Summaries{Enabled: true, Min: 3, Debounce: 60, Threshold: 3, Changed: 6, Context: 4, Bootstrap: 8, Tokens: 512, Fallback: 12}, Enabled: true, SkipSubsessions: true, SkipBusy: true, Grace: 5, Poll: 1, Timeout: 600, Attempts: 5, MaxTokens: 1024},
		Upstream:   Upstream{BaseURL: "http://localhost:4000/v1", Timeout: 300, Passthrough: true},
		Memory:     Memory{StreamReasoning: "live", ReasoningFields: []string{"reasoning_content", "reasoning"}, Enabled: true, Tools: true, Candidates: 50, Threshold: 500, Minimum: .25, Relevance: .08, Inject: 8, Dedup: .88, HalfLife: 120, Reinforce: .86, ReinforceSemantic: .90, HintMinScore: .55, HintMinLexical: .40, HintMinSemantic: .72, SupersedeFloor: .30, EpisodicDays: 30, CanonicalFloor: .85, PromptTopics: 40},
		Context:    Context{Window: 262144, Output: 32768, Free: 16384, MaxMemory: 100000, Role: "system", Position: "suffix"},
		Embeddings: Embeddings{BaseURL: "http://localhost:8000/v1", Timeout: 60, MaxInput: 4096, Model: "text-embedding-3-small"},
		Affinity: Affinity{Enabled: true, DeriveProject: true,
			Users:       []string{"x-infinitum-user-id", "x-opencode-user-id", "x-opencode-user", "x-headroom-user-id", "x-litellm-user-id"},
			Projects:    []string{"x-infinitum-project-id", "x-opencode-project-id", "x-opencode-project", "x-headroom-project-id"},
			Directories: []string{"x-infinitum-cwd", "x-opencode-directory", "x-opencode-cwd", "x-headroom-cwd"},
			User:        .03, Project: .07, CWD: .01},
		Weights: Weights{Semantic: .45, Lexical: .18, Importance: .14, Confidence: .10, Freshness: .05, Topic: .08},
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
	return load(path, nil)
}

// ServeSections contains only process settings. Other commands, including
// replay and offline database tools, never interpret these controls.
type ServeSections struct {
	Runtime map[string]string `yaml:"runtime"`
	MCP     mcpSection        `yaml:"mcp"`
}

type mcpSection map[string]string

// Keep a single parser for tool names and bounds across all input sources.
// YAML additionally permits a natural sequence under mcp.tools.
func (section *mcpSection) UnmarshalYAML(node *yaml.Node) error {
	var items map[string]yaml.Node
	if err := node.Decode(&items); err != nil {
		return err
	}
	*section = make(mcpSection)
	for key, item := range items {
		var value string
		if key == "tools" && item.Kind == yaml.SequenceNode {
			var tools []string
			if err := item.Decode(&tools); err != nil {
				return err
			}
			value = strings.Join(tools, ",")
		} else if err := item.Decode(&value); err != nil {
			return err
		}
		(*section)[key] = value
	}
	return nil
}

func LoadServe(path string) (Config, ServeSections, error) {
	var sections ServeSections
	cfg, err := load(path, &sections)
	return cfg, sections, err
}

func load(path string, sections *ServeSections) (Config, error) {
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
		if sections != nil {
			if err = doc.Decode(sections); err != nil {
				return Config{}, errors.New("invalid runtime or mcp settings (expected scalar values)")
			}
		}
		if err = doc.Decode(&cfg); err != nil {
			return Config{}, errors.New("invalid retrieval or context setting")
		}
	}
	m, c := cfg.Memory, cfg.Context
	if !(cfg.Weights.Total() > 0) || m.Candidates < 1 || m.Candidates > 1_000_000 || m.Threshold < 0 || m.Inject < 1 ||
		m.EpisodicDays < 0 || !(m.CanonicalFloor >= 0 && m.CanonicalFloor <= 1) || m.PromptTopics < 0 || m.PromptTopics > 1000 ||
		c.Window < 0 || c.Output < 0 || c.Free < 0 || c.MaxMemory < 0 ||
		(c.Role != "developer" && c.Role != "system") || (c.Position != "suffix" && c.Position != "prefix") {
		return Config{}, errors.New("invalid retrieval weights, limits or injection settings")
	}
	return cfg, nil
}

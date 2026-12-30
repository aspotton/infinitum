package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/jobs"
	"github.com/aspotton/infinitum/internal/learn"
	"github.com/aspotton/infinitum/internal/mcp"
	"github.com/aspotton/infinitum/internal/proxy"
)

type serveOptions struct {
	mcp                                     mcp.Options
	endpoint                                *mcp.Endpoint
	cfg                                     config.Config
	profile, listen, tokenizer              string
	source, snapshot, record                string
	workers                                 int
	admin, timings, check, testIDs, newOnly bool
	now                                     time.Time
}

func (o *serveOptions) learning() bool { return o.newOnly || o.cfg.Learning.Evolve }

func (o *serveOptions) report(out io.Writer) error {
	mode, path := "record-db", o.record
	if o.source != "" {
		mode, path = "source", o.source
	}
	if o.snapshot != "" {
		mode, path = "snapshot", o.snapshot
	}
	l := o.cfg.Learning
	mcpStatus := o.endpoint.Status()
	if o.endpoint != nil {
		mcpStatus["listen"] = o.mcp.Listen
		mcpStatus["path"] = o.mcp.Path
	}
	// Allowlist only. Never print the full config, credentials, URLs, extra_body
	// or raw environment even for a development build.
	return json.NewEncoder(out).Encode(map[string]any{
		"mcp": mcpStatus, "profile": o.profile, "listen": o.listen, "database_mode": mode, "database": path,
		"read_only": o.record == "", "admin_writes_enabled": o.admin, "job_workers": o.workers,
		"learning_enabled": o.learning(), "evolution_enabled": l.Evolve,
		"topic_selection": l.TopicSelection, "topic_summaries_enabled": l.Summary.Run, "maintenance_enabled": l.Maintenance,
		"consolidation_enabled": l.Consolidation.Run, "tokenizer": o.tokenizer,
		"embeddings_enabled": o.cfg.Embeddings.Enabled, "memory_tools_enabled": o.cfg.Memory.Tools && o.cfg.Memory.Enabled, "timings": o.timings,
	})
}

func parseServe(args []string, log io.Writer) (*serveOptions, error) {
	o := &serveOptions{}
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(log)
	fs.Usage = func() {
		fmt.Fprintln(log, `Usage: infinitum serve [flags]

  infinitum serve --config config.yaml --check
  infinitum serve --record-db trial.db --config config.yaml --profile full
  infinitum serve --source live.db --timings --mcp --mcp-tools search,get

For offline topic diagnostics, use infinitum topic-audit --help.
Flags override INFINITUM_* variables, then runtime YAML, then profile defaults.
Set a boolean explicitly with --flag=false. See GO_STARTUP.md in the release package.`)
		fs.PrintDefaults()
	}
	file := fs.String("config", os.Getenv("INFINITUM_CONFIG"), "YAML file (INFINITUM_CONFIG)")
	fs.BoolVar(&o.check, "check", false, "validate and print effective settings without opening SQLite or listening")
	clock := fs.String("now", "", "freeze timestamps for scripted comparisons only (RFC3339)")
	fs.BoolVar(&o.testIDs, "test-ids", false, "deterministic IDs in scripted comparisons only (requires --now)")
	fs.StringVar(&o.profile, "profile", "manual", "manual or full (evolution, maintenance and configured topic jobs)")
	fs.StringVar(&o.snapshot, "snapshot", "", "standalone read-only backup")
	fs.StringVar(&o.source, "source", "", "create a temporary read-only snapshot of a live store")
	fs.StringVar(&o.record, "record-db", "", "existing dedicated writable database")
	fs.StringVar(&o.listen, "listen", "127.0.0.1:8789", "HTTP host:port")
	fs.StringVar(&o.tokenizer, "tokenizer", "fallback", "fallback or cl100k_base")
	fs.BoolVar(&o.timings, "timings", false, "log timing and retrieval diagnostics without payloads")
	fs.BoolVar(&o.admin, "admin-writes", false, "allow manual memory creation and archive on a trusted recorder")
	fs.IntVar(&o.workers, "job-workers", 0, "workers for preparation and learning (1-16, zero disables)")
	fs.BoolVar(&o.newOnly, "learn-new", false, "create-only learning on enrolled chats")
	l := &o.cfg.Learning
	fs.BoolVar(&l.Evolve, "learn-evolve", false, "create, reinforce, refine and supersede memories")
	fs.StringVar(&l.TopicSelection, "topic-selection", config.DefaultTopicSelection, "additional extraction topic names: relevance or frequency")
	fs.BoolVar(&l.Summary.Run, "topic-summaries", false, "refresh changed topics during evolution")
	fs.BoolVar(&l.Maintenance, "maintenance", false, "track access, retire episodes, compress history and backfill embeddings")
	fs.BoolVar(&l.Consolidation.Run, "consolidate", false, "merge eligible clusters when enabled in YAML")
	fs.BoolVar(&o.cfg.Memory.Tools, "memory-tools", true, "offer private chat memory tools (default from memory.tools_enabled)")
	fs.StringVar(&l.Model, "learning-model", "", "override learning.model")
	fs.BoolVar(&o.cfg.Embeddings.Enabled, "embeddings", false, "override embeddings.enabled")
	fs.StringVar(&o.cfg.Embeddings.Model, "embeddings-model", "", "override embeddings.model")
	fs.BoolVar(&o.mcp.Enabled, "mcp", false, "enable the separate read-only MCP server (INFINITUM_MCP_ENABLED)")
	fs.StringVar(&o.mcp.Listen, "mcp-listen", "127.0.0.1:8790", "MCP IP:port")
	fs.StringVar(&o.mcp.Path, "mcp-path", "/mcp", "Streamable HTTP endpoint")
	fs.StringVar(&o.mcp.Tools, "mcp-tools", "search,get", "comma-separated MCP tool allowlist")
	fs.IntVar(&o.mcp.MaxResults, "mcp-max-results", 10, "maximum search results per MCP request (1-50)")
	fs.StringVar(&o.mcp.TokenFile, "mcp-token-file", "", "file containing a bearer token (alternative to INFINITUM_MCP_TOKEN)")
	fs.BoolVar(&o.mcp.AllowExternal, "mcp-allow-external", false, "allow a non-loopback MCP bind with a required bearer token")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if fs.NArg() != 0 {
		return nil, errors.New("unexpected serve arguments (use --flag=false for booleans)")
	}
	cfg, sections, err := config.LoadServe(*file)
	if err != nil {
		return nil, err
	}
	if err = applySettings(fs, sections); err != nil {
		return nil, err
	}

	// Binding flags to the override struct keeps the shared Python YAML
	// defaults intact when a setting is absent.
	set := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { set[f.Name] = true })
	if set["memory-tools"] {
		cfg.Memory.Tools = o.cfg.Memory.Tools
	}
	if set["learning-model"] {
		cfg.Learning.Model = l.Model
	}
	if set["embeddings"] {
		cfg.Embeddings.Enabled = o.cfg.Embeddings.Enabled
	}
	if set["embeddings-model"] {
		cfg.Embeddings.Model = o.cfg.Embeddings.Model
	}
	if l.TopicSelection != "frequency" && l.TopicSelection != "relevance" {
		return nil, errors.New("--topic-selection must be frequency or relevance")
	}
	cfg.Learning.TopicSelection = l.TopicSelection
	cfg.Learning.Evolve = l.Evolve
	cfg.Learning.Summary.Run = l.Summary.Run
	cfg.Learning.Maintenance = l.Maintenance
	cfg.Learning.Consolidation.Run = l.Consolidation.Run
	o.cfg = cfg

	switch o.profile {
	case "manual":
	case "full":
		// The two learning flags form a group. Explicitly switching off
		// create-only learning must never turn on the more powerful mode.
		if !set["learn-evolve"] && !set["learn-new"] {
			l.Evolve = true
		}
		if !set["job-workers"] && o.learning() {
			o.workers = 1
		}
		if l.Evolve {
			if !set["topic-summaries"] {
				l.Summary.Run = l.Summary.Enabled
			}
			if !set["maintenance"] {
				l.Maintenance = true
			}
			if !set["consolidate"] {
				l.Consolidation.Run = l.Consolidation.Enabled
			}
		}
	default:
		return nil, errors.New("--profile must be manual or full")
	}
	if err = o.validate(*clock); err != nil {
		return nil, err
	}
	if o.mcp.Enabled {
		if !o.cfg.Memory.Enabled {
			return nil, errors.New("--mcp requires memory.enabled")
		}
		if set["mcp-token-file"] && o.mcp.TokenFile == "" {
			return nil, errors.New("empty --mcp-token-file")
		}
		if o.mcp.Listen == o.listen && !strings.HasSuffix(o.listen, ":0") {
			return nil, errors.New("MCP needs its own listener")
		}
	}
	if o.endpoint, err = o.mcp.Resolve(); err != nil {
		return nil, err
	}
	return o, nil
}

// Resolve an entire group at one level. An explicit --source must never
// inherit a lower priority record-db or become a writer if its path is empty.
func applySettings(fs *flag.FlagSet, sections config.ServeSections) error {
	cli := map[string]string{}
	fs.Visit(func(f *flag.Flag) { cli[f.Name] = f.Value.String() })
	env, yml := map[string]string{}, map[string]string{}
	allowed := map[string]bool{}
	fs.VisitAll(func(f *flag.Flag) {
		switch f.Name {
		case "check", "config", "now", "test-ids":
			return
		}
		allowed[f.Name] = true
		key := "INFINITUM_" + strings.ToUpper(strings.ReplaceAll(f.Name, "-", "_"))
		if f.Name == "mcp" {
			key = "INFINITUM_MCP_ENABLED"
		}
		if value, ok := os.LookupEnv(key); ok {
			env[f.Name] = value
		}
	})
	for key, value := range sections.Runtime {
		name := strings.ReplaceAll(key, "_", "-")
		if !allowed[name] || strings.Contains(key, "-") || strings.HasPrefix(name, "mcp") {
			return fmt.Errorf("unknown runtime setting %q", key)
		}
		yml[name] = value
	}
	for key, value := range sections.MCP {
		name := "mcp-" + strings.ReplaceAll(key, "_", "-")
		if key == "enabled" {
			name = "mcp"
		}
		if !allowed[name] || strings.Contains(key, "-") {
			return fmt.Errorf("unknown mcp setting %q", key)
		}
		yml[name] = value
	}
	layers := []map[string]string{cli, env, yml}
	for _, names := range [][]string{{"source", "snapshot", "record-db"}, {"learn-new", "learn-evolve"}} {
		for i, layer := range layers {
			found := false
			for _, name := range names {
				if _, ok := layer[name]; ok {
					found = true
				}
			}
			if found {
				for _, lower := range layers[i+1:] {
					for _, name := range names {
						delete(lower, name)
					}
				}
				break
			}
		}
	}
	for _, layer := range []map[string]string{env, yml} {
		for name, value := range layer {
			if _, ok := cli[name]; ok {
				continue
			}
			if err := fs.Set(name, value); err != nil {
				return fmt.Errorf("invalid setting for --%s", name)
			}
			cli[name] = value
		}
	}
	return nil
}

func validateAddress(addr string) error {
	_, p, err := net.SplitHostPort(addr)
	_, portErr := strconv.ParseUint(p, 10, 16)
	if err != nil || portErr != nil {
		return errors.New("expected host:port with a numeric TCP port")
	}
	return nil
}

func (o *serveOptions) validate(clock string) error {
	cfg := o.cfg
	l := cfg.Learning
	inputs := 0
	for _, p := range []string{o.snapshot, o.source, o.record} {
		if p != "" {
			inputs++
		}
	}
	if inputs != 1 {
		return errors.New("serve requires exactly one of --source FILE, --snapshot FILE or --record-db FILE")
	}
	if o.admin && o.record == "" {
		return errors.New("--admin-writes requires --record-db")
	}
	if o.workers != 0 && o.record == "" {
		return errors.New("--job-workers requires --record-db")
	}
	if o.testIDs && clock == "" {
		return errors.New("--test-ids requires --now so minted ids share one frozen instant")
	}
	var err error
	if clock != "" {
		parsed, err := time.Parse(time.RFC3339Nano, clock)
		if err != nil {
			return fmt.Errorf("--now: %w", err)
		}
		if parsed.IsZero() {
			return errors.New("--now cannot be the zero time")
		}
		o.now = parsed
	}
	if o.newOnly && l.Evolve {
		return errors.New("select either --learn-new or --learn-evolve")
	}
	if l.Consolidation.Run {
		if err := cfg.ValidateConsolidation(); err != nil {
			return err
		}
	}
	if l.Maintenance {
		if !l.Evolve {
			return errors.New("--maintenance requires --learn-evolve")
		}
		if days := cfg.Memory.EpisodicDays; !(days >= 0 && days <= 106751) {
			return errors.New("invalid memory.episodic_retention_days for maintenance")
		}
		if cfg.Embeddings.Enabled && strings.TrimSpace(cfg.Embeddings.Model) == "" {
			return errors.New("maintenance requires embeddings.model when embeddings are enabled")
		}
	}
	if l.Summary.Run {
		if !l.Evolve {
			return errors.New("--topic-summaries requires --learn-evolve")
		}
		if err := cfg.Learning.Summary.Validate(); err != nil {
			return err
		}
	}
	learning := o.newOnly || l.Evolve
	if learning {
		flagName := "--learn-new"
		if l.Evolve {
			flagName = "--learn-evolve"
			m := cfg.Memory
			for _, v := range []float64{m.Reinforce, m.ReinforceSemantic, m.HintMinScore, m.HintMinLexical, m.HintMinSemantic, m.SupersedeFloor, m.Dedup} {
				if !(v >= 0 && v <= 1) {
					return errors.New("invalid memory evolution similarity threshold")
				}
			}
		}
		// Rejected here, before any database is opened or mutated: learning
		// requires a dedicated copy, live workers and enabled YAML learning.
		// Read-only --snapshot and --source modes never learn. A request
		// header alone never enables extraction.
		if o.record == "" {
			return errors.New(flagName + " requires --record-db (never --snapshot or --source)")
		}
		if o.workers <= 0 {
			return errors.New(flagName + " requires a positive --job-workers count")
		}
		if !cfg.Learning.Enabled {
			return errors.New(flagName + " requires learning.enabled in the YAML config")
		}
	}

	if o.workers != 0 {
		if err = jobs.ValidateSettings(l, o.workers); err != nil {
			return err
		}
	}
	if learning && l.BaseURL != "" {
		if err = learn.ValidateBaseURL(l.BaseURL); err != nil {
			return err
		}
	}
	if o.tokenizer != "fallback" && o.tokenizer != "cl100k_base" {
		return errors.New("invalid --tokenizer")
	}
	if err = validateAddress(o.listen); err != nil {
		return fmt.Errorf("--listen: %w", err)
	}
	return proxy.ValidateSettings(cfg)
}

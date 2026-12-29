package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/proxy"
	"github.com/aspotton/infinitum/internal/store"
)

var version = "dev"

func serve(ctx context.Context, args []string, log io.Writer) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	path := fs.String("snapshot", "", "existing standalone backup from infinitum snapshot")
	record := fs.String("record-db", "", "append chat history to an existing dedicated trial database (learning off by default)")
	admin := fs.Bool("admin-writes", false, "enable manual memory creation and archival on a trusted --record-db listener")
	workers := fs.Int("job-workers", 0, "prepare learning jobs on --record-db (1-16 workers, default off, extraction requires a learning flag)")
	source := fs.String("source", "", "take a temporary online backup from this live SQLite file")
	settings := fs.String("config", os.Getenv("INFINITUM_CONFIG"), "Infinitum YAML settings")
	addr := fs.String("listen", "127.0.0.1:8789", "HTTP listen address (independent of Python server settings)")
	tokenizer := fs.String("tokenizer", "fallback", "fallback or cl100k_base")
	timings := fs.Bool("timings", false, "log per-request timing and retrieval diagnostics without payloads")
	clock := fs.String("now", "", "freeze retrieval and response timestamps at an RFC3339 instant")
	testIDs := fs.Bool("test-ids", false, "deterministic minted request ids; requires --now")
	consolidate := fs.Bool("consolidate", false, "periodically consolidate changed topics (requires --learn-evolve, learning.consolidation and learning.model)")
	maintenance := fs.Bool("maintenance", false, "track access, archive weak stale episodes and run startup maintenance (requires --learn-evolve on a dedicated copy)")
	summaries := fs.Bool("topic-summaries", false, "refresh summaries for newly changed topics (requires --learn-evolve and learning.topic_summaries)")
	evolve := fs.Bool("learn-evolve", false, "create, reinforce, refine and supersede memories from newly enrolled chats on a dedicated --record-db")
	learnNew := fs.Bool("learn-new", false, "extract and create new memories from chats enrolled while enabled (requires --record-db, positive --job-workers and YAML learning.enabled)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	inputs := 0
	for _, p := range []string{*path, *source, *record} {
		if p != "" {
			inputs++
		}
	}
	if fs.NArg() != 0 || inputs != 1 {
		return errors.New("serve requires exactly one of --source FILE, --snapshot FILE or --record-db FILE")
	}
	if *admin && *record == "" {
		return errors.New("--admin-writes requires --record-db")
	}
	if *workers != 0 && *record == "" {
		return errors.New("--job-workers requires --record-db")
	}
	if *testIDs && *clock == "" {
		return errors.New("--test-ids requires --now so minted ids share one frozen instant")
	}
	now := time.Time{}
	if *clock != "" {
		parsed, err := time.Parse(time.RFC3339Nano, *clock)
		if err != nil {
			return fmt.Errorf("--now: %w", err)
		}
		if parsed.IsZero() {
			return errors.New("--now cannot be the zero time")
		}
		now = parsed
	}
	cfg, err := config.Load(*settings)
	if err != nil {
		return err
	}
	if *learnNew && *evolve {
		return errors.New("select either --learn-new or --learn-evolve")
	}
	cfg.Learning.Evolve = *evolve
	cfg.Learning.Consolidation.Run = *consolidate
	if *consolidate {
		if err := cfg.ValidateConsolidation(); err != nil {
			return err
		}
	}
	cfg.Learning.Maintenance = *maintenance
	if *maintenance {
		if !*evolve {
			return errors.New("--maintenance requires --learn-evolve")
		}
		if days := cfg.Memory.EpisodicDays; !(days >= 0 && days <= 106751) {
			return errors.New("invalid memory.episodic_retention_days for maintenance")
		}
		if cfg.Embeddings.Enabled && strings.TrimSpace(cfg.Embeddings.Model) == "" {
			return errors.New("maintenance requires embeddings.model when embeddings are enabled")
		}
	}
	cfg.Learning.Summary.Run = *summaries
	if *summaries {
		if !*evolve {
			return errors.New("--topic-summaries requires --learn-evolve")
		}
		if err := cfg.Learning.Summary.Validate(); err != nil {
			return err
		}
	}
	learning := *learnNew || *evolve
	if learning {
		flagName := "--learn-new"
		if *evolve {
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
		// Read-only --snapshot and --source modes never learn, and YAML or a
		// header alone never enables extraction.
		if *record == "" {
			return errors.New(flagName + " requires --record-db (never --snapshot or --source)")
		}
		if *workers <= 0 {
			return errors.New(flagName + " requires a positive --job-workers count")
		}
		if !cfg.Learning.Enabled {
			return errors.New(flagName + " requires learning.enabled in the YAML config")
		}
	}
	if *source != "" {
		dir, err := os.MkdirTemp("", "infinitum-serve-")
		if err != nil {
			return err
		}
		defer func() {
			if err := os.RemoveAll(dir); err != nil {
				fmt.Fprintf(log, "temporary backup cleanup failed: %v\n", err)
			}
		}()
		*path = filepath.Join(dir, "snapshot.db")
		start := time.Now()
		fmt.Fprintln(log, "Copying a private snapshot. Python can keep running.")
		finished, done := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(done)
			ticker := time.NewTicker(10 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					fmt.Fprintf(log, "Copying snapshot (%s elapsed)\n", time.Since(start).Round(time.Second))
				case <-finished:
					return
				}
			}
		}()
		err = store.Backup(ctx, *source, *path)
		close(finished)
		<-done
		if err != nil {
			return err
		}
		fmt.Fprintf(log, "Snapshot ready in %s\n", time.Since(start).Round(time.Millisecond))
	}
	var db *store.Snapshot
	mode := "read-only snapshot"
	if *record != "" {
		mode = "recording chat history"
		db, err = store.OpenRecorder(*record)
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w. Check --record-db or use snapshot --source FILE --out NEW_FILE for a copy or init --out NEW_FILE for an empty trial", err)
		}
	} else {
		db, err = store.Open(*path)
	}
	if err != nil {
		return err
	}
	defer db.Close()
	proxyServer, err := proxy.New(db, cfg, *tokenizer, version, *timings, now, *testIDs)
	if err != nil {
		return err
	}
	defer proxyServer.Close()
	if *admin {
		if err := proxyServer.EnableAdminWrites(); err != nil {
			return err
		}
		mode += ", admin writes enabled"
	}
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	if *workers != 0 {
		if err := proxyServer.StartJobs(ctx, *workers, learning); err != nil {
			_ = ln.Close()
			return err
		}
		mode += fmt.Sprintf(", preparing jobs with %d worker(s)", *workers)
		// The learning state is stated once, in the suffix below: appending
		// "learning new memories" here too printed it twice per startup.
	}
	srv := &http.Server{Handler: proxyServer, ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 2 * time.Minute, IdleTimeout: 90 * time.Second,
		BaseContext: func(net.Listener) context.Context { return ctx }}
	done := make(chan error, 1)
	state := "learning disabled"
	if *evolve {
		state = "memory evolution enabled"
		if *summaries {
			state += " with topic summaries"
		}
		if *maintenance {
			state += ", maintenance enabled"
		}
		if *consolidate {
			state += ", topic consolidation enabled"
		}
	} else if *learnNew {
		state = "learning new memories"
	}
	fmt.Fprintf(log, "Infinitum Go listening on %s (%s, %s)\n", ln.Addr(), mode, state)
	go func() { done <- srv.Serve(ln) }()
	select {
	case <-ctx.Done():
		proxyServer.StopClaiming()
		grace, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(grace); err != nil {
			_ = srv.Close()
			return err
		}
		return nil
	case err := <-done:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

// Command infinitum runs offline comparisons or the Go chat proxy.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/aspotton/infinitum/internal/chat"
	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/recall"
	"github.com/aspotton/infinitum/internal/store"
)

const usage = `Infinitum • Go memory runtime
  infinitum version
  infinitum healthcheck [--port 8789]
  infinitum serve (--source FILE | --snapshot FILE | --record-db FILE [--admin-writes] [--job-workers N [--learn-new | --learn-evolve [--topic-summaries] [--maintenance] [--consolidate]]]) [--config YAML] [--listen 127.0.0.1:8789] [--timings] [--now RFC3339] [--test-ids]
  infinitum init     --out NEW_FILE
  infinitum migrate  --source FILE (--check | --out NEW_FILE)
  infinitum handoff  --source FILE (--check | --out NEW_FILE --confirm PLAN_ID)
                     [--adopt-summaries] [--adopt-consolidation] [--model NAME]
  infinitum snapshot --source FILE --out NEW_FILE
  infinitum inspect  --snapshot FILE
  infinitum replay   --snapshot FILE [--config YAML] [--now RFC3339] [--tokenizer fallback|cl100k_base]
Replay reads JSON Lines on stdin (op = search, compile, prepare, memory or event).
Use init for a fresh database, snapshot for a backup or migrate for an upgraded copy.
Use handoff --check to review the queue. Only confirmed topic work on a new copy
can change ownership. See docs/GO_HANDOFF.md. No offline command starts workers.
These commands never overwrite an existing file.
Only --record-db writes chat history. Use a dedicated trial file.
Optional workers prepare pending jobs. Use --learn-new for creation only or
--learn-evolve to also reinforce, refine and supersede existing memories.
Each mode learns only from its own enrolled chats and requires --record-db,
positive --job-workers and YAML learning.enabled. Add --topic-summaries to
--learn-evolve for incremental topic refresh. Add --maintenance to track
access, archive episodes and maintain the trial copy. Add --consolidate
to process changed topics with learning.consolidation and an explicit
learning.model. See docs/GO_HTTP.md.`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], os.Stdin, os.Stdout)
	stop()
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "infinitum:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	switch args[0] {
	case "--help", "-h", "help":
		_, err := fmt.Fprintln(out, usage)
		return err
	case "version", "--version":
		if len(args) != 1 {
			return errors.New(usage)
		}
		_, err := fmt.Fprintln(out, version)
		return err
	case "healthcheck":
		port := fs.Int("port", 8789, "local Go HTTP port")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if fs.NArg() != 0 || *port < 1 || *port > 65535 {
			return errors.New("expected a port between 1 and 65535")
		}
		return healthcheck(ctx, *port)
	case "serve":
		return serve(ctx, args[1:], os.Stderr)
	case "init":
		dst := fs.String("out", "", "new empty SQLite trial database")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if fs.NArg() != 0 {
			return errors.New(usage)
		}
		return store.Initialize(ctx, *dst)
	case "handoff":
		src := fs.String("source", "", "stopped current-schema SQLite store")
		dst := fs.String("out", "", "new private backup to receive approved jobs")
		check := fs.Bool("check", false, "inventory jobs and preview a transfer")
		confirm := fs.String("confirm", "", "reviewed plan ID from --check with the same options")
		var p store.HandoffPolicy
		fs.BoolVar(&p.Summaries, "adopt-summaries", false, "select eligible pending topic summaries")
		fs.BoolVar(&p.Consolidation, "adopt-consolidation", false, "select eligible pending initial consolidations")
		fs.StringVar(&p.Model, "model", "", "exact expected model, required for adoption")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if fs.NArg() != 0 || *src == "" || *check == (*dst != "") || *check == (*confirm != "") {
			return errors.New("handoff requires --source FILE and either --check or --out NEW_FILE --confirm PLAN_ID")
		}
		var report any
		var err error
		if *check {
			report, err = store.CheckHandoff(ctx, *src, p)
		} else {
			report, err = store.Handoff(ctx, *src, *dst, p, *confirm)
		}
		if err != nil {
			return sourceError(err)
		}
		return json.NewEncoder(out).Encode(report)
	case "migrate":
		src := fs.String("source", "", "Infinitum SQLite database to read")
		dst := fs.String("out", "", "new upgraded database (never overwrites)")
		check := fs.Bool("check", false, "report schema compatibility and backlog without creating a file")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if fs.NArg() != 0 || *src == "" || *check == (*dst != "") {
			return errors.New("migrate requires --source FILE and exactly one of --check or --out NEW_FILE")
		}
		var report any
		var err error
		if *check {
			report, err = store.CheckMigration(ctx, *src)
		} else {
			report, err = store.Migrate(ctx, *src, *dst)
		}
		if err != nil {
			return sourceError(err)
		}
		return json.NewEncoder(out).Encode(report)
	case "snapshot":
		src := fs.String("source", "", "source SQLite database")
		dst := fs.String("out", "", "new standalone snapshot")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if fs.NArg() != 0 {
			return errors.New(usage)
		}
		return store.Backup(ctx, *src, *dst)
	case "inspect", "replay":
	default:
		return errors.New(usage)
	}
	path := fs.String("snapshot", "", "standalone SQLite backup")
	var file, clock, tokenizer string
	if args[0] == "replay" {
		fs.StringVar(&file, "config", os.Getenv("INFINITUM_CONFIG"), "existing YAML config")
		fs.StringVar(&clock, "now", "", "fixed RFC3339 clock")
		fs.StringVar(&tokenizer, "tokenizer", "fallback", "fallback or cl100k_base")
	}
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New(usage)
	}
	db, err := store.Open(*path)
	if err != nil {
		return err
	}
	defer db.Close()
	enc := json.NewEncoder(out)
	enc.SetEscapeHTML(false)
	if args[0] == "inspect" {
		r, err := db.Inspect()
		if err != nil {
			return err
		}
		return enc.Encode(r)
	}
	cfg, err := config.Load(file)
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	if clock != "" {
		now, err = time.Parse(time.RFC3339Nano, clock)
		if err != nil {
			return err
		}
	}
	engine, err := recall.New(db, cfg, now, tokenizer)
	if err != nil {
		return err
	}
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 65536), 16<<20)
	n := 0
	for scanner.Scan() {
		if err = ctx.Err(); err != nil {
			return err
		}
		n++
		reply, err := dispatch(scanner.Bytes(), db, engine)
		if err != nil {
			return fmt.Errorf("request %d: %w", n, err)
		}
		if err = enc.Encode(reply); err != nil {
			return err
		}
	}
	if err = scanner.Err(); err != nil {
		return err
	}
	if n == 0 {
		return errors.New("no replay requests")
	}
	return nil
}

func dispatch(line []byte, db *store.Snapshot, engine *recall.Engine) (any, error) {
	var head struct {
		Op string `json:"op"`
	}
	if err := json.Unmarshal(line, &head); err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(line))
	dec.DisallowUnknownFields()
	switch head.Op {
	case "event", "memory":
		var req struct {
			Op string `json:"op"`
			ID string `json:"id"`
		}
		if err := dec.Decode(&req); err != nil {
			return nil, err
		}
		if req.ID == "" {
			return nil, errors.New("missing id")
		}
		if head.Op == "memory" {
			return db.Detail(req.ID)
		}
		return db.Event(req.ID)
	case "search":
		var req struct {
			Op string `json:"op"`
			recall.Query
		}
		req.View = "current"
		req.Limit = 20
		if err := dec.Decode(&req); err != nil {
			return nil, err
		}
		if req.Limit > 200 {
			return nil, errors.New("limit exceeds 200")
		}
		return engine.Search(req.Query)
	case "prepare":
		var req struct {
			Op string `json:"op"`
			chat.Request
		}
		if err := dec.Decode(&req); err != nil {
			return nil, err
		}
		return chat.Prepare(engine, req.Request)
	case "compile":
		var req struct {
			Op string `json:"op"`
			recall.CompileRequest
		}
		if err := dec.Decode(&req); err != nil {
			return nil, err
		}
		if req.Messages == nil {
			return nil, errors.New("missing messages")
		}
		return engine.Compile(req.CompileRequest)
	default:
		return nil, errors.New("unknown replay operation")
	}
}

func sourceError(err error) error {
	var sqliteErr interface{ Code() int }
	if errors.As(err, &sqliteErr) {
		switch sqliteErr.Code() & 0xff {
		case 5, 6: // SQLITE_BUSY, SQLITE_LOCKED
			return fmt.Errorf("database locked, stop the recording server cleanly before migration or handoff: %w", err)
		}
	}
	return err
}

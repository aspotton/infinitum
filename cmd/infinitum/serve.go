package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/aspotton/infinitum/internal/proxy"
	"github.com/aspotton/infinitum/internal/store"
)

var version = "dev"

func serve(ctx context.Context, args []string, log io.Writer) error {
	return serveCommand(ctx, args, log, os.Stdout)
}

func serveCommand(ctx context.Context, args []string, log, out io.Writer) error {
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	o, err := parseServe(args, log)
	if err != nil {
		return err
	}
	if o.check {
		return o.report(out)
	}
	cfg, now, learning := o.cfg, o.now, o.learning()
	l := cfg.Learning
	if o.source != "" {
		dir, err := os.MkdirTemp("", "infinitum-serve-")
		if err != nil {
			return err
		}
		defer func() {
			if err := os.RemoveAll(dir); err != nil {
				fmt.Fprintf(log, "temporary backup cleanup failed: %v\n", err)
			}
		}()
		o.snapshot = filepath.Join(dir, "snapshot.db")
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
		err = store.Backup(ctx, o.source, o.snapshot)
		close(finished)
		<-done
		if err != nil {
			return err
		}
		fmt.Fprintf(log, "Snapshot ready in %s\n", time.Since(start).Round(time.Millisecond))
	}
	var db *store.Snapshot
	mode := "read-only snapshot"
	if o.record != "" {
		mode = "recording chat history"
		db, err = store.OpenRecorder(o.record)
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w. Check --record-db or use snapshot --source FILE --out NEW_FILE for a copy or init --out NEW_FILE for an empty trial", err)
		}
	} else {
		db, err = store.Open(o.snapshot)
	}
	if err != nil {
		return err
	}
	defer db.Close()
	proxyServer, err := proxy.New(db, cfg, o.tokenizer, version, o.timings, now, o.testIDs)
	if err != nil {
		return err
	}
	defer proxyServer.Close()
	if o.admin {
		if err := proxyServer.EnableAdminWrites(); err != nil {
			return err
		}
		mode += ", admin writes enabled"
	}
	ln, err := net.Listen("tcp", o.listen)
	if err != nil {
		return err
	}
	defer ln.Close()
	// Bind both ports before recovery or the first job claim. A collision
	// must never leave a partially started deployment modifying the store.
	var mcpListener net.Listener
	if o.endpoint != nil {
		addr := o.mcp.Listen
		if host, port, _ := net.SplitHostPort(addr); host == "localhost" {
			addr = net.JoinHostPort("127.0.0.1", port)
		}
		mcpListener, err = net.Listen("tcp", addr)
		if err != nil {
			return fmt.Errorf("MCP listener: %w", err)
		}
		defer mcpListener.Close()
	}
	if o.workers != 0 {
		if err := proxyServer.StartJobs(ctx, o.workers, learning); err != nil {
			return err
		}
		mode += fmt.Sprintf(", preparing jobs with %d worker(s)", o.workers)
		// The learning state is stated once, in the suffix below: appending
		// "learning new memories" here too printed it twice per startup.
	}
	state := "learning disabled"
	if l.Evolve {
		state = "memory evolution enabled"
		if l.Summary.Run {
			state += " with topic summaries"
		}
		if l.Maintenance {
			state += ", maintenance enabled"
		}
		if l.Consolidation.Run {
			state += ", topic consolidation enabled"
		}
	} else if o.newOnly {
		state = "learning new memories"
	}
	fmt.Fprintf(log, "Infinitum Go listening on %s (%s, %s)\n", ln.Addr(), mode, state)
	type service struct {
		server   *http.Server
		listener net.Listener
	}
	services := []service{}
	add := func(listener net.Listener, handler http.Handler) {
		srv := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 2 * time.Minute, IdleTimeout: 90 * time.Second,
			BaseContext: func(net.Listener) context.Context { return ctx }}
		services = append(services, service{srv, listener})
	}
	add(ln, proxyServer)
	if mcpListener != nil {
		add(mcpListener, proxyServer.MCPHandler(o.endpoint))
		fmt.Fprintf(log, "Infinitum MCP listening on %s%s (read-only, tools=%s)\n", mcpListener.Addr(), o.mcp.Path, o.mcp.Tools)
		if o.endpoint.Status()["external"] == true {
			fmt.Fprintln(log, "Warning: external MCP uses plain HTTP. Restrict access and terminate TLS at a trusted proxy.")
		}
	}
	done := make(chan error, len(services))
	for _, svc := range services {
		go func() { done <- svc.server.Serve(svc.listener) }()
	}
	select {
	case <-ctx.Done():
	case err = <-done:
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
	}
	stop()
	proxyServer.StopClaiming()
	grace, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, svc := range services {
		if shutdownErr := svc.server.Shutdown(grace); shutdownErr != nil {
			_ = svc.server.Close()
			err = errors.Join(err, shutdownErr)
		}
	}
	return err
}

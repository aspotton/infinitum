package store

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestHandoffStandaloneAndOwnership(t *testing.T) {
	ctx := t.Context()
	path, src := migrationSource(t, "PRAGMA journal_mode=WAL;PRAGMA wal_autocheckpoint=0;"+initialSchema+mixedHandoff)
	plan, err := CheckHandoff(ctx, path, bothTopics)
	if err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(t.TempDir(), "handoff.db")
	r, err := Handoff(ctx, path, dst, bothTopics, plan.PlanID)
	if err != nil || r.Adopted != 2 || r.Updates != 2 || r.Plan.Unresolved != 4 {
		t.Fatalf("%+v %v", r, err)
	}
	if info, err := os.Stat(dst); err != nil || info.Mode().Perm() != 0600 {
		t.Fatal(info, err)
	}
	var count int
	if err := src.QueryRow("SELECT count(*) FROM meta").Scan(&count); err != nil || count != 1 {
		t.Fatal("source changed", count, err)
	}
	s, err := Open(dst)
	if err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		`SELECT count(*) FROM meta WHERE key GLOB 'go_handoff_job|*' AND json_extract(value,'$.plan_id')=?`,
		`SELECT count(*) FROM jobs WHERE id IN ('s','c') AND attempts=0 AND locked_at IS NULL AND status='pending' AND run_after='2025-01-02T00:00:00+00:00'`,
		`SELECT count(*) FROM meta WHERE key GLOB 'go_summary_dirty|*'`,
		`SELECT count(*) FROM jobs WHERE last_error='sensitive' AND status='running'`,
	} {
		var args []any
		if strings.Contains(sql, "?") {
			args = []any{plan.PlanID}
		}
		if err := s.db.QueryRow(sql, args...).Scan(&count); err != nil || count != 2 {
			t.Fatal(sql, count, err)
		}
	}
	s.Close()
	if _, err := Handoff(ctx, path, dst, bothTopics, plan.PlanID); !os.IsExist(err) {
		t.Fatal(err)
	}
	if next, err := CheckHandoff(ctx, dst, bothTopics); err != nil || next.Selected != 0 || next.Unassigned != 0 || next.Unresolved != 4 ||
		next.ByType[summaryType].Go != 1 || next.ByType[consolidationType].Go != 1 {
		t.Fatal(next, err)
	}
	if _, err := Handoff(ctx, dst, dst+".again", bothTopics, plan.PlanID); !errors.Is(err, errChangedPlan) {
		t.Fatal(err)
	}
	// No implicit enrollment through ordinary migration on the same source.
	migrated := dst + ".migrated"
	if _, err := Migrate(ctx, path, migrated); err != nil {
		t.Fatal(err)
	}
	if next, err := CheckHandoff(ctx, migrated, bothTopics); err != nil || next.Selected != 2 {
		t.Fatal(next, err)
	}
}

func TestHandoffStalePlan(t *testing.T) {
	for _, change := range []string{
		"UPDATE jobs SET status='done' WHERE id='c'",
		"UPDATE jobs SET run_after='2040-01-01T00:00:00+00:00' WHERE id='s'",
		"UPDATE jobs SET attempts=1 WHERE id='c'",
		"UPDATE topic_updates SET created_at='2026-01-01T00:00:00+00:00'",
		"UPDATE meta SET value='other' WHERE key='go_learn_eligible|ours'",
		"UPDATE jobs SET payload_json='{}' WHERE id='s'",
		"UPDATE jobs SET status='pending' WHERE id='running'",
	} {
		path, db := migrationSource(t, initialSchema+mixedHandoff)
		p, err := CheckHandoff(t.Context(), path, bothTopics)
		if err != nil {
			t.Fatal(err)
		}
		handoffSQL(t, db, change)
		dir := t.TempDir()
		if _, err := Handoff(t.Context(), path, filepath.Join(dir, "new.db"), bothTopics, p.PlanID); !errors.Is(err, errChangedPlan) {
			t.Fatal(change, err)
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
			t.Fatal(entries, err)
		}
	}
}

func TestHandoffConcurrentCompletionAndRollback(t *testing.T) {
	ctx := t.Context()
	path, db := migrationSource(t, "PRAGMA journal_mode=WAL;"+initialSchema+handoffFixture)
	err := withStoppedSource(ctx, path, func() error {
		_, err := db.Exec("UPDATE jobs SET status='done' WHERE id='c'")
		return err
	})
	if !errors.Is(err, errChangedPlan) {
		t.Fatal("concurrent commit missed", err)
	}
	handoffSQL(t, db, "UPDATE jobs SET status='pending' WHERE id='c'")
	db.Close()
	h, err := readHandoff(ctx, path, bothTopics)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate a collision after the first enrollment and dirty stamps.
	h.selected = append(h.selected, h.selected[1])
	if err = h.apply(ctx, path); err == nil {
		t.Fatal("duplicate enrollment accepted")
	}
	after, err := CheckHandoff(ctx, path, bothTopics)
	if err != nil || after.PlanID != h.PlanID {
		t.Fatal("failed transaction changed store", err)
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err = Handoff(cancelCtx, path, path+".new", bothTopics, h.PlanID); err == nil {
		t.Fatal("ignored cancellation")
	}
	if _, err = os.Stat(path + ".new"); !os.IsNotExist(err) {
		t.Fatal(err)
	}
}

func TestHandoffClaimFences(t *testing.T) {
	ctx := t.Context()
	src, _ := migrationSource(t, initialSchema+handoffFixture)
	plan, err := CheckHandoff(ctx, src, bothTopics)
	if err != nil {
		t.Fatal(err)
	}
	dst := src + ".out"
	if _, err = Handoff(ctx, src, dst, bothTopics, plan.PlanID); err != nil {
		t.Fatal(err)
	}
	s, err := OpenRecorder(dst)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	cfg := consolidationConfig()
	cfg.Learning.Summary.Run = true
	q, _, _, err := s.OpenEvolution(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	ready := func() bool { return true }
	claim := func(at time.Time) *SummaryBatch {
		b, err := q.ClaimSummary(ctx, at, time.Minute, ready)
		if err != nil || b == nil || !b.Valid() || len(b.Changed) != 2 {
			t.Fatal(b, err)
		}
		return b
	}
	old := claim(now)
	current := claim(now.Add(2 * time.Minute))
	finish := func(b *SummaryBatch, text string) error {
		_, err := q.FinishSummary(ctx, b, SummaryResult{Write: true, Text: text}, "", time.Time{}, now, now)
		return err
	}
	if err = finish(old, "obsolete"); !errors.Is(err, ErrLostClaim) {
		t.Fatal("late owner committed", err)
	}
	if err = finish(current, "correct"); err != nil {
		t.Fatal(err)
	}
	if err = finish(current, "repeated"); !errors.Is(err, ErrLostClaim) {
		t.Fatal(err)
	}
	var summary string
	if err = s.db.QueryRow("SELECT summary FROM topics").Scan(&summary); err != nil || summary != "correct" {
		t.Fatal(summary, err)
	}
	var n int
	if err = s.db.QueryRow("SELECT count(*) FROM topic_updates").Scan(&n); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	b, err := q.ClaimConsolidation(ctx, now, time.Minute, ready)
	if err != nil || b == nil || !b.Valid() {
		t.Fatal(b, err)
	}
}

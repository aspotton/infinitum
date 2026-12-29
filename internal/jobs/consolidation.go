package jobs

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/aspotton/infinitum/internal/learn"
	"github.com/aspotton/infinitum/internal/store"
)

// Only the first worker schedules and claims consolidation. Give the usual
// interaction and summary queues a turn ahead of every continuation.
type consolidationWorker struct {
	q                                                              *store.Queue
	next                                                           time.Time
	lastSweep                                                      atomic.Pointer[sweepStatus]
	passes, noops, clusters, merged, conflicts, skipped, continued atomic.Uint64
	retries, failures, stale, lost                                 atomic.Uint64
}

// Only the primary worker publishes. Keep these counters and their last
// committed selection together so status never pairs a new count with stale data.
type sweepStatus struct {
	sweeps, enqueued uint64
	eligibility      *store.ConsolidationEligibility
}

func (c *consolidationWorker) sweep() sweepStatus {
	if last := c.lastSweep.Load(); last != nil {
		return *last
	}
	return sweepStatus{}
}

func (c *consolidationWorker) status(ctx context.Context) (map[string]any, error) {
	queue, err := c.q.ConsolidationCounts(ctx)
	if err != nil {
		return nil, err
	}
	last := c.sweep()
	return map[string]any{
		"queue": queue, "sweeps": last.sweeps, "enqueued": last.enqueued,
		"eligibility": last.eligibility, "passes": c.passes.Load(),
		"no_ops": c.noops.Load(), "clusters": c.clusters.Load(), "merged": c.merged.Load(), "conflicts": c.conflicts.Load(),
		"skipped": c.skipped.Load(), "continuations": c.continued.Load(), "stale": c.stale.Load(),
		"retries": c.retries.Load(), "failures": c.failures.Load(), "lost_claims": c.lost.Load(),
	}, nil
}

func (p *Pool) pollConsolidation(polls, work context.Context, lease time.Duration) bool {
	c := p.consolidation
	if c == nil || polls.Err() != nil || !p.ready() {
		return false
	}
	now := p.now()
	if !now.Before(c.next) {
		c.next = now.Add(time.Minute)
		report, err := c.q.ScheduleConsolidation(polls, now)
		if err != nil {
			if polls.Err() == nil {
				p.storeErrors.Add(1)
			}
			return false
		}
		next := c.sweep()
		next.sweeps++
		if report.Eligible > 0 {
			next.enqueued++
		}
		next.eligibility = &report
		c.lastSweep.Store(&next)
	}
	b, err := c.q.ClaimConsolidation(polls, p.now(), lease, p.ready)
	if err != nil {
		if polls.Err() == nil {
			p.storeErrors.Add(1)
		}
		return false
	}
	if b == nil {
		return false
	}
	p.processConsolidation(work, b)
	return true
}

func (c *consolidationWorker) record(stats store.ConsolidationStats) {
	if stats.NoOp {
		c.noops.Add(1)
	}
	if stats.Continued {
		c.continued.Add(1)
	}
	c.clusters.Add(uint64(stats.Clusters))
	c.merged.Add(uint64(stats.Merged))
	c.conflicts.Add(uint64(stats.Conflicts))
	c.skipped.Add(uint64(stats.Skipped))
	c.passes.Add(1)
}

func (p *Pool) processConsolidation(work context.Context, b *store.ConsolidationBatch) {
	c := p.consolidation
	var retry time.Time
	var reason string
	switch {
	case !b.Valid():
		reason = "invalid consolidation enrollment or model"
	case b.Attempts() < 1 || b.Attempts() > p.cfg.Attempts:
		reason = "consolidation attempts exceeded"
	default:
		ctx, cancel := context.WithTimeout(work, seconds(p.cfg.Timeout))
		var plan store.ConsolidationPlan
		var stats store.ConsolidationStats
		err := c.q.LoadConsolidation(ctx, b)
		storeFailure := err != nil
		if err == nil {
			plan, err = p.learner.Consolidate(ctx, b)
			if err == nil {
				stats, err = c.q.CommitConsolidation(ctx, b, plan, p.now(), p.stamp())
				storeFailure = err != nil
			}
		}
		timedOut := ctx.Err() != nil
		cancel()
		if err == nil {
			// Maintenance and consolidation share this single worker. A
			// completed sweep may have passed the survivor's random ID.
			// Re-probe after a merge, preserving a failed provider's pause.
			if m := p.maintenance; stats.Merged > 0 && m != nil && (m.stats.Backfill == "done" || m.stats.Backfill == "running") {
				m.pass = nil
				m.stats.Backfill = "pending"
				m.view.Store(m.stats)
			}
			c.record(stats)
			return
		}
		if work.Err() != nil {
			return
		}
		switch {
		case errors.Is(err, store.ErrLostClaim):
			c.lost.Add(1)
			return
		case errors.Is(err, store.ErrCorpusChanged):
			reason = "consolidation snapshot changed"
			c.stale.Add(1)
		case errors.Is(err, learn.ErrConfig):
			reason = "consolidation model rejected request configuration"
		case timedOut:
			reason = "consolidation timed out"
		case storeFailure:
			reason = "consolidation storage failed"
			p.storeErrors.Add(1)
		default:
			reason = "consolidation proposal failed"
		}
		if !errors.Is(err, learn.ErrConfig) {
			retry = retryTime(p.now(), b.Attempts(), p.cfg.Attempts)
		}
	}
	if work.Err() != nil {
		return
	}
	err := c.q.FailConsolidation(work, b, reason, retry)
	switch {
	case errors.Is(err, store.ErrLostClaim):
		c.lost.Add(1)
	case err != nil:
		if work.Err() == nil {
			p.storeErrors.Add(1)
		}
	case retry.IsZero():
		c.failures.Add(1)
	default:
		c.retries.Add(1)
	}
}

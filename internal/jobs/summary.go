package jobs

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/aspotton/infinitum/internal/learn"
	"github.com/aspotton/infinitum/internal/store"
)

type summaryWorker struct {
	q                                                        *store.Queue
	done, written, fallbacks, stale, lost, retries, failures atomic.Uint64
}

func (s *summaryWorker) status(ctx context.Context) (map[string]any, error) {
	c, err := s.q.SummaryCounts(ctx)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"queue": c, "done": s.done.Load(), "written": s.written.Load(), "fallbacks": s.fallbacks.Load(),
		"stale": s.stale.Load(), "lost_claims": s.lost.Load(), "retries": s.retries.Load(), "failures": s.failures.Load(),
	}, nil
}

func (p *Pool) pollSummary(polls, work context.Context, lease time.Duration) bool {
	if p.summary == nil || polls.Err() != nil || !p.ready() {
		return false
	}
	b, err := p.summary.q.ClaimSummary(polls, p.now(), lease, p.ready)
	if err != nil {
		if polls.Err() == nil {
			p.storeErrors.Add(1)
		}
		return false
	}
	if b == nil {
		return false
	}
	p.processSummary(work, b)
	return true
}

// Keep failure reasons content-free. An interrupted shutdown leaves its
// claim running for exclusive startup recovery, like interaction learning.
func (p *Pool) processSummary(work context.Context, b *store.SummaryBatch) {
	s := p.summary
	var result store.SummaryResult
	var retry time.Time
	var reason string
	switch {
	case !b.Valid():
		reason = "invalid topic summary enrollment"
	case b.Attempts() < 1 || b.Attempts() > p.cfg.Attempts:
		reason = "summary attempts exceeded"
	default:
		ctx, cancel := context.WithTimeout(work, seconds(p.cfg.Timeout))
		var err error
		result, err = p.learner.Summarize(ctx, b)
		if err == nil {
			err = ctx.Err()
		}
		cancel()
		if errors.Is(err, learn.ErrConfig) {
			reason = "summary model rejected request configuration"
		} else if err != nil {
			reason = "summary request failed"
			retry = retryTime(p.now(), b.Attempts(), p.cfg.Attempts)
		}
	}
	if work.Err() != nil {
		return
	}
	stale, err := s.q.FinishSummary(work, b, result, reason, retry, p.now(), p.stamp())
	switch {
	case errors.Is(err, store.ErrLostClaim):
		s.lost.Add(1)
	case err != nil:
		if work.Err() == nil {
			p.storeErrors.Add(1)
		}
	case stale:
		s.stale.Add(1)
	case !retry.IsZero():
		s.retries.Add(1)
	case reason != "":
		s.failures.Add(1)
	default:
		if result.Write {
			s.written.Add(1)
		}
		if result.Fallback {
			s.fallbacks.Add(1)
		}
		s.done.Add(1)
	}
}

package jobs

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/store"
)

// The store tests exercise actual SQLite concurrency. This queue lets the
// scheduler run on a virtual clock, including cancellation at the grace limit.
type fakeQueue struct {
	backend
	remaining, claimed, published, failed atomic.Int64
	reason                                string
	retry                                 time.Time
}

func (q *fakeQueue) Claim(ctx context.Context, now time.Time, lease time.Duration, ready func() bool) (*store.Claim, error) {
	if !ready() || q.remaining.Add(-1) < 0 {
		return nil, nil
	}
	q.claimed.Add(1)
	return &store.Claim{Attempts: 1}, nil
}
func (q *fakeQueue) Publish(ctx context.Context, c *store.Claim, p []byte) error {
	q.published.Add(1)
	return nil
}
func (q *fakeQueue) Fail(ctx context.Context, c *store.Claim, reason string, retry time.Time) error {
	q.failed.Add(1)
	q.reason, q.retry = reason, retry
	return nil
}

func TestIdleGraceAndConcurrency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := &fakeQueue{}
		q.remaining.Store(5)
		var active atomic.Bool
		finish := make(chan struct{})
		p := Pool{queue: q, cfg: config.Defaults().Learning, workers: 2, now: time.Now, start: time.Now(), busy: active.Load,
			handle: func(ctx context.Context, c *store.Claim) ([]byte, error) {
				select {
				case <-finish:
					return []byte("{}"), nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}}
		p.run(shutdownGrace)
		defer p.Close()
		time.Sleep(4 * time.Second)
		active.Store(true)
		time.Sleep(10 * time.Second)
		p.ForegroundFinished()
		active.Store(false)
		time.Sleep(4500 * time.Millisecond)
		if q.claimed.Load() != 0 {
			t.Fatal("claimed during activity or idle grace")
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if q.claimed.Load() != 2 {
			t.Fatal("expected 2 active workers", q.claimed.Load())
		}
		p.StopClaiming()
		close(finish)
		p.Close()
		if q.claimed.Load() != 2 || q.published.Load() != 2 {
			t.Fatal("shutdown did not drain only in-progress work")
		}
	})
}

func TestCancellationLeavesClaimForRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := &fakeQueue{}
		q.remaining.Store(1)
		cfg := config.Defaults().Learning
		cfg.SkipBusy = false
		p := Pool{queue: q, cfg: cfg, workers: 1, now: time.Now, start: time.Now(), busy: func() bool { return true },
			handle: func(ctx context.Context, c *store.Claim) ([]byte, error) { <-ctx.Done(); return nil, ctx.Err() }}
		p.run(shutdownGrace)
		synctest.Wait()
		before := time.Now()
		p.Close()
		if time.Since(before) != shutdownGrace || q.claimed.Load() != 1 || q.failed.Load() != 0 || q.published.Load() != 0 {
			t.Fatal("shutdown cancellation consumed or failed the job")
		}
	})
}

func TestRetriesAndCeiling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := &fakeQueue{}
		cfg := config.Defaults().Learning
		cfg.Attempts = 8
		calls := 0
		p := Pool{queue: q, cfg: cfg, now: time.Now, handle: func(ctx context.Context, c *store.Claim) ([]byte, error) {
			calls++
			return nil, errors.New("private request data")
		}}
		for i, delay := range []int{2, 4, 8, 16, 32, 60, 60, 0, 0} {
			p.process(t.Context(), &store.Claim{Attempts: i + 1})
			if (delay == 0 && !q.retry.IsZero()) || (delay != 0 && q.retry != time.Now().Add(time.Duration(delay)*time.Second)) {
				t.Fatal("retry", i+1, q.retry)
			}
			if strings.Contains(q.reason, "private") {
				t.Fatal("leaked error")
			}
		}
		if calls != 8 || q.reason != "max attempts exceeded" || p.failures.Load() != 2 || p.retries.Load() != 7 {
			t.Fatal(calls, q.reason)
		}
		p.handle = func(ctx context.Context, c *store.Claim) ([]byte, error) { <-ctx.Done(); return []byte("{}"), nil }
		p.process(t.Context(), &store.Claim{Attempts: 1})
		if q.published.Load() != 0 || q.reason != "interaction preparation timed out" || q.retry.Sub(time.Now()) != 2*time.Second {
			t.Fatal(q.reason)
		}
	})
}

func TestWorkerSettings(t *testing.T) {
	cfg := config.Defaults().Learning
	if ValidateSettings(cfg, 1) != nil || ValidateSettings(cfg, -1) == nil || ValidateSettings(cfg, 17) == nil {
		t.Fatal("worker bounds")
	}
	for _, change := range []func(*config.Learning){
		func(c *config.Learning) { c.Enabled = false },
		func(c *config.Learning) { c.Grace = math.NaN() },
		func(c *config.Learning) { c.Poll = 0 },
		func(c *config.Learning) { c.Attempts = 0 },
		func(c *config.Learning) { c.Timeout = -1 },
	} {
		bad := cfg
		change(&bad)
		if ValidateSettings(bad, 2) == nil {
			t.Fatal("accepted", bad)
		}
	}
}

func TestLearningPrecedence(t *testing.T) {
	for _, v := range []string{"0", "Off", " FALSE "} {
		if Eligible(v, false, false) || Eligible(v, true, true) {
			t.Fatal(v)
		}
	}
	for _, v := range []string{"1", "ON", " True "} {
		if !Eligible(v, true, true) {
			t.Fatal(v)
		}
	}
	for _, v := range []string{"", "other"} {
		if !Eligible(v, true, false) || Eligible(v, true, true) || !Eligible(v, false, true) {
			t.Fatal(v)
		}
	}
}

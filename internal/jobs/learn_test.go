package jobs

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/learn"
	"github.com/aspotton/infinitum/internal/store"
)

// learnQueue adds the learning-phase surface to the shared fake backend.
type learnQueue struct {
	backend
	mu                 sync.Mutex
	learnClaims        []*store.Claim
	commits            int
	commitAt           time.Time
	dones              int
	failReason         string
	failRetry          time.Time
	commitErr, doneErr error
	eligible           int
}

func (q *learnQueue) ClaimLearn(context.Context, time.Time, time.Duration, func() bool) (*store.Claim, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.learnClaims) == 0 {
		return nil, nil
	}
	c := q.learnClaims[0]
	q.learnClaims = q.learnClaims[1:]
	return c, nil
}

func (q *learnQueue) CommitLearn(_ context.Context, _ *store.Claim, _ []store.MemoryRow, at time.Time) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.commits++
	q.commitAt = at
	return q.commitErr
}

func (q *learnQueue) LearnDone(context.Context, *store.Claim) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.dones++
	return q.doneErr
}

func (q *learnQueue) LearnFail(_ context.Context, _ *store.Claim, reason string, retry time.Time) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.failReason, q.failRetry = reason, retry
	return q.commitErr
}

func (q *learnQueue) CountEligible(context.Context) (int, error) { return q.eligible, nil }

func (q *learnQueue) Counts(context.Context) (store.JobCounts, error) { return store.JobCounts{}, nil }

func learnPool(q *learnQueue, fn func(context.Context, string) ([]store.MemoryRow, error)) *Pool {
	cfg := config.Defaults().Learning
	cfg.SkipBusy = false
	p := &Pool{queue: q, cfg: cfg, workers: 1, now: time.Now, start: time.Now(),
		busy: func() bool { return false }, learnFn: fn}
	return p
}

func TestLearnPhaseScheduling(t *testing.T) {
	ctx := t.Context()
	now := time.Now()
	for _, tc := range []struct {
		name       string
		claim      *store.Claim
		fn         func(context.Context, string) ([]store.MemoryRow, error)
		commitErr  error
		doneErr    error
		wantWrites int
		wantDones  int
		wantReason string
		wantRetry  bool
	}{
		{name: "writes commit", claim: &store.Claim{ID: "j", Attempts: 1},
			fn: func(context.Context, string) ([]store.MemoryRow, error) {
				return []store.MemoryRow{{Topic: "t"}}, nil
			}, wantWrites: 1},
		{name: "empty ends done", claim: &store.Claim{ID: "j", Attempts: 1},
			fn: func(context.Context, string) ([]store.MemoryRow, error) { return nil, nil }, wantDones: 1},
		{name: "retryable transport", claim: &store.Claim{ID: "j", Attempts: 1},
			fn:         func(context.Context, string) ([]store.MemoryRow, error) { return nil, errors.New("http 502") },
			wantReason: "learning failed", wantRetry: true},
		{name: "config refusal is terminal", claim: &store.Claim{ID: "j", Attempts: 1},
			fn: func(context.Context, string) ([]store.MemoryRow, error) {
				return nil, errors.Join(learn.ErrConfig, errors.New("HTTP 400"))
			}, wantReason: "learning model rejected request configuration"},
		{name: "ceiling", claim: &store.Claim{ID: "j", Attempts: 6},
			wantReason: "max attempts exceeded"},
		{name: "lost commit claim", claim: &store.Claim{ID: "j", Attempts: 1}, wantWrites: 1,
			fn: func(context.Context, string) ([]store.MemoryRow, error) {
				return []store.MemoryRow{{}}, nil
			}, commitErr: store.ErrLostClaim},
		{name: "lost done claim", claim: &store.Claim{ID: "j", Attempts: 1}, wantDones: 1,
			fn: func(context.Context, string) ([]store.MemoryRow, error) { return nil, nil }, doneErr: store.ErrLostClaim},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := &learnQueue{commitErr: tc.commitErr, doneErr: tc.doneErr}
			p := learnPool(q, tc.fn)
			p.processLearn(ctx, tc.claim)
			if q.commits != tc.wantWrites || q.dones != tc.wantDones {
				t.Fatal(q.commits, q.dones)
			}
			switch tc.name {
			case "retryable transport", "config refusal is terminal", "ceiling":
				if q.failReason != tc.wantReason {
					t.Fatal(q.failReason)
				}
				if tc.wantRetry != q.failRetry.After(now) {
					t.Fatal("retry window", q.failRetry)
				}
			case "lost commit claim", "lost done claim":
				if q.failReason != "" {
					t.Fatal("late worker failed a newer claim", q.failReason)
				}
			default:
				if q.failReason != "" {
					t.Fatal(q.failReason)
				}
			}
		})
	}
}

// A pinned fixture clock must not leak into stored rows: the memory a learn
// commit writes carries the same frozen instant the events of its own turn
// carry, while leases and retry deadlines still advance in real time.
func TestCommitStampFollowsThePinnedArtifactClock(t *testing.T) {
	frozen := time.Date(2026, 12, 24, 18, 0, 0, 0, time.UTC)
	q := &learnQueue{}
	p := learnPool(q, func(context.Context, string) ([]store.MemoryRow, error) {
		return []store.MemoryRow{{Topic: "t"}}, nil
	})
	p.fixed = &frozen
	start := p.start
	p.now = func() time.Time { return frozen.Add(time.Since(start)) }
	p.processLearn(t.Context(), &store.Claim{ID: "j", Attempts: 1})
	if q.commits != 1 {
		t.Fatal(q.commits)
	}
	if !q.commitAt.Equal(frozen) {
		t.Fatal("committed memory timestamps drifted from the pinned instant", q.commitAt)
	}
	q = &learnQueue{}
	p = learnPool(q, func(context.Context, string) ([]store.MemoryRow, error) {
		return []store.MemoryRow{{Topic: "t"}}, nil
	})
	p.processLearn(t.Context(), &store.Claim{ID: "j", Attempts: 1})
	if !q.commitAt.After(frozen) {
		t.Fatal("unpinned runs must keep using the wall clock", q.commitAt)
	}
}

func TestLearnStatusSeparatesEligible(t *testing.T) {
	q := &learnQueue{eligible: 3}
	p := learnPool(q, func(context.Context, string) ([]store.MemoryRow, error) { return nil, nil })
	p.learner = nil
	stats, err := p.Status(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, present := stats["learning"]; present {
		t.Fatal("learning block without a learner")
	}
	if _, ok := stats["queue"].(store.JobCounts); !ok {
		t.Fatal("queue shape changed for off-mode parity")
	}
}

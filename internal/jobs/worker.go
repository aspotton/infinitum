package jobs

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/store"
)

const shutdownGrace = 5 * time.Second

type backend interface {
	Claim(context.Context, time.Time, time.Duration, func() bool) (*store.Claim, error)
	Publish(context.Context, *store.Claim, []byte) error
	Fail(context.Context, *store.Claim, string, time.Time) error
	AppendAnswer(context.Context, string, []store.NewEvent, store.InteractionJob) error
	Counts(context.Context) (store.JobCounts, error)
}

type Pool struct {
	queue                                             backend
	cfg                                               config.Learning
	workers                                           int
	recovered                                         int64
	staged, published, retries, failures, storeErrors atomic.Uint64

	busy       func() bool
	start      time.Time
	lastFinish atomic.Int64
	now        func() time.Time
	handle     func(context.Context, *store.Claim) ([]byte, error)

	stop context.CancelFunc
	done chan struct{}
}

func seconds(n float64) time.Duration { return time.Duration(n * float64(time.Second)) }

func validate(cfg config.Learning, workers int) error {
	if !cfg.Enabled {
		return errors.New("--job-workers requires learning.enabled")
	}
	if workers < 1 || workers > 16 {
		return errors.New("--job-workers must be between 1 and 16 when enabled")
	}
	if !(cfg.Poll >= .001 && cfg.Poll <= 86400 && cfg.Timeout >= .001 && cfg.Timeout <= 86400 && cfg.Grace >= 0 && cfg.Grace <= 86400 && cfg.Attempts >= 1) {
		return errors.New("invalid learning queue interval, timeout, idle grace or max_attempts")
	}
	return nil
}

func Start(ctx context.Context, db *store.Snapshot, cfg config.Learning, workers int, fixed *time.Time, busy func() bool) (*Pool, error) {
	if err := validate(cfg, workers); err != nil {
		return nil, err
	}
	q, recovered, err := db.OpenQueue(ctx)
	if err != nil {
		return nil, err
	}
	p := &Pool{queue: q, cfg: cfg, workers: workers, recovered: recovered,
		busy: busy, start: time.Now(), now: time.Now,
		handle: func(ctx context.Context, c *store.Claim) ([]byte, error) { return prepare(ctx, db, c) },
	}
	if fixed != nil {
		// Pinned fixtures still need advancing leases and retry deadlines.
		p.now = func() time.Time { return fixed.Add(time.Since(p.start)) }
	}
	p.run(shutdownGrace)
	return p, nil
}

// Separate cancellation scopes stop polling immediately but let a claimed
// job finish during shutdown. Cancellation leaves the claim for recovery.
func (p *Pool) run(grace time.Duration) {
	polls, stop := context.WithCancel(context.Background())
	work, cancel := context.WithCancel(context.Background())
	p.stop = stop
	p.done = make(chan struct{})
	var workers sync.WaitGroup
	for range p.workers {
		workers.Go(func() { p.loop(polls, work) })
	}
	go func() {
		defer close(p.done)
		defer cancel()
		<-polls.Done()
		timer := time.AfterFunc(grace, cancel)
		workers.Wait()
		timer.Stop()
	}()
}

func (p *Pool) StopClaiming() { p.stop() }
func (p *Pool) Close()        { p.StopClaiming(); <-p.done }

func (p *Pool) ForegroundFinished() {
	p.lastFinish.Store(int64(time.Since(p.start)))
}

func (p *Pool) ready() bool {
	if !p.cfg.SkipBusy {
		return true
	}
	return !p.busy() && time.Since(p.start)-time.Duration(p.lastFinish.Load()) >= seconds(p.cfg.Grace)
}

func (p *Pool) AppendAnswer(ctx context.Context, request string, events []store.NewEvent, j store.InteractionJob) error {
	if err := p.queue.AppendAnswer(ctx, request, events, j); err != nil {
		return err
	}
	p.staged.Add(1)
	return nil
}

func (p *Pool) Status(ctx context.Context) (map[string]any, error) {
	counts, err := p.queue.Counts(ctx)
	if err != nil {
		return nil, err
	}
	return map[string]any{"workers": p.workers, "queue": counts, "recovered": p.recovered,
		"enqueued": p.staged.Load(), "published": p.published.Load(), "retries": p.retries.Load(),
		"failures": p.failures.Load(), "store_errors": p.storeErrors.Load()}, nil
}

func (p *Pool) loop(polls, work context.Context) {
	lease := seconds(p.cfg.Timeout) + time.Minute
	for polls.Err() == nil {
		if p.ready() {
			c, err := p.queue.Claim(polls, p.now(), lease, p.ready)
			if err != nil {
				if polls.Err() != nil {
					return
				}
				p.storeErrors.Add(1)
			} else if c != nil {
				p.process(work, c)
				continue
			}
		}
		select {
		case <-polls.Done():
			return
		case <-time.After(seconds(p.cfg.Poll)):
		}
	}
}

func retryTime(now time.Time, attempts, limit int) time.Time {
	if attempts >= limit {
		return time.Time{}
	}
	return now.Add(time.Duration(min(60, 1<<min(6, attempts))) * time.Second)
}

func (p *Pool) process(work context.Context, c *store.Claim) {
	reason := "max attempts exceeded"
	// Claim increments attempts. A recovered job at the ceiling gets no
	// additional attempt, while an ordinary final attempt still executes.
	if c.Attempts > 0 && c.Attempts <= p.cfg.Attempts {
		ctx, cancel := context.WithTimeout(work, seconds(p.cfg.Timeout))
		defer cancel()
		data, err := p.handle(ctx, c)
		reason = "interaction preparation failed"
		if err == nil && ctx.Err() == nil {
			err = p.queue.Publish(ctx, c, data)
			if err == nil {
				p.published.Add(1)
				return
			}
			if errors.Is(err, store.ErrLostClaim) {
				return
			}
			p.storeErrors.Add(1)
			reason = "job publication failed"
		}
		if ctx.Err() != nil {
			reason = "interaction preparation timed out"
		}
	}
	if work.Err() != nil {
		return
	}
	var retry time.Time
	if c.Attempts > 0 {
		retry = retryTime(p.now(), c.Attempts, p.cfg.Attempts)
	}
	if err := p.queue.Fail(work, c, reason, retry); err != nil {
		if work.Err() == nil && !errors.Is(err, store.ErrLostClaim) {
			p.storeErrors.Add(1)
		}
		return
	}
	if retry.IsZero() {
		p.failures.Add(1)
	} else {
		p.retries.Add(1)
	}
}

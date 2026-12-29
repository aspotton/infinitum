package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/learn"
	"github.com/aspotton/infinitum/internal/store"
)

const shutdownGrace = 5 * time.Second

type backend interface {
	Claim(context.Context, time.Time, time.Duration, func() bool) (*store.Claim, error)
	Publish(context.Context, *store.Claim, []byte) error
	Fail(context.Context, *store.Claim, string, time.Time) error
	AppendAnswer(context.Context, string, []store.NewEvent, store.InteractionJob) error
	Counts(context.Context) (store.JobCounts, error)
	ClaimLearn(context.Context, time.Time, time.Duration, func() bool) (*store.Claim, error)
	CommitEvolution(context.Context, *store.Claim, store.EvolutionPlan, time.Time) (store.EvolutionStats, error)
	CommitLearn(context.Context, *store.Claim, []store.MemoryRow, uint64, store.CommitGuard, time.Time) (int, int, error)
	LearnDone(context.Context, *store.Claim) error
	LearnFail(context.Context, *store.Claim, string, time.Time) error
	CountEligible(context.Context) (int, error)
}

type Pool struct {
	consolidation                                     *consolidationWorker
	maintenance                                       *maintenanceWorker
	summary                                           *summaryWorker
	queue                                             backend
	cfg                                               config.Learning
	learner                                           *learn.Learner
	workers                                           int
	recovered                                         int64
	learnRecovered                                    int64
	staged, published, retries, failures, storeErrors atomic.Uint64
	learnRetries, learnFailures, learnDone            atomic.Uint64

	reinforced, refined, superseded, stale, episodic atomic.Uint64

	busy       func() bool
	start      time.Time
	lastFinish atomic.Int64
	now        func() time.Time
	fixed      *time.Time
	handle     func(context.Context, *store.Claim) ([]byte, error)
	learnFn    func(context.Context, string) (learn.Result, error)

	stop context.CancelFunc
	done chan struct{}
}

func seconds(n float64) time.Duration { return time.Duration(n * float64(time.Second)) }

func ValidateSettings(cfg config.Learning, workers int) error {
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

func Start(ctx context.Context, db *store.Snapshot, settings config.Config, workers int, fixed *time.Time, busy func() bool, learner *learn.Learner) (*Pool, error) {
	cfg := settings.Learning
	if err := ValidateSettings(cfg, workers); err != nil {
		return nil, err
	}
	var q *store.Queue
	var recovered, learnRecovered int64
	var err error
	if (cfg.Maintenance || cfg.Summary.Run || cfg.Consolidation.Run) && (!cfg.Evolve || learner == nil) {
		return nil, errors.New("optional topic and maintenance workers require memory evolution")
	}
	if cfg.Evolve && learner != nil {
		q, recovered, learnRecovered, err = db.OpenEvolution(ctx, settings)
	} else if learner == nil {
		q, recovered, err = db.OpenQueue(ctx)
	} else {
		q, recovered, learnRecovered, err = db.OpenQueueLearn(ctx)
	}
	if err != nil {
		return nil, err
	}
	p := &Pool{queue: q, cfg: cfg, learner: learner, workers: workers, recovered: recovered, learnRecovered: learnRecovered,
		busy: busy, start: time.Now(), now: time.Now, fixed: fixed,
		handle: func(ctx context.Context, c *store.Claim) ([]byte, error) { return prepare(ctx, db, c) },
	}
	if learner != nil {
		p.learnFn = func(ctx context.Context, payload string) (learn.Result, error) {
			return learner.Learn(ctx, []byte(payload))
		}
	}
	if fixed != nil {
		// Pinned fixtures still need advancing leases and retry deadlines.
		p.now = func() time.Time { return fixed.Add(time.Since(p.start)) }
	}
	if cfg.Summary.Run {
		p.summary = &summaryWorker{q: q}
	}
	if cfg.Maintenance {
		p.maintenance = newMaintenance(q, settings)
	}
	if cfg.Consolidation.Run {
		p.consolidation = &consolidationWorker{q: q}
	}
	p.run(shutdownGrace)
	return p, nil
}

// stamp is the clock for stored rows, matching proxy.Server.stamp: the frozen
// --now instant while one is pinned, otherwise the wall clock. Created memory
// rows must carry the same instant the events of their own turn carry, which
// is what makes a pinned comparison store agree with the reference runtime.
// Leases and retry deadlines keep using p.now, which advances in real time
// even while the artifact clock is pinned.
func (p *Pool) stamp() time.Time {
	if p.fixed != nil {
		return *p.fixed
	}
	return time.Now()
}

// Separate cancellation scopes stop polling immediately but let a claimed
// job finish during shutdown. Cancellation leaves the claim for recovery.
func (p *Pool) run(grace time.Duration) {
	polls, stop := context.WithCancel(context.Background())
	work, cancel := context.WithCancel(context.Background())
	p.stop = stop
	p.done = make(chan struct{})
	var workers sync.WaitGroup
	for i := range p.workers {
		workers.Go(func() { p.loop(polls, work, i == 0) })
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
	j.Learn = p.learner != nil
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
	out := map[string]any{"workers": p.workers, "queue": counts, "recovered": p.recovered,
		"enqueued": p.staged.Load(), "published": p.published.Load(), "retries": p.retries.Load(),
		"failures": p.failures.Load(), "store_errors": p.storeErrors.Load()}
	if p.learner != nil {
		// Newly eligible work is reported separately from historical pending
		// rows so an operator can see what this runtime may consume. Queue
		// counts are SQL-derived and survive restarts; the outcome counters
		// are per-process and zero on restart.
		eligible, err := p.queue.CountEligible(ctx)
		if err != nil {
			return nil, err
		}
		queue, _ := json.Marshal(counts)
		var queueMap map[string]any
		if json.Unmarshal(queue, &queueMap) != nil {
			return nil, err
		}
		queueMap["pending_eligible_learn_interaction"] = eligible
		out["queue"] = queueMap
		out["learn_recovered"] = p.learnRecovered
		c := p.learner.Counters()
		learning := map[string]any{
			"created": c.Created, "empty": c.Empty, "invalid": c.Invalid,
			// Duplicate already includes episodic duplicate-skips; adding
			// EpisodicSkips here counted one skip twice (PR #69 defect 8).
			// episodic_skips stays its own diagnostic field below.
			"duplicate": c.Duplicate, "unsupported": c.Unsupported,
			"no_model": c.NoModel, "no_assistant": c.NoAssistant, "empty_final": c.EmptyFinal,
			"embedding_degraded": c.Degraded, "episodic_skips": c.EpisodicSkips,
			"lost_claims": c.LostClaims, "done": p.learnDone.Load(),
			"retries": p.learnRetries.Load(), "failures": p.learnFailures.Load(),
		}
		if p.cfg.Evolve {
			learning["reinforced"] = p.reinforced.Load()
			learning["refined"] = p.refined.Load()
			learning["superseded"] = p.superseded.Load()
			learning["stale"] = p.stale.Load()
			learning["episodic_skips"] = p.episodic.Load()
		}
		out["learning"] = learning
		if p.consolidation != nil {
			view, err := p.consolidation.status(ctx)
			if err != nil {
				return nil, err
			}
			out["consolidation"] = view
		}
		if p.maintenance != nil {
			out["maintenance"] = p.maintenance.status()
		}
		if p.summary != nil {
			view, err := p.summary.status(ctx)
			if err != nil {
				return nil, err
			}
			out["summaries"] = view
		}
	}
	return out, nil
}

func (p *Pool) loop(polls, work context.Context, primary bool) {
	// U4: the claim lease stays learning.timeout_seconds + 60s, matching the
	// Python worker's derived lease. Takeover safety comes from the fenced
	// commit transaction, so the lease only bounds takeover latency.
	lease := seconds(p.cfg.Timeout) + time.Minute
	for polls.Err() == nil {
		// One bounded step on the first worker, then offer every normal queue
		// its usual turn. Recheck foreground activity after any network I/O.
		worked := primary && p.maintenance != nil && p.ready() && p.maintenance.step(polls, p)
		if polls.Err() == nil && p.ready() {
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
			if p.learner != nil {
				c, err = p.queue.ClaimLearn(polls, p.now(), lease, p.ready)
				if err != nil {
					if polls.Err() != nil {
						return
					}
					p.storeErrors.Add(1)
				} else if c != nil {
					p.processLearn(work, c)
					// Offer a due refresh one turn even with a learn backlog.
					p.pollSummary(polls, work, lease)
					if primary {
						p.pollConsolidation(polls, work, lease)
					}
					continue
				}
				summarized := p.pollSummary(polls, work, lease)
				consolidated := primary && p.pollConsolidation(polls, work, lease)
				if summarized || consolidated {
					continue
				}
			}
		}
		if worked {
			continue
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

// processLearn consumes one eligible published job. The learner has already
// done every model and embedding call outside SQLite; the terminal
// transition commits atomically with the memory changes, fenced on this
// exact claim so a taken-over worker can never double-apply.
func (p *Pool) processLearn(work context.Context, c *store.Claim) {
	reason := "max attempts exceeded"
	terminal := false
	if c.Attempts > 0 && c.Attempts <= p.cfg.Attempts {
		ctx, cancel := context.WithTimeout(work, seconds(p.cfg.Timeout))
		var res learn.Result
		var err error
		if p.cfg.Evolve {
			res, err = p.learner.LearnEnrolled(ctx, []byte(c.Payload), c.EnrolledRequest)
		} else {
			res, err = p.learnFn(ctx, c.Payload)
		}
		writes := res.Writes
		if errors.Is(err, learn.ErrConfig) {
			// A refusal naming max_tokens is a config diagnostic, not a
			// transport failure: retrying the identical request cannot help.
			reason, terminal = "learning model rejected request configuration", true
		} else if errors.Is(err, learn.ErrProvenance) {
			// Malformed durable evidence is data corruption, not a transient
			// failure: the fixed reason is content-free and the transition is
			// terminal, so a static row can never become a retry loop.
			reason, terminal = "learn payload provenance failed", true
		} else if err == nil && ctx.Err() == nil {
			if res.Evolution != nil {
				err = p.commitEvolution(ctx, c, res)
			} else if len(writes) > 0 {
				var guard store.CommitGuard
				if p.learner != nil {
					guard = p.learner.CommitGuard()
				}
				var created, skipped int
				created, skipped, err = p.queue.CommitLearn(work, c, writes, res.Generation, guard, p.stamp())
				if err == nil && p.learner != nil {
					// Created counts committed rows and commit-time duplicate
					// skips count exactly like decide-time duplicates; both
					// increments precede the done counter so a snapshot never
					// sees done lead created (PR #69 defect 8, invariant kept
					// order-independent for lane comparisons).
					p.learner.Created(created)
					p.learner.Duplicates(skipped)
				}
			} else {
				err = p.queue.LearnDone(work, c)
			}
			if err == nil {
				p.learnDone.Add(1)
				cancel()
				return
			}
			if errors.Is(err, store.ErrLostClaim) {
				if p.learner != nil {
					p.learner.LostClaim()
				}
				cancel()
				return
			}
			switch {
			case ctx.Err() != nil:
				reason = "learning timed out"
			case errors.Is(err, store.ErrCorpusChanged):
				reason = "learning corpus changed"
			default:
				p.storeErrors.Add(1)
				reason = "learning commit failed"
			}
		} else {
			if ctx.Err() != nil {
				reason = "learning timed out"
			} else {
				reason = "learning failed"
			}
		}
		cancel()
	}
	if work.Err() != nil {
		return
	}
	var retry time.Time
	if c.Attempts > 0 && !terminal {
		retry = retryTime(p.now(), c.Attempts, p.cfg.Attempts)
	}
	if err := p.queue.LearnFail(work, c, reason, retry); err != nil {
		if work.Err() == nil && !errors.Is(err, store.ErrLostClaim) {
			p.storeErrors.Add(1)
		}
		return
	}
	if retry.IsZero() {
		p.learnFailures.Add(1)
	} else {
		p.learnRetries.Add(1)
	}
}

// A competing creation may supply the very fact we would otherwise insert.
// Match the original proposals again without repeating the model call or
// holding SQLite over embedding I/O. Bound contention by the job deadline
// and retry budget. Counters advance only for committed changes.
func (p *Pool) commitEvolution(ctx context.Context, c *store.Claim, res learn.Result) error {
	for range 3 {
		plan, err := res.Evolution(ctx)
		if err != nil {
			return err
		}
		plan.ScheduleTime = p.now()
		stats, err := p.queue.CommitEvolution(ctx, c, plan, p.stamp())
		if errors.Is(err, store.ErrCorpusChanged) {
			continue
		}
		if err != nil {
			return err
		}
		p.learner.Created(stats.Created)
		p.learner.Duplicates(stats.Duplicate)
		p.reinforced.Add(uint64(stats.Reinforced))
		p.refined.Add(uint64(stats.Refined))
		p.superseded.Add(uint64(stats.Superseded))
		p.stale.Add(uint64(stats.Stale))
		p.episodic.Add(uint64(stats.EpisodicSkips))
		return nil
	}
	return store.ErrCorpusChanged
}

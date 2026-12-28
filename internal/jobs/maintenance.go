package jobs

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/store"
)

// Publish value snapshots so status never waits for a model or codec.
// Only the first worker mutates the sweep state.
type maintenanceStatus struct {
	Accesses       uint64 `json:"accesses"`
	Archived       int    `json:"archived"`
	RetirementRuns int    `json:"retirement_runs"`
	Retirement     string `json:"retirement"`
	Purged         int    `json:"purged_jobs"`
	Cleanup        string `json:"cleanup"`
	Compressed     int    `json:"compressed_events"`
	Compression    string `json:"compression"`
	Backfilled     int    `json:"embeddings_backfilled"`
	Stale          int    `json:"backfill_stale"`
	Backfill       string `json:"backfill"`
	Failures       int    `json:"failures"`
}

type maintenanceWorker struct {
	q              *store.Queue
	retention      time.Duration
	nextRetirement time.Time
	embeddingModel string
	pass           *store.BackfillPass
	after          string
	turn           int
	stats          maintenanceStatus
	view           atomic.Value
}

func newMaintenance(q *store.Queue, c config.Config) *maintenanceWorker {
	m := &maintenanceWorker{q: q, embeddingModel: c.Embeddings.Model}
	m.stats = maintenanceStatus{Retirement: "disabled", Cleanup: "pending", Compression: "pending", Backfill: "disabled"}
	if c.Memory.Enabled && c.Memory.EpisodicDays > 0 {
		m.retention = seconds(c.Memory.EpisodicDays * 86400)
		m.stats.Retirement = "pending"
	}
	if c.Embeddings.Enabled {
		m.stats.Backfill = "pending"
	}
	m.view.Store(m.stats)
	return m
}

func (m *maintenanceWorker) status() maintenanceStatus {
	view := m.view.Load().(maintenanceStatus)
	view.Accesses = m.q.Accesses()
	return view
}

// Startup sweeps stop independently on failure. Each successful chunk is
// durable, and the next startup retries from its checkpoint. Only retirement
// is periodic. Its schedule uses the advancing clock even under --now.
func (m *maintenanceWorker) step(ctx context.Context, p *Pool) bool {
	now := p.now()
	if m.retention > 0 && !now.Before(m.nextRetirement) {
		m.nextRetirement = now.Add(time.Minute)
		stamp := p.stamp()
		n, err := m.q.RetireEpisodes(ctx, stamp.Add(-m.retention), stamp, now, p.cfg.Model)
		if err == nil {
			m.stats.RetirementRuns++
			m.stats.Archived += n
			m.stats.Retirement = "idle"
		}
		m.finish(ctx, p, &m.stats.Retirement, err)
		return true
	}
	phases := [...]*string{&m.stats.Cleanup, &m.stats.Compression, &m.stats.Backfill}
	for range phases {
		turn := m.turn
		m.turn = (turn + 1) % len(phases)
		phase := phases[turn]
		if *phase != "pending" && *phase != "running" {
			continue
		}
		*phase = "running"
		m.view.Store(m.stats)
		var err error
		switch turn {
		case 0:
			var n int
			var more bool
			m.after, n, more, err = m.q.PurgeDone(ctx, p.stamp().Add(-7*24*time.Hour), m.after)
			m.stats.Purged += n
			if !more {
				*phase = "done"
			}
		case 1:
			var n int
			n, err = m.q.CompressBatch(ctx)
			m.stats.Compressed += n
			if n == 0 {
				*phase = "done"
			}
		case 2:
			if m.pass == nil {
				m.pass, err = m.q.BeginBackfill(ctx, m.embeddingModel)
			}
			if err == nil {
				var wrote, done bool
				wrote, done, err = m.q.BackfillOne(ctx, m.pass, p.stamp(), p.learner.Embed)
				switch {
				case done:
					*phase = "done"
				case wrote:
					m.stats.Backfilled++
				case err == nil:
					m.stats.Stale++
				}
			}
		}
		m.finish(ctx, p, phase, err)
		return true
	}
	return false
}

func (m *maintenanceWorker) finish(ctx context.Context, p *Pool, phase *string, err error) {
	if err != nil && ctx.Err() == nil {
		*phase = "failed"
		m.stats.Failures++
		if !errors.Is(err, store.ErrInvalidEmbedding) {
			p.storeErrors.Add(1)
		}
	}
	m.view.Store(m.stats)
}

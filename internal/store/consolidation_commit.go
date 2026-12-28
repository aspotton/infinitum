package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"time"
)

type ConsolidationStats struct {
	Changed   int  `json:"changed"`
	Clusters  int  `json:"clusters"`
	Merged    int  `json:"merged"`
	Conflicts int  `json:"conflicts"`
	Skipped   int  `json:"skipped"`
	NoOp      bool `json:"no_op"`
	Continued bool `json:"-"`
}

func (b *ConsolidationBatch) fence(ctx context.Context, tx *sql.Tx, stmt string, args ...any) error {
	cl := b.claim
	return fenceRows(ctx, tx, stmt+consolidationFence, append(args, cl.ID, cl.locked, cl.Attempts, cl.Payload, consolidationKey+cl.ID, b.enrollment)...)
}

func (q *Queue) FailConsolidation(ctx context.Context, b *ConsolidationBatch, reason string, retry time.Time) error {
	return q.learnFence(ctx, func(tx *sql.Tx) error {
		if retry.IsZero() {
			return b.fence(ctx, tx, "UPDATE jobs SET status='failed',locked_at=NULL,last_error=?", reason)
		}
		return b.fence(ctx, tx, "UPDATE jobs SET status='pending',locked_at=NULL,last_error=?,run_after=?", reason, ISOTime(retry))
	}, nil)
}

// Fence the exact attempt and re-read the working set in the same transaction
// as all mutations. A partial merge would apply wording derived from a member
// that has since changed. Reject the entire proposal, preserving its checkpoint.
func (q *Queue) CommitConsolidation(ctx context.Context, b *ConsolidationBatch, plan ConsolidationPlan, now, stamp time.Time) (ConsolidationStats, error) {
	var stats ConsolidationStats
	if q.consolidation == nil || !b.Valid() || b.checkpoint == "" {
		return stats, ErrLostClaim
	}
	err := q.learnFence(ctx, func(tx *sql.Tx) error {
		if err := b.fence(ctx, tx, "UPDATE jobs SET status='done',locked_at=NULL,last_error=NULL"); err != nil {
			return err
		}
		current := ConsolidationBatch{consolidationPayload: b.consolidationPayload}
		if err := q.consolidation.readPage(ctx, tx, &current); err != nil {
			return err
		}
		if current.checkpoint != b.checkpoint || current.Changed != b.Changed || current.latest != b.latest || current.total != b.total ||
			!reflect.DeepEqual(b.Page, current.Page) || !reflect.DeepEqual(b.Vectors, current.Vectors) {
			return ErrCorpusChanged
		}
		stats = ConsolidationStats{Changed: b.Changed, Clusters: plan.Clusters, Skipped: plan.Skipped, NoOp: b.NoOp}
		at := ISOTime(stamp)
		if !stats.NoOp {
			if err := q.applyDecisions(ctx, tx, b, plan, &stats, at); err != nil {
				return err
			}
			if stats.Merged > 0 {
				if err := q.refreshTopic(ctx, tx, b.Topic, at, b.Model, now, true); err != nil {
					return err
				}
				if len(b.Page) == q.consolidation.cfg.Limit {
					next := b.consolidationPayload
					next.Continuation = true
					if err := enqueueConsolidation(ctx, tx, next, now); err != nil {
						return err
					}
					stats.Continued = true
				}
			}
			if _, err := tx.ExecContext(ctx, putMeta, consolidationLast+b.Topic, at); err != nil {
				return err
			}
		}
		body, err := json.Marshal(stats)
		if err != nil {
			return err
		}
		meta := struct {
			Topic string `json:"topic"`
			ConsolidationStats
		}{b.Topic, stats}
		if err := auditConsolidation(ctx, tx, "consolidation.pass", string(body), meta, at); err != nil {
			return err
		}
		if stats.Merged > 0 {
			q.store.generation.Add(1)
		}
		return nil
	}, nil)
	if err != nil {
		return ConsolidationStats{}, err
	}
	return stats, nil
}

func auditConsolidation(ctx context.Context, tx *sql.Tx, kind, content string, metadata any, at string) error {
	id, err := newID("evt")
	if err != nil {
		return err
	}
	raw, err := json.Marshal(metadata)
	if err != nil {
		return err
	}
	plain, blob, err := EncodeEvent(content)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, auditSQL, id, kind, plain, string(raw), at, blob)
	return err
}

func (q *Queue) applyDecisions(ctx context.Context, tx *sql.Tx, b *ConsolidationBatch, plan ConsolidationPlan, stats *ConsolidationStats, at string) error {
	available := map[string]Memory{}
	for _, m := range b.Page {
		available[m.ID] = m
	}
	for _, d := range plan.Decisions {
		winner, ok := available[d.Survivor]
		if !ok || len(d.Members) < 2 || !slices.Contains(d.Members, d.Survivor) {
			return errors.New("invalid consolidation survivor")
		}
		var history []string
		for _, id := range d.Members {
			m, ok := available[id]
			if !ok || m.Type != winner.Type || m.Topic != b.Topic || m.Status != "active" {
				return errors.New("invalid or reused consolidation member")
			}
			delete(available, id)
			if d.Conflict {
				history = append(history, m.ID+" ["+m.Type+"] "+m.Content)
			}
		}
		if d.Conflict {
			meta := map[string]any{"topic": b.Topic, "cluster_ids": d.Members}
			if err := auditConsolidation(ctx, tx, "consolidation.conflict", strings.Join(history, "; "), meta, at); err != nil {
				return err
			}
			stats.Conflicts++
			continue
		}
		if strings.TrimSpace(d.Content) == "" {
			return errors.New("empty canonical content")
		}
		if err := q.mergeCluster(ctx, tx, winner, d, at); err != nil {
			return err
		}
		stats.Merged++
	}
	return nil
}

func clusterSources(ctx context.Context, tx *sql.Tx, d ConsolidationDecision) ([]string, bool, error) {
	args := []any{d.Survivor}
	for _, id := range d.Members {
		args = append(args, id)
	}
	rows, err := tx.QueryContext(ctx, `SELECT event_id,max(memory_id=?) FROM memory_sources
        WHERE memory_id IN (`+placeholders(len(d.Members))+`) GROUP BY event_id ORDER BY event_id`, args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var ids []string
	newEvidence := false
	for rows.Next() {
		var id string
		var attached bool
		if err := rows.Scan(&id, &attached); err != nil {
			return nil, false, err
		}
		ids = append(ids, id)
		newEvidence = newEvidence || !attached
	}
	return ids, newEvidence, rows.Err()
}

// Keep every predecessor and its original observations. The survivor gets
// one half-weight, sessionless agent observation over the union of sources.
func (q *Queue) mergeCluster(ctx context.Context, tx *sql.Tx, old Memory, d ConsolidationDecision, at string) error {
	ids, newSource, err := clusterSources(ctx, tx, d)
	if err != nil {
		return err
	}
	row := MemoryRow{Sources: ids, Content: d.Content, Topic: old.Topic, Confidence: old.Confidence, Importance: old.Importance}
	inserted, err := recordObservation(ctx, tx, old.ID, row, at, old.Confidence, "agent_observation", .5)
	if err != nil {
		return err
	}
	fresh := inserted && (newSource || len(ids) == 0)
	details := map[string]any{"method": "consolidation", "cluster_ids": d.Members}
	if err := applyReinforcement(ctx, tx, &old, row, details, fresh, old.Content != d.Content, at); err != nil {
		return err
	}
	if err := refreshIndex(ctx, tx, q.store, old.ID, row, at); err != nil {
		return err
	}
	for _, id := range d.Members {
		if id == old.ID {
			continue
		}
		if err := fenceRows(ctx, tx, closeMemory, old.ID, at, at, id); err != nil {
			return err
		}
		if q.store.FTS {
			if _, err := tx.ExecContext(ctx, deleteFTSMemory, id); err != nil {
				return err
			}
		}
	}
	return q.dirtyMemory(ctx, tx, old.Topic, old.ID, at)
}

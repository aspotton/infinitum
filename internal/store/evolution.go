package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"
)

// Change is a decision made against a bounded set of active memories. Targets
// are the versions the learner evaluated, never IDs supplied directly by a model.
type Change struct {
	Kind    ChangeKind
	Row     MemoryRow
	Targets []Memory
	// A named confirmation is conditional on the version shown during
	// extraction, even when the new search found no compatible target.
	Confirmation *Memory
	Evidence     map[string]any
}

type ChangeKind uint8

const (
	Create ChangeKind = iota
	Reinforce
	Refine
	Replace
)

type EvolutionPlan struct {
	SummaryModel              string
	ScheduleTime              time.Time
	Duplicates, EpisodicSkips int
	Request                   string
	Generation, AccessVersion uint64
	Changes                   []Change
}

type EvolutionStats struct {
	EpisodicSkips                                              int
	Created, Reinforced, Refined, Superseded, Duplicate, Stale int
}

// A newly committed row could turn a proposed create into a reinforcement.
// Re-evaluate outside SQLite using the same extraction and original shown IDs.
var ErrCorpusChanged = errors.New("memory corpus changed during matching")

const (
	insertEvolutionEligible = "INSERT INTO meta(key,value) VALUES(?,?)"
	updateMemory            = `UPDATE memories SET content=?,observation_count=?,confidence=?,importance=?,
        metadata_json=?,updated_at=? WHERE id=? AND status='active'`
	closeMemory = `UPDATE memories SET status='superseded',superseded_by=?,updated_at=?,
        valid_until=COALESCE(valid_until,?) WHERE id=? AND status='active'`
	dirtyTopic = `INSERT INTO topic_updates(topic,memory_id,created_at) VALUES(?,?,?)
        ON CONFLICT(topic,memory_id) DO UPDATE SET created_at=excluded.created_at`
	clearSummary = `UPDATE topics SET summary='',updated_at=?,
        memory_count=(SELECT count(*) FROM memories WHERE topic=? AND status='active') WHERE topic=?`
	deleteVector = "DELETE FROM memory_embeddings WHERE memory_id=?"
	// Row order distinguishes concurrent turns even under a frozen test clock.
	newerEvidence = `SELECT EXISTS(SELECT 1 FROM memory_sources s JOIN events e ON e.id=s.event_id
        WHERE s.memory_id=? AND e.event_type='message.user' AND e.rowid >
        (SELECT rowid FROM events WHERE request_id=? AND event_type='message.user' LIMIT 1))`
)

func checkEvolution(ctx context.Context, db *sql.DB) error {
	var unsafe bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_schema
        WHERE type='trigger' AND lower(tbl_name) IN ('topics','topic_updates'))`).Scan(&unsafe); err != nil {
		return err
	}
	if unsafe {
		return errors.New("unexpected triggers on evolution tables")
	}
	for _, stmt := range []string{insertEvolutionEligible, updateMemory, closeMemory, dirtyTopic, clearSummary, deleteVector, newerEvidence} {
		rows, err := db.QueryContext(ctx, "EXPLAIN "+stmt, make([]any, strings.Count(stmt, "?"))...)
		if err != nil {
			return err
		}
		if err = rows.Close(); err != nil {
			return err
		}
	}
	return nil
}

// CommitEvolution owns the only write transaction for a completed extraction.
// The request marker also fences an accidentally republished job with a new ID.
func (q *Queue) CommitEvolution(ctx context.Context, c *Claim, plan EvolutionPlan, now time.Time) (EvolutionStats, error) {
	var stats EvolutionStats
	if q.eligibility != evolveEligiblePrefix || plan.Request == "" {
		return stats, errors.New("evolution requires an enrolled request")
	}
	stamp := ISOTime(now)
	err := q.learnFence(ctx, func(tx *sql.Tx) error {
		if err := fenceRows(ctx, tx, learnDoneSQL+` AND EXISTS (SELECT 1 FROM meta WHERE key=? AND value=?)`, c.ID, c.locked, evolveEligiblePrefix+c.ID, plan.Request); err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, "INSERT INTO meta(key,value) VALUES(?,'1') ON CONFLICT(key) DO NOTHING", "go_evolved_request|"+plan.Request)
		if err != nil {
			return err
		}
		inserted, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if inserted == 0 {
			stats.Duplicate = len(plan.Changes)
			return nil
		}
		for _, change := range plan.Changes {
			if change.Kind == Create && (q.store.Generation() != plan.Generation ||
				(change.Row.Type == "episodic" && q.store.AccessVersion() != plan.AccessVersion)) {
				return ErrCorpusChanged
			}
		}
		stats.Duplicate, stats.EpisodicSkips = plan.Duplicates, plan.EpisodicSkips
		for i := 0; i < plan.EpisodicSkips; i++ {
			if _, err := tx.ExecContext(ctx, setMetaCount, "episodic_skips_total"); err != nil {
				return err
			}
		}
		for _, change := range plan.Changes {
			if err := q.applyChange(ctx, tx, plan, change, stamp, &stats); err != nil {
				return err
			}
		}
		// The recorder serializes access on one SQLite connection. Invalidate
		// before it is released, just as for creation-only learning.
		if stats.Created+stats.Reinforced+stats.Refined > 0 {
			q.store.generation.Add(1)
		}
		return nil
	}, nil)
	if err != nil {
		return EvolutionStats{}, err
	}
	return stats, nil
}

func currentTarget(ctx context.Context, tx *sql.Tx, expected Memory) (Memory, bool, error) {
	current, err := scanMemory(tx.QueryRowContext(ctx, memorySelect+"WHERE id=?", expected.ID))
	if errors.Is(err, sql.ErrNoRows) {
		return Memory{}, false, nil
	}
	ok := current.Status == "active" && current.Content == expected.Content && current.Type == expected.Type && current.Topic == expected.Topic
	return current, ok, err
}

func (q *Queue) applyChange(ctx context.Context, tx *sql.Tx, plan EvolutionPlan, change Change, stamp string, stats *EvolutionStats) error {
	row := change.Row
	if (change.Kind == Create && len(change.Targets) != 0) ||
		(change.Kind == Replace && len(change.Targets) == 0) ||
		((change.Kind == Reinforce || change.Kind == Refine) && len(change.Targets) != 1) || change.Kind > Replace {
		return errors.New("invalid evolution targets")
	}
	// Validate the whole target set before creating a successor. Re-read
	// scores and metadata so two confirmations never lose an observation.
	// A correction can commit while the extractor is answering. Its
	// predecessor must not reappear as a fresh create or provide evidence
	// for a different assertion just because it vanished from search.
	if change.Confirmation != nil {
		_, ok, err := currentTarget(ctx, tx, *change.Confirmation)
		if err != nil {
			return err
		}
		if !ok {
			stats.Stale++
			return nil
		}
	}
	var target Memory
	for _, expected := range change.Targets {
		current, ok, err := currentTarget(ctx, tx, expected)
		if err != nil {
			return err
		}
		if !ok {
			stats.Stale++
			return nil
		}
		if change.Kind != Reinforce {
			var stale bool
			if err := tx.QueryRowContext(ctx, newerEvidence, current.ID, plan.Request).Scan(&stale); err != nil {
				return err
			}
			if stale {
				stats.Stale++
				return nil
			}
		}
		target = current
	}
	if change.Kind == Reinforce || change.Kind == Refine {
		return q.updateTarget(ctx, tx, plan, target, change, stamp, stats)
	}
	id, err := createMemoryTx(ctx, tx, q.store, row, stamp)
	if err != nil {
		return err
	}
	stats.Created++
	for _, old := range change.Targets {
		if _, err := tx.ExecContext(ctx, closeMemory, id, stamp, stamp, old.ID); err != nil {
			return err
		}
		if q.store.FTS {
			if _, err := tx.ExecContext(ctx, deleteFTSMemory, old.ID); err != nil {
				return err
			}
		}
		if err := q.markTopic(ctx, tx, plan, old.Topic, old.ID, stamp, true); err != nil {
			return err
		}
		stats.Superseded++
	}
	return q.markTopic(ctx, tx, plan, row.Topic, id, stamp, change.Kind == Replace)
}

// Updates retain the original ID, creation and observation timestamps,
// evidence chain and validity window. No duplicate observation can boost
// confidence. A replayed refine can still converge the wording.
func (q *Queue) updateTarget(ctx context.Context, tx *sql.Tx, plan EvolutionPlan, old Memory, change Change, stamp string, stats *EvolutionStats) error {
	row := change.Row
	fresh, err := recordEvidence(ctx, tx, old.ID, row, stamp, old.Confidence)
	if err != nil {
		return err
	}
	rewrite := change.Kind == Refine && old.Content != row.Content
	if !fresh && !rewrite {
		stats.Duplicate++
		return nil
	}
	if err := applyReinforcement(ctx, tx, &old, row, change.Evidence, fresh, rewrite, stamp); err != nil {
		return err
	}
	if change.Kind == Refine {
		row.Topic = old.Topic
		if err := refreshIndex(ctx, tx, q.store, old.ID, row, stamp); err != nil {
			return err
		}
		stats.Refined++
	} else {
		stats.Reinforced++
	}
	return q.markTopic(ctx, tx, plan, old.Topic, old.ID, stamp, rewrite)
}

// Shared scoring and metadata rules for interaction and derived evidence.
func applyReinforcement(ctx context.Context, tx *sql.Tx, old *Memory, row MemoryRow, evidence map[string]any, fresh, rewrite bool, stamp string) error {
	if fresh {
		old.Count++
		old.Confidence = min(1, old.Confidence+(row.Confidence-old.Confidence)/float64(old.Count)+0.02)
		old.Importance = min(1, math.Max(old.Importance, row.Importance)+0.01)
		var meta map[string]json.RawMessage
		if json.Unmarshal(old.Metadata, &meta) != nil || meta == nil {
			return errors.New("invalid reinforcement metadata")
		}
		details := make(map[string]any, len(evidence)+1)
		for k, v := range evidence {
			details[k] = v
		}
		details["at"] = stamp
		var err error
		if meta["last_reinforcement"], err = json.Marshal(details); err != nil {
			return err
		}
		if old.Metadata, err = json.Marshal(meta); err != nil {
			return err
		}
	}
	if rewrite {
		old.Content = row.Content
	}
	if _, err := tx.ExecContext(ctx, updateMemory, old.Content, old.Count, old.Confidence, old.Importance, string(old.Metadata), stamp, old.ID); err != nil {
		return err
	}
	if rewrite {
		// A vector for the previous wording must never describe a new statement.
		_, err := tx.ExecContext(ctx, deleteVector, old.ID)
		return err
	}
	return nil
}

// Suppress obsolete wording immediately. The optional summary job is part
// of this same commit, so a crash cannot separate a change from its refresh.
func (q *Queue) markTopic(ctx context.Context, tx *sql.Tx, plan EvolutionPlan, topic, id, stamp string, invalidate bool) error {
	if err := q.dirtyMemory(ctx, tx, topic, id, stamp); err != nil {
		return err
	}
	return q.refreshTopic(ctx, tx, topic, stamp, plan.SummaryModel, plan.ScheduleTime, invalidate)
}

func (q *Queue) dirtyMemory(ctx context.Context, tx *sql.Tx, topic, id, stamp string) error {
	if _, err := tx.ExecContext(ctx, dirtyTopic, topic, id, stamp); err != nil {
		return err
	}
	if q.summaries == nil {
		// Paused changes are ineligible even under an identical pinned clock.
		_, err := tx.ExecContext(ctx, "DELETE FROM meta WHERE key=?", summaryDirty+id)
		return err
	}
	_, err := tx.ExecContext(ctx, putMeta, summaryDirty+id, stamp)
	return err
}

// Several retirements in the same topic require just one recount and revision.
func (q *Queue) refreshTopic(ctx context.Context, tx *sql.Tx, topic, stamp, model string, now time.Time, invalidate bool) error {
	if invalidate {
		if _, err := tx.ExecContext(ctx, clearSummary, stamp, topic, topic); err != nil {
			return err
		}
	}
	if q.summaries == nil {
		return nil
	}
	return q.summaries.schedule(ctx, tx, topic, model, now)
}

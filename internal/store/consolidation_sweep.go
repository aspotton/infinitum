package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// ConsolidationEligibility describes a single successful sweep BEFORE selecting
// its one job. Keep the selected topic and all other identifiers out of status.
type ConsolidationEligibility struct {
	AsOf            string  `json:"as_of"`
	MinChanged      int     `json:"min_changed"`
	IntervalSeconds float64 `json:"interval_seconds"`
	ActiveMemories  int     `json:"active_memories"`
	Topics          int     `json:"topics"`
	SingletonTopics int     `json:"singleton_topics"`
	MaxChanged      int     `json:"max_changed_outside_interval_with_multiple_memories"`

	// First matching reason in this order. These six counts sum to Topics.
	Interval      int `json:"interval"`
	OneActive     int `json:"one_active_memory"`
	BelowMinimum  int `json:"below_min_changed"`
	AlreadyQueued int `json:"already_queued_go"`
	Blocked       int `json:"blocked_by_unenrolled_job"`
	Eligible      int `json:"eligible_now"`

	EligibleAt struct {
		Two   int `json:"2"`
		Four  int `json:"4"`
		Six   int `json:"6"`
		Eight int `json:"8"`
	} `json:"eligible_at_min_changed"`
}

// The two IN subqueries build membership indexes once per statement. A join
// on a derived JSON expression can scan every job for every topic. Duplicate
// jobs cannot multiply counts. Match the queue's ownership test
// (enrollment exists), leaving payload and model validation to the claim.
// One materialized set drives both selection and diagnostics, once per sweep.
// No topic list crosses the SQLite boundary and /status never runs this query.
const dueTopic = `WITH counts AS (
    SELECT m.topic, count(*) AS n, t.value AS checkpoint,
           sum(m.created_at>coalesce(t.value,?) OR m.updated_at>coalesce(t.value,?)) AS changed
    FROM memories m LEFT JOIN meta t ON t.key=?||m.topic
    WHERE m.status='active' GROUP BY m.topic
), busy AS MATERIALIZED (
    SELECT CASE WHEN json_valid(j.payload_json) THEN json_extract(j.payload_json,'$.topic') END AS target,
           e.key IS NOT NULL AS enrolled
    FROM jobs j LEFT JOIN meta e ON e.key=?||j.id
    WHERE j.job_type='consolidate_topic' AND j.status IN ('pending','running')
), classified AS MATERIALIZED (
    SELECT topic,n,changed,
           CASE WHEN topic='' THEN 'unnamed'
                WHEN checkpoint>? THEN 'interval'
                WHEN n<2 THEN 'single'
                WHEN topic IN (SELECT target FROM busy WHERE enrolled) THEN 'queued'
                WHEN topic IN (SELECT target FROM busy) THEN 'blocked'
                ELSE 'available' END AS state,
           changed>=? AS enough
    FROM counts
)
SELECT coalesce((SELECT topic FROM classified WHERE state='available' AND enough ORDER BY changed DESC,topic LIMIT 1),''),
       coalesce(sum(n),0),count(*) FILTER(WHERE topic<>''),count(*) FILTER(WHERE topic<>'' AND n=1),
       coalesce(max(changed) FILTER(WHERE topic<>'' AND n>=2 AND state<>'interval'),0),
       count(*) FILTER(WHERE state='interval'),count(*) FILTER(WHERE state='single'),
       count(*) FILTER(WHERE state IN ('queued','blocked','available') AND NOT enough),
       count(*) FILTER(WHERE state='queued' AND enough),count(*) FILTER(WHERE state='blocked' AND enough),
       count(*) FILTER(WHERE state='available' AND enough),
       count(*) FILTER(WHERE state='available' AND changed>=2),
       count(*) FILTER(WHERE state='available' AND changed>=4),
       count(*) FILTER(WHERE state='available' AND changed>=6),
       count(*) FILTER(WHERE state='available' AND changed>=8)
FROM classified`

// ScheduleConsolidation enqueues exactly one job if Eligible is positive.
// Never publish a selection from a transaction that did not commit.
func (q *Queue) ScheduleConsolidation(ctx context.Context, now time.Time) (ConsolidationEligibility, error) {
	c := q.consolidation
	if c == nil {
		return ConsolidationEligibility{}, errors.New("consolidation disabled")
	}
	s := ConsolidationEligibility{AsOf: ISOTime(now), MinChanged: c.cfg.MinChanged, IntervalSeconds: c.cfg.Interval}
	err := q.learnFence(ctx, func(tx *sql.Tx) error {
		var topic string
		cutoff := now.Add(-time.Duration(c.cfg.Interval * float64(time.Second)))
		err := tx.QueryRowContext(ctx, dueTopic, epoch, epoch, consolidationLast, consolidationKey, ISOTime(cutoff), s.MinChanged).Scan(
			&topic, &s.ActiveMemories, &s.Topics, &s.SingletonTopics, &s.MaxChanged,
			&s.Interval, &s.OneActive, &s.BelowMinimum, &s.AlreadyQueued, &s.Blocked, &s.Eligible,
			&s.EligibleAt.Two, &s.EligibleAt.Four, &s.EligibleAt.Six, &s.EligibleAt.Eight)
		if err != nil || s.Eligible == 0 {
			return err
		}
		return enqueueConsolidation(ctx, tx, consolidationPayload{Topic: topic, Model: c.model}, now)
	}, nil)
	if err != nil {
		return ConsolidationEligibility{}, err
	}
	return s, nil
}

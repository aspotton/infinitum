package store

import (
	"context"
	"strconv"
	"time"
)

type StoreStats struct {
	Total   int            `json:"active_total"`
	ByType  map[string]int `json:"active_by_type"`
	Topics  int            `json:"active_topics"`
	Share   float64        `json:"episodic_share"`
	Created int            `json:"created_7d"`
}

// Statistics are durable counts, including jobs that predate this process
// or belong to a different worker. Minimal read-only snapshots can omit jobs
// and meta. Never include arbitrary job payloads or meta values in status.
func (s *Snapshot) Statistics(ctx context.Context, now time.Time) (StoreStats, map[string]any, int, error) {
	a := StoreStats{ByType: map[string]int{}}
	jobs := map[string]any{"pending": 0, "running": 0, "failed": 0}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return a, nil, 0, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, "SELECT memory_type,count(*) FROM memories WHERE status='active' GROUP BY memory_type")
	if err != nil {
		return a, nil, 0, err
	}
	defer rows.Close()
	for rows.Next() {
		var kind string
		var count int
		if err = rows.Scan(&kind, &count); err != nil {
			return a, nil, 0, err
		}
		a.ByType[kind] = count
		a.Total += count
	}
	if err = rows.Err(); err != nil {
		return a, nil, 0, err
	}
	if a.Total > 0 {
		share := float64(a.ByType["episodic"]) / float64(a.Total)
		a.Share, _ = strconv.ParseFloat(strconv.FormatFloat(share, 'f', 2, 64), 64)
	}
	var hasJobs, hasMeta bool
	err = tx.QueryRowContext(ctx, `SELECT count(DISTINCT topic),count(*) FILTER (WHERE created_at>=?),
        EXISTS(SELECT 1 FROM sqlite_schema WHERE name='jobs'), EXISTS(SELECT 1 FROM sqlite_schema WHERE name='meta')
        FROM memories WHERE status='active'`, ISOTime(now.Add(-7*24*time.Hour))).Scan(&a.Topics, &a.Created, &hasJobs, &hasMeta)
	if err != nil {
		return a, nil, 0, err
	}
	if hasJobs {
		var pending, running, failed int
		err = tx.QueryRowContext(ctx, `SELECT count(*) FILTER (WHERE status='pending'),count(*) FILTER (WHERE status='running'),
          count(*) FILTER (WHERE status='failed') FROM jobs WHERE status IN ('pending','running','failed')`).Scan(&pending, &running, &failed)
		if err != nil {
			return a, nil, 0, err
		}
		jobs["pending"], jobs["running"], jobs["failed"] = pending, running, failed
	}
	var skips int
	if hasMeta {
		err = tx.QueryRowContext(ctx, "SELECT coalesce((SELECT value FROM meta WHERE key='episodic_skips_total'),0)").Scan(&skips)
	}
	return a, jobs, skips, err
}

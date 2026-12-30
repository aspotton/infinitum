package store

import (
	"context"
	"errors"
)

// WalkTopicInventory reads every active row in exact topic order, without
// loading evidence or memory text. Use the scheduler's strict checkpoint
// comparison. A summary may exist even when its refresh is overdue.
func (s *Snapshot) WalkTopicInventory(ctx context.Context, visit func(topic, kind, created string, changed, summary bool) error) (bool, error) {
	if s.recording {
		return false, errors.New("topic audit requires a standalone snapshot")
	}
	var backfill bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM meta
        WHERE key='topic_canonicalization_done' AND value<>'')`).Scan(&backfill)
	if err != nil {
		return false, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT m.topic,m.memory_type,m.created_at,
        m.created_at>coalesce(t.value,?) OR m.updated_at>coalesce(t.value,?),
        coalesce(trim(p.summary)<>'',0)
        FROM memories m LEFT JOIN meta t ON t.key=?||m.topic
        LEFT JOIN topics p ON p.topic=m.topic
        WHERE m.status='active' ORDER BY m.topic`, epoch, epoch, consolidationLast)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var topic, kind, created string
		var changed, summary bool
		if err = rows.Scan(&topic, &kind, &created, &changed, &summary); err != nil {
			return false, err
		}
		if err = visit(topic, kind, created, changed, summary); err != nil {
			return false, err
		}
	}
	return backfill, rows.Err()
}

// TopicSample holds private comparison inputs. Never serialize the raw sample.
type TopicSample struct {
	ID, Created, Topic, Type, Content, Model string
	Vector                                   []float32
	InFrequencyList, Singleton               bool
}

const TopicSampleLimit = 2500

// RecentTopicSample bounds the quadratic part independently of the inventory.
// Select keys first so the sort does not materialize the entire vector store.
// Skip oversized fields rather than considering matching prefixes equal.
func (s *Snapshot) RecentTopicSample(ctx context.Context, limit, promptTopics int) ([]TopicSample, error) {
	if s.recording || limit < 1 || limit > TopicSampleLimit {
		return nil, errors.New("invalid topic audit snapshot or limit")
	}
	rows, err := s.db.QueryContext(ctx, `WITH recent AS MATERIALIZED (
        SELECT id,created_at FROM memories WHERE status='active' AND topic<>''
        ORDER BY created_at DESC,id LIMIT ?
    ), counts AS MATERIALIZED (
        SELECT topic,count(*) AS n FROM memories WHERE status='active' GROUP BY topic
    ), frequent AS (
        SELECT topic FROM counts ORDER BY n DESC,topic LIMIT ?
    ) SELECT r.id,r.created_at,m.topic,m.memory_type,c.n=1,m.topic IN (SELECT topic FROM frequent),
       CASE WHEN length(CAST(m.content AS BLOB))<=4096 THEN m.content ELSE '' END,
       coalesce(e.model,''),coalesce(e.dim,0),
       CASE WHEN e.dim BETWEEN 1 AND 4096 AND length(e.vector)=4*e.dim THEN e.vector END
       FROM recent r JOIN memories m ON m.id=r.id
       JOIN counts c ON c.topic=m.topic
       LEFT JOIN memory_embeddings e ON e.memory_id=m.id
       ORDER BY r.created_at DESC,r.id`, limit, promptTopics)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []TopicSample
	for rows.Next() {
		var row TopicSample
		var dim int
		var raw []byte
		if err = rows.Scan(&row.ID, &row.Created, &row.Topic, &row.Type, &row.Singleton, &row.InFrequencyList, &row.Content, &row.Model, &dim, &raw); err != nil {
			return nil, err
		}
		if len(raw) > 0 && row.Model != "" {
			// A bad or zero vector leaves the lexical comparison available.
			if v, err := decodeVector(raw, dim); err == nil {
				for _, x := range v {
					if x != 0 {
						row.Vector = v
						break
					}
				}
			}
		}
		result = append(result, row)
	}
	return result, rows.Err()
}

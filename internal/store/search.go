package store

import (
	"fmt"
	"math"
	"slices"
	"strings"
)

// Context is already resolved. These hints only affect order, never access.
type Context struct {
	User    string `json:"user_id"`
	Project string `json:"project_id"`
	CWD     string `json:"cwd"`
}

type Candidate struct {
	Memory   Memory
	Evidence float64
	Origins  []Context
}

type Topic struct {
	Name, Summary string
	Count         int
}

func (s *Snapshot) Topics() ([]Topic, error) {
	rows, err := s.db.Query("SELECT topic,summary,memory_count FROM topics ORDER BY updated_at DESC, topic DESC LIMIT 100")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []Topic
	for rows.Next() {
		var t Topic
		if err = rows.Scan(&t.Name, &t.Summary, &t.Count); err != nil {
			return nil, err
		}
		result = append(result, t)
	}
	return result, rows.Err()
}

func (s *Snapshot) ActiveCount() (int, error) {
	var n int
	err := s.db.QueryRow("SELECT count(*) FROM memories WHERE status='active'").Scan(&n)
	return n, err
}

// ActiveEmbeddingDimensions checks coverage without reading any vector bytes.
func (s *Snapshot) ActiveEmbeddingDimensions(model string) (map[int]int, error) {
	rows, err := s.db.Query(`SELECT e.dim,count(*) FROM memory_embeddings e
        JOIN memories m ON m.id=e.memory_id WHERE e.model=? AND m.status='active'
        GROUP BY e.dim`, model)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	dims := map[int]int{}
	for rows.Next() {
		var dim, n int
		if err := rows.Scan(&dim, &n); err != nil {
			return nil, err
		}
		dims[dim] = n
	}
	return dims, rows.Err()
}

// Only active rows can contribute to the retrieval union. Inspect still
// checks every vector in the evidence store, including inactive memories.
func (s *Snapshot) ActiveVectors(model string) (map[string][]float32, error) {
	rows, err := s.db.Query(`SELECT e.memory_id,e.dim,e.vector FROM memory_embeddings e
        JOIN memories m ON m.id=e.memory_id WHERE e.model=? AND m.status='active'`, model)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string][]float32)
	for rows.Next() {
		var id string
		var dim int
		var raw []byte
		if err := rows.Scan(&id, &dim, &raw); err != nil {
			return nil, err
		}
		v, err := decodeVector(raw, dim)
		if err != nil {
			return nil, fmt.Errorf("memory %s: %w", id, err)
		}
		out[id] = v
	}
	return out, rows.Err()
}

func match(terms []string) string {
	var fragments []string
	for _, term := range terms {
		for _, frag := range strings.Fields(strings.ReplaceAll(term, `"`, " ")) {
			fragments = append(fragments, `"`+frag+`"`)
		}
	}
	return strings.Join(fragments, " OR ")
}

func (s *Snapshot) FTSBonus(query string, limit int) (map[string]bool, error) {
	hits := map[string]bool{}
	terms := strings.Fields(strings.ReplaceAll(query, `"`, " "))
	if !s.FTS || len(terms) == 0 {
		return hits, nil
	}
	ids, err := s.strings("SELECT memory_id FROM memories_fts WHERE memories_fts MATCH ? LIMIT ?", match(terms[:min(20, len(terms))]), limit)
	if err != nil {
		return nil, err
	}
	for _, id := range ids {
		hits[id] = true
	}
	return hits, nil
}

// Shortlist implements the four SQL arms of build_retrieval_candidates.
// A saturated arm is different from a valid empty result. In either case
// preserve the distinction for the caller adding the semantic arm.
func (s *Snapshot) Shortlist(terms []string, norm string, limit int, cached *ScanFilters) (map[string]bool, string, error) {
	if !s.FTS {
		return nil, "fts-unavailable", nil
	}
	type arm struct {
		name   string
		sql    string
		params []any
	}
	arms := []arm{}
	if q := match(terms); q != "" {
		arms = append(arms, arm{"fts", `SELECT m.id FROM memories m JOIN memories_fts f ON f.memory_id=m.id
            WHERE memories_fts MATCH ? AND m.status='active' LIMIT ?`, []any{q, limit}})
	}
	arms = append(arms, arm{"authority", `SELECT id FROM memories WHERE status='active'
        AND memory_type IN ('decision','goal') AND importance>=0.85 LIMIT ?`, []any{limit}})
	for _, column := range []string{"content", "topic"} {
		expr := column
		for _, ch := range []int{9, 10, 11, 12, 13, 32} {
			expr = fmt.Sprintf("replace(%s,char(%d),'')", expr, ch)
		}
		arms = append(arms, arm{column + "-length", fmt.Sprintf(`SELECT id FROM memories WHERE status='active'
           AND (length(%s)<=4*length(?) OR length(%s)>8192) LIMIT ?`, expr, column), []any{norm, limit}})
	}
	seen := map[string]bool{}
	for _, a := range arms {
		var ids []string
		var saturated bool
		if cached != nil && a.name != "fts" {
			ids, saturated = cached.match(a.name, norm, limit)
		} else {
			var err error
			ids, err = s.strings(a.sql, a.params...)
			if err != nil {
				return nil, "arm-error", err
			}
			saturated = len(ids) >= limit
		}
		if saturated {
			return nil, "saturated-" + a.name, nil
		}
		for _, id := range ids {
			seen[id] = true
		}
		if len(seen) > limit {
			return nil, "union-exceeds-ceiling", nil
		}
	}
	return seen, "", nil
}

func placeholders(n int) string { return strings.TrimSuffix(strings.Repeat("?,", n), ",") }

// Keep the full-scan ceiling aligned with database.ACTIVE_SCAN_LIMIT.
// parity.edges exercises both the last included row and the first omitted row.
const scanLimit = 50000

// Candidates takes nil for the capped reference scan. An empty non-nil
// shortlist must not accidentally turn into a full table read. The boolean
// reports whether the scan left active rows unread: one probe row past scanLimit
// is fetched and dropped, so completeness needs no second query and the
// trace signal and the scan-cache reuse gate cannot disagree.
func (s *Snapshot) Candidates(ids []string, evidence bool) ([]Candidate, bool, error) {
	var result []Candidate
	truncated := false
	read := func(where string, args ...any) error {
		rows, err := s.db.Query(memorySelect+"WHERE status='active' "+where, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			m, err := scanMemory(rows)
			if err != nil {
				return err
			}
			result = append(result, Candidate{Memory: m})
		}
		return rows.Err()
	}
	if ids == nil {
		if err := read("ORDER BY updated_at DESC,id DESC LIMIT ?", scanLimit+1); err != nil {
			return nil, false, err
		}
		if len(result) > scanLimit {
			result, truncated = result[:scanLimit], true
		}
	} else {
		for batch := range slices.Chunk(ids, 500) {
			args := make([]any, len(batch))
			for i, id := range batch {
				args[i] = id
			}
			if err := read("AND id IN ("+placeholders(len(batch))+")", args...); err != nil {
				return nil, false, err
			}
		}
	}
	for chunk := range slices.Chunk(result, 500) {
		if err := s.loadSignals(chunk, evidence); err != nil {
			return nil, false, err
		}
	}
	return result, truncated, nil
}

func (s *Snapshot) loadSignals(batch []Candidate, evidence bool) error {
	indexed := map[string]*Candidate{}
	args := make([]any, len(batch))
	for i := range batch {
		id := batch[i].Memory.ID
		indexed[id] = &batch[i]
		args[i] = id
	}
	filter := " WHERE memory_id IN (" + placeholders(len(args)) + ") "
	rows, err := s.db.Query(`SELECT memory_id,event_id,coalesce(e.user_id,''),coalesce(e.project_id,''),coalesce(e.cwd,'')
        FROM memory_sources ms JOIN events e ON e.id=ms.event_id`+filter+"ORDER BY event_id", args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, src string
		var origin Context
		if err = rows.Scan(&id, &src, &origin.User, &origin.Project, &origin.CWD); err != nil {
			return err
		}
		c := indexed[id]
		c.Memory.Sources = append(c.Memory.Sources, src)
		if origin != (Context{}) {
			c.Origins = append(c.Origins, origin)
		}
	}
	if err = rows.Err(); err != nil || !evidence {
		return err
	}

	ledger, err := s.db.Query(`SELECT memory_id,SUM(strongest) FROM (
        SELECT memory_id,COALESCE(session_id,id) AS session_key,MAX(evidence_weight) AS strongest
        FROM memory_observations`+filter+`GROUP BY memory_id,session_key) GROUP BY memory_id`, args...)
	if err != nil {
		return err
	}
	defer ledger.Close()
	for ledger.Next() {
		var id string
		var raw float64
		if err = ledger.Scan(&id, &raw); err != nil {
			return err
		}
		indexed[id].Evidence = min(1, math.Log1p(raw)/math.Log1p(8))
	}
	return ledger.Err()
}

// Clone separates returned memory details from the immutable scan cache.
func (m Memory) Clone() Memory {
	m.Sources = slices.Clone(m.Sources)
	m.Metadata = slices.Clone(m.Metadata)
	for _, field := range []**string{&m.Accessed, &m.SupersededBy, &m.From, &m.Until, &m.Observed} {
		if *field != nil {
			value := **field
			*field = &value
		}
	}
	return m
}

type TopicCount struct {
	Topic    string
	Count    int
	Earliest string
}

// TopicCounts matches database.list_topic_counts: the snapshot that feeds
// both the extraction prompt's reusable-topic list and apply-time
// canonicalization, ordered by active count DESC then topic ASC.
func (s *Snapshot) TopicCounts() ([]TopicCount, error) {
	rows, err := s.db.Query("SELECT topic,COUNT(*) AS c,MIN(created_at) FROM memories" +
		" WHERE status='active' GROUP BY topic ORDER BY c DESC, topic ASC")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []TopicCount
	for rows.Next() {
		var t TopicCount
		if err = rows.Scan(&t.Topic, &t.Count, &t.Earliest); err != nil {
			return nil, err
		}
		result = append(result, t)
	}
	return result, rows.Err()
}

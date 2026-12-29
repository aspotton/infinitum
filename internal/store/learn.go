package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
)

// Namespaced ownership record. A learn-eligible job is identified only by
// this meta row, written in the same transaction that stages the reference:
// after Publish rewrites job_type in place, a Go-enrolled row is schema-
// identical to a Python legacy pending row. Ownership is never inferred from
// a timestamp, ID prefix, status or payload shape. Rows are inert after the
// terminal transition, so a rollback to Python leaves them unused; a store
// restored from a pre-learn backup simply under-learns (never double-learns).
const learnEligiblePrefix = "go_learn_eligible|"

// A different enrollment namespace prevents a mode switch from silently
// widening the permissions of already queued interactions.
const evolveEligiblePrefix = "go_evolve_eligible|"

const insertEligible = `INSERT INTO meta(key,value) VALUES(?, '1')
    ON CONFLICT(key) DO UPDATE SET value='1'`

const (
	insertMemory = `INSERT INTO memories(id,memory_type,topic,content,status,importance,confidence,
        observation_count,created_at,updated_at,last_accessed_at,superseded_by,metadata_json,
        valid_from,valid_until,observed_at) VALUES(?,?,?,?,'active',?,?,?,?,?,NULL,NULL,?,?,?,?)`
	insertMemorySource = "INSERT OR IGNORE INTO memory_sources(memory_id,event_id) VALUES(?,?)"
	insertObservation  = `INSERT OR IGNORE INTO memory_observations(id,memory_id,observed_at,session_id,
        evidence_type,evidence_weight,confidence,fingerprint,metadata_json)
        VALUES(?,?,?,?,?,?,?,?,?)`
	insertObservationSource = "INSERT OR IGNORE INTO memory_observation_sources(observation_id,event_id) VALUES(?,?)"
	insertEmbedding         = `INSERT INTO memory_embeddings(memory_id,model,dim,vector,updated_at)
        VALUES(?,?,?,?,?) ON CONFLICT(memory_id) DO UPDATE SET model=excluded.model,dim=excluded.dim,
        vector=excluded.vector,updated_at=excluded.updated_at`
	deleteFTSMemory = "DELETE FROM memories_fts WHERE memory_id=?"
	insertFTSMemory = "INSERT INTO memories_fts(memory_id,content,topic) VALUES(?,?,?)"
	selectObserved  = "SELECT MIN(created_at) FROM events WHERE id IN (%s)"
	setMetaCount    = `INSERT INTO meta(key,value) VALUES(?, '1') ON CONFLICT(key) DO UPDATE SET value=CAST(value AS INTEGER)+1`

	// The claim mirrors the Python worker (pending or expired-lease running,
	// run_after always binds now, the cutoff binds locked_at only) but adds
	// the eligibility join. Lease U4: timeout+60s keeps takeover latency only;
	// correctness comes from the fenced commit, where a taken-over worker's
	// whole transaction rolls back.
	claimLearnSQL = `UPDATE jobs SET status='running', attempts=attempts+1, locked_at=?
        WHERE id=(SELECT j.id FROM jobs j WHERE j.job_type='learn_interaction' AND j.run_after<=?
        AND (j.status='pending' OR (j.status='running' AND j.locked_at<?))
        AND EXISTS(SELECT 1 FROM meta m WHERE m.key=?||j.id)
        ORDER BY j.created_at,j.rowid LIMIT 1)
        RETURNING id, payload_json, attempts, locked_at, (SELECT value FROM meta WHERE key=?||jobs.id)`

	learnDoneSQL = `UPDATE jobs SET status='done', locked_at=NULL, last_error=NULL
        WHERE id=? AND job_type='learn_interaction' AND status='running' AND locked_at=?`
	learnFailRetrySQL = `UPDATE jobs SET status='pending', locked_at=NULL, last_error=?, run_after=?
        WHERE id=? AND job_type='learn_interaction' AND status='running' AND locked_at=?`
	learnFailSQL = `UPDATE jobs SET status='failed', locked_at=NULL, last_error=?
        WHERE id=? AND job_type='learn_interaction' AND status='running' AND locked_at=?`
	requeueLearnSQL = `UPDATE jobs SET status='pending', locked_at=NULL,
        last_error='interrupted mid-flight; requeued after restart'
        WHERE job_type='learn_interaction' AND status='running'
        AND EXISTS(SELECT 1 FROM meta m WHERE m.key=?||jobs.id)`
	countEligiblePending = `SELECT count(*) FROM jobs j WHERE j.job_type='learn_interaction'
        AND j.status='pending' AND EXISTS(SELECT 1 FROM meta m WHERE m.key=?||j.id)`
)

// learnProbeStatements are EXPLAIN-resolved before the first learning
// mutation. Every target column and foreign key must exist without a probe
// write, mirroring the checkWriter pattern used for recording tables.
var learnProbeStatements = []string{
	claimLearnSQL, insertEligible, insertMemory, insertMemorySource, insertObservation,
	insertObservationSource, insertEmbedding, setMetaCount, learnDoneSQL,
	learnFailRetrySQL, learnFailSQL, requeueLearnSQL, countEligiblePending,
}

// checkLearner validates every table the creation write set touches, with no
// triggers, and resolves the fixed statements without writing.
func checkLearner(db *sql.DB, fts bool) error {
	var triggers int
	if err := db.QueryRow(`SELECT count(*) FROM sqlite_schema WHERE type='trigger' AND lower(tbl_name) IN
        ('meta','memories','memory_sources','memory_observations','memory_observation_sources','memory_embeddings')`).Scan(&triggers); err != nil {
		return err
	}
	if triggers != 0 {
		return errors.New("unexpected triggers on learning tables")
	}
	for _, stmt := range learnProbeStatements {
		rows, err := db.Query("EXPLAIN "+stmt, make([]any, strings.Count(stmt, "?"))...)
		if err != nil {
			return fmt.Errorf("incompatible learning schema: %w", err)
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}
	if fts {
		for _, stmt := range []string{deleteFTSMemory, insertFTSMemory} {
			rows, err := db.Query("EXPLAIN "+stmt, make([]any, strings.Count(stmt, "?"))...)
			if err != nil {
				return fmt.Errorf("incompatible learning FTS schema: %w", err)
			}
			if err := rows.Close(); err != nil {
				return err
			}
		}
	}
	return nil
}

// OpenQueueLearn keeps the preparation queue contract and adds the learning
// phase: writer validation for the creation tables plus a requeue limited to
// Go-eligible interrupted learn claims. Foreign pending or running Python
// rows stay byte-identical; the copied backlog is never drained.
//
// Every read-only validation for the selected mode - jobs-table checks and
// the full creation-schema probe - completes before the first recovery
// mutation, and both requeues commit as one transaction: a store that this
// mode must refuse is left exactly as found (PR #69 defect 7).
func (s *Snapshot) OpenQueueLearn(ctx context.Context) (q *Queue, recovered, learnRecovered int64, err error) {
	return s.openLearning(ctx, learnEligiblePrefix, nil, nil)
}

func (s *Snapshot) OpenQueueEvolution(ctx context.Context) (*Queue, int64, int64, error) {
	return s.openLearning(ctx, evolveEligiblePrefix, nil, nil)
}

func (s *Snapshot) openLearning(ctx context.Context, prefix string, summaries *summaryQueue, consolidation *consolidationQueue) (q *Queue, recovered, learnRecovered int64, err error) {
	if err = s.checkJobs(ctx); err != nil {
		return nil, 0, 0, err
	}
	if err = checkLearner(s.db, s.FTS); err != nil {
		return nil, 0, 0, err
	}
	if prefix == evolveEligiblePrefix {
		if err = checkEvolution(ctx, s.db); err != nil {
			return nil, 0, 0, err
		}
	}
	q = &Queue{store: s, eligibility: prefix, summaries: summaries, consolidation: consolidation}
	if recovered, learnRecovered, err = q.recoverQueued(ctx, true); err != nil {
		return nil, 0, 0, err
	}
	return q, recovered, learnRecovered, nil
}

// ClaimLearn returns an eligible due job or nil. It is one statement, so
// competing workers cannot both win, and it never touches ineligible rows.
// The lease (U4) affects only takeover latency: the fenced commit transaction
// makes a late worker's writes roll back entirely.
func (q *Queue) ClaimLearn(ctx context.Context, now time.Time, lease time.Duration, ready func() bool) (*Claim, error) {
	conn, err := q.store.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	if !ready() {
		return nil, nil
	}
	stamp := ISOTime(now)
	var c Claim
	err = conn.QueryRowContext(ctx, claimLearnSQL, stamp, stamp, ISOTime(now.Add(-lease)), q.eligibility, q.eligibility).
		Scan(&c.ID, &c.Payload, &c.Attempts, &c.locked, &c.EnrolledRequest)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &c, nil
}

func (q *Queue) learnFence(ctx context.Context, exec, done func(*sql.Tx) error) error {
	tx, err := q.store.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, step := range []func(*sql.Tx) error{exec, done} {
		if step != nil {
			if err := step(tx); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

// CommitGuard reports whether one pending insert row conflicts with the
// committed corpus as it stands inside the commit transaction. The learning
// worker passes the same content duplicate rules the decide-time guards used
// (type/topic compatible-match plus the episodic retention arm); revalidation
// only ever runs after the corpus generation advanced since the decision
// (PR #69 defect 2). Model and embedding HTTP never happen inside this
// transaction - the guard is pure SQL reads over rows ConflictingActive
// already loaded.
type CommitGuard func(ctx context.Context, tx *sql.Tx, row MemoryRow) (bool, error)

// ConflictingActive loads the active rows a commit-time duplicate decision
// must consider: same-topic rows of the candidate's type, plus every active
// episodic row (regardless of topic) when the candidate itself is episodic,
// because the retention-window arm is topic-agnostic.
func ConflictingActive(ctx context.Context, tx *sql.Tx, kind, topic string) ([]Memory, error) {
	query := memorySelect + "WHERE status='active' AND (topic=? AND memory_type=?"
	args := []any{topic, kind}
	if kind == "episodic" {
		query += " OR memory_type='episodic'"
	}
	rows, err := tx.QueryContext(ctx, query+")", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Memory
	for rows.Next() {
		m, err := scanMemory(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// CommitLearn applies the whole accepted creation write-set plus the terminal
// done transition in one transaction fenced on the live claim. A taken-over
// worker's transaction rolls back entirely (ErrLostClaim), so a retry can
// never observe half-committed memories or an inflated evidence chain.
//
// decided is the corpus generation the learner made its duplicate decisions
// against and guard re-runs those rules against fresh state, inside this
// transaction, for every pending row whenever the generation advanced since
// then - per-job fences alone protect one job from takeover, not two jobs
// from racing into the same insert (PR #69 defect 2). Skipped rows produce
// zero rows in every table because the decision precedes any insert. It
// returns the counts of memory rows committed and skipped.
func (q *Queue) CommitLearn(ctx context.Context, c *Claim, rows []MemoryRow, decided uint64, guard CommitGuard, now time.Time) (int, int, error) {
	stamp := ISOTime(now)
	accepted := rows
	skipped := 0
	err := q.learnFence(ctx, func(tx *sql.Tx) error {
		// The claim fence first: a taken-over worker never even reads the
		// corpus under a stale lock.
		if err := fenceRows(ctx, tx, learnDoneSQL, c.ID, c.locked); err != nil {
			return err
		}
		if guard != nil && decided != q.store.generation.Load() {
			keep := make([]MemoryRow, 0, len(rows))
			for _, row := range rows {
				dup, err := guard(ctx, tx, row)
				if err != nil {
					return err
				}
				if dup {
					skipped++
					continue
				}
				keep = append(keep, row)
			}
			accepted = keep
		}
		for _, row := range accepted {
			if _, err := createMemoryTx(ctx, tx, q.store, row, stamp); err != nil {
				return err
			}
		}
		// The corpus generation moves inside the transaction, before the
		// commit is visible: a reader can never see committed rows under an
		// unbumped counter. An empty or fully-skipped write-set is not a
		// corpus mutation and leaves the counter (and every warm pin) alone,
		// which is what keeps a no-write turn from looking like a mutation.
		if len(accepted) > 0 {
			q.store.generation.Add(1)
		}
		return nil
	}, nil)
	committed := 0
	if err == nil {
		committed = len(accepted)
	} else {
		skipped = 0
	}
	return committed, skipped, err
}

// LearnDone ends a job that produced no writes without leaving it pending:
// Python's claim_job has no job_type filter and would re-extract it.
func (q *Queue) LearnDone(ctx context.Context, c *Claim) error {
	return q.learnFence(ctx, nil, func(tx *sql.Tx) error {
		return fenceRows(ctx, tx, learnDoneSQL, c.ID, c.locked)
	})
}

// LearnFail accepts a fixed reason only, never content or provider data.
// A zero retry time is terminal; otherwise the row returns to Python-claimable
// shape with the same backoff ceiling the preparation phase uses.
func (q *Queue) LearnFail(ctx context.Context, c *Claim, reason string, retry time.Time) error {
	return q.learnFence(ctx, nil, func(tx *sql.Tx) error {
		if retry.IsZero() {
			return fenceRows(ctx, tx, learnFailSQL, reason, c.ID, c.locked)
		}
		return fenceRows(ctx, tx, learnFailRetrySQL, reason, ISOTime(retry), c.ID, c.locked)
	})
}

func fenceRows(ctx context.Context, tx *sql.Tx, stmt string, args ...any) error {
	result, err := tx.ExecContext(ctx, stmt, args...)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrLostClaim
	}
	return nil
}

func (q *Queue) CountEligible(ctx context.Context) (int, error) {
	var n int
	err := q.store.db.QueryRowContext(ctx, countEligiblePending, q.eligibility).Scan(&n)
	return n, err
}

// IncrementMeta mirrors database.increment_meta_value for shared diagnostics.
func (q *Queue) IncrementMeta(ctx context.Context, key string) error {
	_, err := q.store.db.ExecContext(ctx, setMetaCount, key)
	return err
}

// EventsByIDs loads recorded event rows in full, codec-transparent form by
// id. The durable payload of a possibly restored store is untrusted input,
// and these are the authoritative rows the shared evidence projection reads
// for its comparison (PR #69 defect 3, second review finding 3). Missing
// ids simply do not appear; the caller owns the comparison.
func (s *Snapshot) EventsByIDs(ctx context.Context, ids []string) ([]Event, error) {
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	return s.eventsBy(ctx, fmt.Sprintf(`WHERE id IN (%s)`, placeholders(len(args))), args...)
}

// RequestReceived loads the request.received events recorded for one
// request. A well-formed turn has exactly one; the caller owns the
// fail-closed rule on zero or many. It is the same authoritative row
// prepare reads the payload model and origin context from, found by
// request id because the learn payload deliberately never cites it.
func (s *Snapshot) RequestReceived(ctx context.Context, request string) ([]Event, error) {
	return s.eventsBy(ctx, `WHERE request_id=? AND event_type='request.received'`, request)
}

func (s *Snapshot) eventsBy(ctx context.Context, where string, args ...any) ([]Event, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, session_id, user_id, project_id, cwd, request_id,
		event_type, role, content, metadata_json, created_at, content_blob, content_blob IS NOT NULL
		FROM events `+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Event
	for rows.Next() {
		var e Event
		var blob []byte
		var meta string
		var compressed bool
		if err := rows.Scan(&e.ID, &e.SessionID, &e.UserID, &e.ProjectID, &e.CWD, &e.RequestID,
			&e.Type, &e.Role, &e.Content, &meta, &e.CreatedAt, &blob, &compressed); err != nil {
			return nil, err
		}
		e.Metadata = json.RawMessage(meta)
		if compressed {
			if len(blob) == 0 {
				return nil, fmt.Errorf("empty event blob for %s", e.ID)
			}
			if e.Content, err = DecodeEvent(e.Content, blob); err != nil {
				return nil, err
			}
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// RequestEvidence reads the requests row session and the terminal event id
// recorded for a request. exists is false when no requests row carries it.
func (s *Snapshot) RequestEvidence(ctx context.Context, request string) (session, terminal string, exists bool, err error) {
	var end *string
	err = s.db.QueryRowContext(ctx, `SELECT r.session_id,
		(SELECT e.id FROM events e WHERE e.request_id=r.id ORDER BY e.rowid DESC LIMIT 1)
		FROM requests r WHERE r.id=?`, request).Scan(&session, &end)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", false, nil
	}
	if err != nil {
		return "", "", false, err
	}
	if end != nil {
		terminal = *end
	}
	return session, terminal, true, nil
}

// MemoryRow is one accepted candidate in its final, validated, persisted
// shape. Vector is nil when embeddings are disabled, unavailable or invalid;
// the memory then stays lexical. A malformed vector never recreates a row.
type MemoryRow struct {
	Type, Topic, Content   string
	Meta                   string
	Importance, Confidence float64
	From, Until, Observed  *string
	Sources                []string
	Session                *string
	Vector                 []float32
	VectorModel            string
}

// observationFingerprint matches database._observation_fingerprint: the same
// memory, evidence kind and exact source-event set can never be recorded
// twice. It embeds the minted memory id, which is why replay convergence is
// provided by the fenced commit transaction, not by this key.
func observationFingerprint(memoryID, kind string, sourceIDs []string) string {
	ids := slices.Clone(sourceIDs)
	slices.Sort(ids)
	payload := memoryID + "|" + kind + "|" + strings.Join(ids, "|")
	return fmt.Sprintf("%x", sha256.Sum256([]byte(payload)))
}

func jsonValid(data string) bool { return json.Valid([]byte(data)) }

func newID(prefix string) (string, error) {
	var key [16]byte
	if _, err := rand.Read(key[:]); err != nil {
		return "", err
	}
	return prefix + "_" + hex.EncodeToString(key[:]), nil
}

func createMemoryTx(ctx context.Context, tx *sql.Tx, s *Snapshot, row MemoryRow, stamp string) (string, error) {
	return createWithEvidence(ctx, tx, s, row, stamp, "user_assertion")
}

func createWithEvidence(ctx context.Context, tx *sql.Tx, s *Snapshot, row MemoryRow, stamp, kind string) (string, error) {
	if !jsonValid(row.Meta) {
		return "", errors.New("invalid memory metadata")
	}
	memoryID, err := newID("mem")
	if err != nil {
		return "", err
	}
	observed := row.Observed
	if observed == nil && len(row.Sources) > 0 {
		args := make([]any, len(row.Sources))
		for i, id := range row.Sources {
			args[i] = id
		}
		var value *string
		query := fmt.Sprintf(selectObserved, placeholders(len(args)))
		if err := tx.QueryRowContext(ctx, query, args...).Scan(&value); err != nil {
			return "", err
		}
		observed = value
	}
	if _, err := tx.ExecContext(ctx, insertMemory, memoryID, row.Type, row.Topic, row.Content,
		row.Importance, row.Confidence, 1, stamp, stamp, row.Meta, row.From, row.Until, observed); err != nil {
		return "", err
	}
	inserted, err := recordObservation(ctx, tx, memoryID, row, stamp, row.Confidence, kind, 1)
	if err != nil {
		return "", err
	}
	if !inserted {
		return "", errors.New("initial observation missing")
	}
	if err := refreshIndex(ctx, tx, s, memoryID, row, stamp); err != nil {
		return "", err
	}
	return memoryID, nil
}

// A fingerprint identifies one assertion regardless of source ordering,
// job ID or retry count. Reinforcement records the pre-merge confidence.
func recordEvidence(ctx context.Context, tx *sql.Tx, memoryID string, row MemoryRow, stamp string, confidence float64) (bool, error) {
	return recordObservation(ctx, tx, memoryID, row, stamp, confidence, "user_assertion", 1)
}

func recordObservation(ctx context.Context, tx *sql.Tx, memoryID string, row MemoryRow, stamp string, confidence float64, kind string, weight float64) (bool, error) {
	observationID, err := newID("obs")
	if err != nil {
		return false, err
	}
	fingerprint := observationFingerprint(memoryID, kind, row.Sources)
	res, err := tx.ExecContext(ctx, insertObservation, observationID, memoryID, stamp, row.Session, kind, weight,
		confidence, fingerprint, `{}`)
	if err != nil {
		return false, err
	}
	wrote, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	if wrote == 1 {
		for _, id := range row.Sources {
			if _, err := tx.ExecContext(ctx, insertObservationSource, observationID, id); err != nil {
				return false, err
			}
		}
	}
	for _, id := range row.Sources {
		if _, err := tx.ExecContext(ctx, insertMemorySource, memoryID, id); err != nil {
			return false, err
		}
	}
	return wrote == 1, nil
}

func refreshIndex(ctx context.Context, tx *sql.Tx, s *Snapshot, memoryID string, row MemoryRow, stamp string) error {
	if s.FTS {
		if _, err := tx.ExecContext(ctx, deleteFTSMemory, memoryID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, insertFTSMemory, memoryID, row.Content, row.Topic); err != nil {
			return err
		}
	}
	return writeEmbedding(ctx, tx, memoryID, row.VectorModel, row.Vector, stamp)
}

func writeEmbedding(ctx context.Context, tx *sql.Tx, memoryID, model string, vector []float32, stamp string) error {
	if len(vector) > 0 {
		raw := make([]byte, 0, len(vector)*4)
		for _, x := range vector {
			if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
				return ErrInvalidEmbedding
			}
			var bits [4]byte
			binary.LittleEndian.PutUint32(bits[:], math.Float32bits(x))
			raw = append(raw, bits[:]...)
		}
		if _, err := tx.ExecContext(ctx, insertEmbedding, memoryID, model, len(vector), raw, stamp); err != nil {
			return err
		}
	}
	return nil
}

// IncrementLearnerMeta mirrors database.increment_meta_value for shared
// diagnostics. It writes only an integer counter; never user content.
func (s *Snapshot) IncrementLearnerMeta(ctx context.Context, key string) error {
	_, err := s.db.ExecContext(ctx, setMetaCount, key)
	return err
}

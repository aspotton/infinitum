package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

// HandoffPolicy is independent of serve flags. A normal migration, restart,
// or a check with the zero policy never authorizes ownership changes.
type HandoffPolicy struct {
	Summaries     bool
	Consolidation bool
	Model         string
}

func (p HandoffPolicy) validate() error {
	if p.Model != strings.TrimSpace(p.Model) || (p.Summaries || p.Consolidation) != (p.Model != "") {
		return errors.New("use --model NAME together with --adopt-summaries or --adopt-consolidation")
	}
	return nil
}

const (
	handoffKey        = "go_handoff_job|"
	summaryType       = "refresh_topic_summary"
	consolidationType = "consolidate_topic"
)

// Job counts partition nonterminal jobs. Selected is a subset of Eligible.
// Terminal failures remain available for separate historical review.
type HandoffCounts struct {
	Go       int `json:"go_owned"`
	Drain    int `json:"drain_with_owner"`
	Eligible int `json:"eligible"`
	Selected int `json:"selected"`
	Review   int `json:"review"`
	Failed   int `json:"failed"`
}

// Only fixed labels and aggregate counts leave the command. The digest is
// a stale-plan guard, not a credential or proof of source authenticity.
type HandoffPlan struct {
	Interactions struct {
		PrepareOnly int `json:"prepare_only"`
		Create      int `json:"learn_new"`
		Evolve      int `json:"learn_evolve"`
	} `json:"go_interactions"`
	ByType        map[string]*HandoffCounts `json:"by_type"`
	Reasons       map[string]int            `json:"reasons"`
	Running       int                       `json:"running"`
	Future        int                       `json:"pending_future"`
	Selected      int                       `json:"selected_jobs"`
	Unresolved    int                       `json:"unresolved_jobs"`
	Dirty         int                       `json:"dirty_updates"`
	SelectedDirty int                       `json:"selected_updates"`
	Unassigned    int                       `json:"unassigned_updates"`
	PlanID        string                    `json:"plan_id"`
}

type handoffJob struct {
	ID, Kind, Status, Raw, Created, Due              string
	Attempts                                         int64
	Locked, LastError                                sql.NullString
	New, Evolve, Summary, Consolidation, Done, Audit sql.NullString
}

type handoffTopic struct {
	summary, consolidation int
	updates, tagged        int
	conflict               bool
	active                 int
}

type adoption struct {
	id, kind, raw, topic, model string
	updates                     int
}

type handoff struct {
	HandoffPlan
	selected []adoption
}

// Read only the live queue. Neither payloads nor provider errors are
// returned to the caller. Count terminal rows without loading their bodies.
const handoffJobs = `SELECT j.id,j.job_type,j.status,j.payload_json,j.created_at,j.run_after,
 j.attempts,j.locked_at,j.last_error,n.value,e.value,s.value,c.value,d.value,a.value
 FROM prior.jobs j
 LEFT JOIN prior.meta n ON n.key=?||j.id
 LEFT JOIN prior.meta e ON e.key=?||j.id
 LEFT JOIN prior.meta s ON s.key=?||j.id
 LEFT JOIN prior.meta c ON c.key=?||j.id
 LEFT JOIN prior.meta d ON d.key=?||j.id
 LEFT JOIN prior.meta a ON a.key=?||j.id
 WHERE j.status NOT IN ('done','failed','prepare_failed') ORDER BY j.rowid`

func (h *handoff) counts(kind string) *HandoffCounts {
	if c := h.ByType[kind]; c != nil {
		return c
	}
	return h.ByType["other"]
}

// Decode only the two-string payload produced by Python's initial topic
// scheduler. Reject duplicate or extra fields, including continuations and
// revision-bearing Go payloads that have lost their ownership marker.
func pythonTopic(raw string) (topic, model string, ok bool) {
	if !utf8.ValidString(raw) || !json.Valid([]byte(raw)) {
		return
	}
	d := json.NewDecoder(strings.NewReader(raw))
	if tok, err := d.Token(); err != nil || tok != json.Delim('{') {
		return
	}
	for d.More() {
		key, err := d.Token()
		if err != nil {
			return
		}
		var value string
		if d.Decode(&value) != nil || strings.TrimSpace(value) == "" || strings.ContainsRune(value, 0) {
			return
		}
		switch key {
		case "topic":
			if topic != "" {
				return
			}
			topic = value
		case "model":
			if model != "" {
				return
			}
			model = value
		default:
			return
		}
	}
	return topic, model, topic != "" && model != ""
}

func canonicalJobTime(stamp string) bool {
	t, err := time.Parse(time.RFC3339Nano, stamp)
	return err == nil && ISOTime(t) == stamp
}

func (j handoffJob) ownership() (owned, conflict bool) {
	n := 0
	for _, v := range []sql.NullString{j.New, j.Evolve, j.Summary, j.Consolidation} {
		if v.Valid {
			n++
		}
	}
	if n > 1 || j.Done.Valid {
		return false, true
	}
	switch j.Kind {
	case "go_prepare_interaction":
		owned = (j.Status == "staged" || j.Status == "preparing") && (n == 0 || j.New.String == "1" || j.Evolve.String != "")
		return owned && !j.Audit.Valid, !owned || j.Audit.Valid
	case "learn_interaction":
		var v struct {
			Request string `json:"request_id"`
		}
		owned = j.New.String == "1" || (j.Evolve.String != "" && json.Unmarshal([]byte(j.Raw), &v) == nil && v.Request == j.Evolve.String)
	case summaryType:
		var v summaryPayload
		owned = j.Summary.Valid && j.Summary.String == j.Raw && json.Unmarshal([]byte(j.Raw), &v) == nil &&
			v.Topic != "" && v.Revision != "" && (v.Model != "" || v.Local)
	case consolidationType:
		var v consolidationPayload
		owned = j.Consolidation.Valid && j.Consolidation.String == j.Raw && json.Unmarshal([]byte(j.Raw), &v) == nil && v.Topic != "" && v.Model != ""
	}
	return owned, !owned && (n != 0 || j.Audit.Valid)
}

func (h *handoff) classify(j handoffJob, p HandoffPolicy, topics map[string]*handoffTopic, ambiguous map[string]bool, now time.Time) {
	c := h.counts(j.Kind)
	review := func(reason string) { c.Review++; h.Unresolved++; h.Reasons[reason]++ }
	drain := func(reason string) { c.Drain++; h.Unresolved++; h.Reasons[reason]++ }
	if j.Status == "running" {
		h.Running++
	}
	if due, err := time.Parse(time.RFC3339Nano, j.Due); err == nil && j.Status == "pending" && now.Before(due) {
		h.Future++
	}
	if j.ID == "" || c == h.ByType["other"] || (j.Kind != "go_prepare_interaction" && j.Status != "pending" && j.Status != "running") {
		review("unknown_job_or_state")
		return
	}
	if owned, conflict := j.ownership(); conflict {
		review("conflicting_enrollment")
		return
	} else if owned {
		c.Go++
		switch {
		case j.New.Valid:
			h.Interactions.Create++
		case j.Evolve.Valid:
			h.Interactions.Evolve++
		case j.Kind == "go_prepare_interaction":
			h.Interactions.PrepareOnly++
		case j.Kind == summaryType:
			// A matching delta tag alone cannot prove the worker still
			// exists. Require one valid enrollment for the same topic.
			var v summaryPayload
			if json.Unmarshal([]byte(j.Raw), &v) == nil {
				if t := topics[v.Topic]; t != nil && t.summary == 1 && !ambiguous[summaryType] {
					h.Unassigned -= t.tagged
				}
			}
		}
		return
	}
	if j.Kind == "learn_interaction" {
		drain("unenrolled_interaction")
		return
	}
	if j.Status != "pending" || j.Locked.Valid || j.Attempts != 0 || j.LastError.Valid {
		drain("running_or_attempted")
		return
	}
	topic, model, ok := pythonTopic(j.Raw)
	t := topics[topic]
	if !ok || !canonicalJobTime(j.Created) || !canonicalJobTime(j.Due) {
		review("unsupported_payload_or_time")
		return
	}
	if t == nil || ambiguous[j.Kind] || (j.Kind == summaryType && t.summary != 1) || (j.Kind == consolidationType && t.consolidation != 1) {
		review("ambiguous_topic_owner")
		return
	}
	summary := j.Kind == summaryType
	if summary && (t.updates == 0 || t.tagged != 0 || t.conflict) {
		review("missing_or_conflicting_updates")
		return
	}
	if !summary && t.active < 2 {
		drain("insufficient_active_memories")
		return
	}
	selected := summary && p.Summaries || !summary && p.Consolidation
	if selected && model != p.Model {
		drain("model_mismatch")
		return
	}
	c.Eligible++
	if !selected {
		h.Unresolved++
		return
	}
	a := adoption{id: j.ID, kind: j.Kind, raw: j.Raw, topic: topic, model: model}
	if summary {
		a.updates = t.updates
		h.SelectedDirty += t.updates
	}
	h.selected = append(h.selected, a)
	c.Selected++
	h.Selected++
}

// CheckHandoff inventories the current schema through a read-only SQLite
// attachment. A closed current-schema backup and a stopped recorder both work.
func CheckHandoff(ctx context.Context, source string, p HandoffPolicy) (HandoffPlan, error) {
	h, err := readHandoff(ctx, source, p)
	return h.HandoffPlan, err
}

func readHandoff(ctx context.Context, source string, p HandoffPolicy) (handoff, error) {
	var h handoff
	if err := p.validate(); err != nil {
		return h, err
	}
	_, err := checkMigration(ctx, source, func(tx *sql.Tx, plan MigrationPlan) error {
		if len(plan.AddColumns)+len(plan.CreateTables) > 0 {
			return errors.New("handoff requires a current schema, run migrate on a new copy first")
		}
		h.ByType = map[string]*HandoffCounts{"learn_interaction": {}, summaryType: {}, consolidationType: {}, "go_prepare_interaction": {}, "other": {}}
		h.Reasons = map[string]int{}
		digest := sha256.New()
		enc := json.NewEncoder(digest)
		if err := enc.Encode([]any{"infinitum-handoff-v1", p, plan}); err != nil {
			return err
		}
		topics, ambiguous, err := h.topicState(ctx, tx, enc)
		if err != nil {
			return err
		}
		rows, err := tx.QueryContext(ctx, `SELECT job_type,count(*) FROM prior.jobs WHERE status IN ('failed','prepare_failed') GROUP BY job_type`)
		if err != nil {
			return err
		}
		for rows.Next() {
			var k string
			var n int
			if err = rows.Scan(&k, &n); err != nil {
				rows.Close()
				return err
			}
			h.counts(k).Failed += n
		}
		if err = rows.Err(); err != nil {
			return err
		}
		rows, err = tx.QueryContext(ctx, handoffJobs, learnEligiblePrefix, evolveEligiblePrefix, summaryJob, consolidationKey, summaryDone, handoffKey)
		if err != nil {
			return err
		}
		defer rows.Close()
		now := time.Now()
		for rows.Next() {
			var j handoffJob
			if err = rows.Scan(&j.ID, &j.Kind, &j.Status, &j.Raw, &j.Created, &j.Due, &j.Attempts, &j.Locked, &j.LastError, &j.New, &j.Evolve, &j.Summary, &j.Consolidation, &j.Done, &j.Audit); err != nil {
				return errors.New("invalid job fields in handoff queue")
			}
			if err = enc.Encode(j); err != nil {
				return err
			}
			h.classify(j, p, topics, ambiguous, now)
		}
		if err = rows.Err(); err != nil {
			return err
		}
		h.Unassigned -= h.SelectedDirty
		h.PlanID = fmt.Sprintf("%x", digest.Sum(nil))
		return nil
	})
	if err != nil {
		return handoff{}, err
	}
	return h, nil
}

// Match the scheduler's JSON topic lookup. A malformed active job with no
// reliable target makes ownership ambiguous for that job type. Include dirty
// revisions and consolidation checkpoints in the reviewed queue identity.
func (h *handoff) topicState(ctx context.Context, tx *sql.Tx, enc *json.Encoder) (map[string]*handoffTopic, map[string]bool, error) {
	topics := map[string]*handoffTopic{}
	get := func(topic string) *handoffTopic {
		if topics[topic] == nil {
			topics[topic] = &handoffTopic{}
		}
		return topics[topic]
	}
	ambiguous := map[string]bool{}
	rows, err := tx.QueryContext(ctx, `SELECT job_type,
		CASE WHEN json_valid(payload_json) AND typeof(payload_json)='text' THEN
		 CASE WHEN json_type(payload_json,'$.topic')='text'
		      AND (SELECT count(*) FROM json_each(payload_json) WHERE lower(key)='topic')=1
		      THEN json_extract(payload_json,'$.topic') END END
		FROM prior.jobs WHERE job_type IN ('refresh_topic_summary','consolidate_topic')
		AND status IN ('pending','running')`)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var k string
		var name sql.NullString
		if err = rows.Scan(&k, &name); err != nil {
			return nil, nil, err
		}
		if name.String == "" {
			ambiguous[k] = true
			continue
		}
		t := get(name.String)
		if k == summaryType {
			t.summary++
		} else {
			t.consolidation++
		}
	}
	if err = rows.Err(); err != nil {
		return nil, nil, err
	}
	rows, err = tx.QueryContext(ctx, `SELECT u.topic,u.memory_id,u.created_at,m.topic,d.value,
		count(*) OVER (PARTITION BY u.memory_id)
		FROM prior.topic_updates u JOIN prior.memories m ON m.id=u.memory_id
		LEFT JOIN prior.meta d ON d.key=?||u.memory_id ORDER BY u.rowid`, summaryDirty)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var topic, id, stamp, current string
		var marker sql.NullString
		var copies int
		if err = rows.Scan(&topic, &id, &stamp, &current, &marker, &copies); err != nil {
			return nil, nil, err
		}
		if err = enc.Encode([]any{topic, id, stamp, current, marker, copies}); err != nil {
			return nil, nil, err
		}
		t := get(topic)
		t.updates++
		h.Dirty++
		valid := topic == current && copies == 1 && id != "" && canonicalJobTime(stamp)
		if !valid || marker.Valid && marker.String != stamp {
			t.conflict = true
		}
		h.Unassigned++
		if valid && marker.Valid && marker.String == stamp {
			t.tagged++
		}
	}
	if err = rows.Err(); err != nil {
		return nil, nil, err
	}
	rows, err = tx.QueryContext(ctx, `SELECT m.topic,count(*),max(m.updated_at),c.value
		FROM prior.memories m LEFT JOIN prior.meta c ON c.key=?||m.topic
		WHERE m.status='active' GROUP BY m.topic ORDER BY m.topic`, consolidationLast)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var name, stamp string
		var n int
		var checkpoint sql.NullString
		if err = rows.Scan(&name, &n, &stamp, &checkpoint); err != nil {
			return nil, nil, err
		}
		if t := topics[name]; t != nil && t.consolidation > 0 {
			t.active = n
			if err = enc.Encode([]any{name, n, stamp, checkpoint}); err != nil {
				return nil, nil, err
			}
		}
	}
	return topics, ambiguous, rows.Err()
}

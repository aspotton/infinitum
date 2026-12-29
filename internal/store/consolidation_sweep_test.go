package store

import (
	"testing"
	"time"
)

func TestConsolidationEligibility(t *testing.T) {
	c := consolidationConfig()
	c.Learning.Consolidation.MinChanged = 4
	q := consolidationStore(t, c)
	sweep := func() ConsolidationEligibility {
		t.Helper()
		s, err := q.ScheduleConsolidation(t.Context(), evoClock)
		if err != nil {
			t.Fatal(err)
		}
		if s.Topics != s.Interval+s.OneActive+s.BelowMinimum+s.AlreadyQueued+s.Blocked+s.Eligible || s.Eligible != s.EligibleAt.Four {
			t.Fatalf("inconsistent counts: %+v", s)
		}
		return s
	}
	if got := sweep(); got.Topics != 0 || got.ActiveMemories != 0 || got.MaxChanged != 0 || got.AsOf != ISOTime(evoClock) {
		t.Fatal(got)
	}
	pageSeed(t, q, "", "no-name")
	pageSeed(t, q, "single", "one", "archived")
	lifecycleSQL(t, q, "UPDATE memories SET status='archived' WHERE id='archived'")
	pageSeed(t, q, "cooldown", "recent")
	lifecycleSQL(t, q, putMeta, consolidationLast+"cooldown", ISOTime(evoClock.Add(-time.Hour)))
	pageSeed(t, q, "cutoff", "c1", "c2", "c3", "c4")
	cutoff := ISOTime(evoClock.Add(-7 * 24 * time.Hour))
	lifecycleSQL(t, q, putMeta, consolidationLast+"cutoff", cutoff)
	lifecycleSQL(t, q, "UPDATE memories SET created_at=?,updated_at=? WHERE id='c1'", cutoff, cutoff)
	pageSeed(t, q, "small-busy", "s1", "s2")
	pageSeed(t, q, "foreign", "a1", "a2", "a3", "a4", "a5", "a6", "a7", "a8")
	pageSeed(t, q, "owned", "b1", "b2", "b3", "b4")
	pageSeed(t, q, "first", "d1", "d2", "d3", "d4", "d5", "d6")
	pageSeed(t, q, "next", "e1", "e2", "e3", "e4")
	// Multiple jobs cannot inflate counts. A Go enrollment takes precedence
	// for a mixed queue. Even below the configured floor, an existing job
	// excludes its topic from lower-floor projections.
	for id, payload := range map[string]string{
		"p1": `{"topic":"foreign"}`, "p2": `{"topic":"foreign"}`, "p3": `{"topic":"owned"}`,
		"go": `{"topic":"owned"}`, "small": `{"topic":"small-busy"}`,
		"broken": "{", "missing": "{}", "old": `{"topic":"first"}`,
	} {
		lifecycleSQL(t, q, insertConsolidation, id, payload, "past", "past")
	}
	lifecycleSQL(t, q, putMeta, consolidationKey+"go", `{"topic":"owned"}`)
	lifecycleSQL(t, q, "UPDATE jobs SET status='running' WHERE id='p2'")
	lifecycleSQL(t, q, "UPDATE jobs SET status='done' WHERE id='old'")
	s := sweep()
	if s.MinChanged != 4 || s.IntervalSeconds != 604800 || s.ActiveMemories != 31 || s.Topics != 8 ||
		s.SingletonTopics != 2 || s.Interval != 1 || s.OneActive != 1 || s.BelowMinimum != 2 ||
		s.AlreadyQueued != 1 || s.Blocked != 1 || s.Eligible != 2 || s.MaxChanged != 8 ||
		s.EligibleAt.Two != 3 || s.EligibleAt.Six != 1 || s.EligibleAt.Eight != 0 {
		t.Fatalf("%+v", s)
	}
	lifecycleCount(t, q, `jobs WHERE status='pending' AND json_valid(payload_json) AND CASE WHEN json_valid(payload_json) THEN json_extract(payload_json,'$.topic') END='first'`, 1)
	if s = sweep(); s.Eligible != 1 || s.AlreadyQueued != 2 || s.EligibleAt.Six != 0 {
		t.Fatal(s)
	}
	if s = sweep(); s.Eligible != 0 || s.AlreadyQueued != 3 || s.Blocked != 1 {
		t.Fatal(s)
	}
}

func TestConsolidationSweepRollback(t *testing.T) {
	q := consolidationStore(t, consolidationConfig())
	pageSeed(t, q, "due", "m1", "m2")
	lifecycleSQL(t, q, `CREATE TRIGGER reject_enrollment BEFORE INSERT ON meta BEGIN SELECT RAISE(ABORT,'test failure'); END`)
	s, err := q.ScheduleConsolidation(t.Context(), evoClock)
	if err == nil || s != (ConsolidationEligibility{}) {
		t.Fatal(s, err)
	}
	lifecycleCount(t, q, "jobs", 0)
}

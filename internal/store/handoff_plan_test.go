package store

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"os"
	"strings"
	"testing"
)

var bothTopics = HandoffPolicy{Summaries: true, Consolidation: true, Model: "worker"}

const handoffFixture = `
INSERT INTO memories(id,memory_type,topic,content,created_at,updated_at) VALUES
 ('one','fact','private','canary','2025-01-01T00:00:00+00:00','2025-01-02T00:00:00+00:00'),
 ('two','fact','private','second','2025-01-01T00:00:00+00:00','2025-01-02T00:00:00+00:00');
INSERT INTO memories_fts(memory_id,topic,content) SELECT id,topic,content FROM memories;
INSERT INTO topic_updates SELECT topic,id,updated_at FROM memories;
INSERT INTO jobs(id,job_type,payload_json,created_at,run_after) VALUES
 ('s','refresh_topic_summary','{"topic":"private","model":"worker"}','2025-01-01T00:00:00+00:00','2025-01-02T00:00:00+00:00'),
 ('c','consolidate_topic','{"topic":"private","model":"worker"}','2025-01-01T00:00:00+00:00','2025-01-02T00:00:00+00:00');
`

const mixedHandoff = handoffFixture + `
INSERT INTO jobs(id,job_type,status,payload_json,created_at,run_after,locked_at,attempts,last_error) VALUES
 ('learner','learn_interaction','pending','{"user_text":"canary"}','old','old',NULL,0,NULL),
 ('late','learn_interaction','running','{}','old','old','past',2,'sensitive'),
 ('ours','learn_interaction','pending','{}','old','old',NULL,0,NULL),
 ('staged','go_prepare_interaction','staged','{}','old','old',NULL,0,NULL),
 ('future','custom-opaque','pending','{}','old','2900-01-01T00:00:00+00:00',NULL,0,NULL),
 ('failed','refresh_topic_summary','failed','{}','old','old',NULL,3,'sensitive'),
 ('running','consolidate_topic','running','{"topic":"other","model":"worker"}','old','old','old',3,'sensitive'),
 ('done','learn_interaction','done','{}','old','old',NULL,1,NULL);
INSERT INTO meta VALUES('go_learn_eligible|ours','1');
`

func handoffSQL(t *testing.T, db *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := db.Exec(query, args...); err != nil {
		t.Fatal(err)
	}
}

func TestHandoffInventory(t *testing.T) {
	path, _ := migrationSource(t, initialSchema+mixedHandoff)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	check := func(policy HandoffPolicy) HandoffPlan {
		t.Helper()
		p, err := CheckHandoff(t.Context(), path, policy)
		if err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range []string{"private", "sensitive", "custom-opaque", "canary", "worker", "learner"} {
			if strings.Contains(string(data), s) {
				t.Fatalf("report leaks source data: %s", data)
			}
		}
		return p
	}
	p := check(HandoffPolicy{})
	if p.Selected != 0 || p.Unresolved != 6 || p.Dirty != 2 || p.Unassigned != 2 || p.Running != 2 || p.Future != 1 ||
		*p.ByType[summaryType] != (HandoffCounts{Eligible: 1, Failed: 1}) ||
		*p.ByType[consolidationType] != (HandoffCounts{Eligible: 1, Drain: 1}) ||
		*p.ByType["learn_interaction"] != (HandoffCounts{Go: 1, Drain: 2}) ||
		p.ByType["go_prepare_interaction"].Go != 1 || p.ByType["other"].Review != 1 {
		t.Fatalf("%+v", p)
	}
	both := check(bothTopics)
	if both.Selected != 2 || both.SelectedDirty != 2 || both.Unassigned != 0 || both.Unresolved != 4 || both.PlanID == p.PlanID || both.PlanID != check(bothTopics).PlanID {
		t.Fatalf("%+v", both)
	}
	if p := check(HandoffPolicy{Model: "worker", Summaries: true}); p.Selected != 1 || p.ByType[summaryType].Selected != 1 {
		t.Fatal(p)
	}
	if p := check(HandoffPolicy{Model: "other", Consolidation: true}); p.Selected != 0 || p.Reasons["model_mismatch"] != 1 {
		t.Fatal(p)
	}
	if after, err := os.ReadFile(path); err != nil || !bytes.Equal(before, after) {
		t.Fatal("source changed", err)
	}
}

func TestHandoffNeverAdoptsAmbiguousWork(t *testing.T) {
	for _, test := range []struct{ label, sql string }{
		{"attempted", `UPDATE jobs SET attempts=1 WHERE id='s'`},
		{"prior error", `UPDATE jobs SET last_error='old' WHERE id='s'`},
		{"lease", `UPDATE jobs SET locked_at='old' WHERE id='s'`},
		{"interrupted", `UPDATE jobs SET status='running' WHERE id='s'`},
		{"future format", `UPDATE jobs SET run_after='bad' WHERE id='s'`},
		{"dirty conflict", `INSERT INTO meta VALUES('go_summary_dirty|one','stale')`},
		{"lost marker", `INSERT INTO meta VALUES('go_handoff_job|s','{}')`},
		{"duplicate", `INSERT INTO jobs SELECT 's2',job_type,status,payload_json,created_at,run_after,attempts,last_error,locked_at FROM jobs WHERE id='s'`},
		{"ambiguous marker", `INSERT INTO meta VALUES('go_learn_eligible|s','1')`},
		{"missing updates", `DELETE FROM topic_updates`},
		{"moved topic", `UPDATE memories SET topic='other' WHERE id='one'`},
		{"duplicate keys", `UPDATE jobs SET payload_json='{"topic":"private","topic":"private","model":"worker"}' WHERE id='s'`},
		{"Go metadata", `UPDATE jobs SET payload_json='{"topic":"private","model":"worker","go_revision":"r"}' WHERE id='s'`},
		{"continuation", `UPDATE jobs SET payload_json='{"topic":"private","model":"worker","continuation":true}' WHERE id='c'`},
		{"malformed", `UPDATE jobs SET payload_json='{' WHERE id='s'`},
	} {
		t.Run(test.label, func(t *testing.T) {
			path, _ := migrationSource(t, initialSchema+handoffFixture+test.sql)
			p, err := CheckHandoff(t.Context(), path, bothTopics)
			if err != nil || p.Selected > 1 || p.Unresolved == 0 {
				t.Fatalf("%+v %v", p, err)
			}
			if test.label != "continuation" && p.ByType[summaryType].Selected != 0 {
				t.Fatal("unsafe summary selection")
			}
		})
	}
	path, _ := migrationSource(t, oldSchema())
	if _, err := CheckHandoff(t.Context(), path, bothTopics); err == nil {
		t.Fatal("unmigrated store accepted")
	}
}

func TestHandoffReportsOrphanedUpdatesAndModes(t *testing.T) {
	path, db := migrationSource(t, initialSchema+mixedHandoff)
	handoffSQL(t, db, `INSERT INTO meta VALUES('go_summary_dirty|one','2025-01-02T00:00:00+00:00');
	INSERT INTO jobs(id,job_type,payload_json,created_at,run_after)
	VALUES('ev','learn_interaction','{"request_id":"req"}','old','old');
	INSERT INTO meta VALUES('go_evolve_eligible|ev','req');`)
	p, err := CheckHandoff(t.Context(), path, bothTopics)
	if err != nil || p.Unassigned != 2 || p.ByType[summaryType].Selected != 0 || p.Interactions.PrepareOnly != 1 ||
		p.Interactions.Create != 1 || p.Interactions.Evolve != 1 {
		t.Fatal(p, err)
	}
	// SQLite and Python can disagree about duplicate JSON keys. A second
	// pending owner with a hidden target must not unlock the first one.
	handoffSQL(t, db, `DELETE FROM meta WHERE key='go_summary_dirty|one';
	INSERT INTO jobs(id,job_type,payload_json,created_at,run_after)
	VALUES('opaque','refresh_topic_summary','{"topic":"elsewhere","topic":"private","model":"worker"}',
	'2025-01-01T00:00:00+00:00','2025-01-01T00:00:00+00:00')`)
	p, err = CheckHandoff(t.Context(), path, bothTopics)
	if err != nil || p.ByType[summaryType].Selected != 0 || p.Reasons["ambiguous_topic_owner"] != 1 {
		t.Fatal(p, err)
	}
}

package jobs

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/aspotton/infinitum/internal/config"
)

// Hold the clock still between polls. A failed selection or a status read
// must not replace the last committed observation with a new one.
func TestEligibilityPublication(t *testing.T) {
	f := newCreateFixture(t, "")
	cfg := config.Defaults()
	cfg.Learning.Evolve = true
	cfg.Learning.Consolidation.Run = true
	cfg.Learning.Consolidation.Enabled = true
	cfg.Learning.Model = "test-model"
	ctx := t.Context()
	q, _, _, err := f.db.OpenEvolution(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	p := f.pool
	p.consolidation = &consolidationWorker{q: q}
	now := f.now
	p.now = func() time.Time { return now }
	view := func() string {
		t.Helper()
		status, err := p.consolidation.status(ctx)
		if err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(status)
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	poll := func() { p.pollConsolidation(ctx, ctx, time.Minute) }
	if v := view(); !strings.Contains(v, `"eligibility":null`) {
		t.Fatal(v)
	}
	poll()
	empty := view()
	if !strings.Contains(empty, `"topics":0`) || !strings.Contains(empty, `"sweeps":1`) {
		t.Fatal(empty)
	}
	if _, err := f.db.ExecForTest(ctx, `INSERT INTO memories(id,memory_type,topic,content,created_at,updated_at)
		VALUES('m','fact','private-topic','private-content','past','past')`); err != nil {
		t.Fatal(err)
	}
	poll()
	if view() != empty {
		t.Fatal("status or early poll rescanned the corpus")
	}
	now = now.Add(time.Minute)
	poll()
	updated := view()
	if !strings.Contains(updated, `"singleton_topics":1`) || strings.Contains(updated, "private") {
		t.Fatal(updated)
	}
	if _, err := f.db.ExecForTest(ctx, "ALTER TABLE memories RENAME TO unavailable"); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Minute)
	poll()
	if p.storeErrors.Load() != 1 || view() != updated {
		t.Fatal("failed sweep replaced last successful view")
	}
}

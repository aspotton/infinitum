package learn

import (
	"bytes"
	"encoding/json"
	"errors"
	"log"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/aspotton/infinitum/internal/store"
)

// TestDecodeEmbeddingWholeDocument is the second review finding 1 unit
// regression at the single shared choke point: the body must be exactly one
// complete JSON document (whitespace-only surround permitted, trailing
// garbage or a second document is one malformed document), and every
// component must be a finite, float32-representable number. Rejection is
// asserted as an outcome, never as a converted value, because float64 to
// float32 overflow behavior is implementation-defined (research claims
// r1/r2/r5/r8).
func TestDecodeEmbeddingWholeDocument(t *testing.T) {
	for _, tc := range []struct {
		name string
		raw  string
		want int // -1 means the whole body must be rejected
	}{
		{name: "plain", raw: `{"data":[{"embedding":[0.25,0.5]}]}`, want: 2},
		{name: "leading whitespace", raw: " \t\n" + `{"data":[{"embedding":[0.25]}]}`, want: 1},
		{name: "trailing whitespace", raw: `{"data":[{"embedding":[0.25]}]}` + "\r\n ", want: 1},
		{name: "trailing garbage", raw: `{"data":[{"embedding":[0.25]}]} trailing-invalid-json`, want: -1},
		{name: "second document", raw: `{"data":[{"embedding":[0.25]}]}{"data":[]}`, want: -1},
		{name: "float32 overflow", raw: `{"data":[{"embedding":[1e100,1,1,1,1,1,1,1]}]}`, want: -1},
		{name: "negative float32 overflow", raw: `{"data":[{"embedding":[-1e100,0.5]}]}`, want: -1},
		{name: "beyond float64 range", raw: `{"data":[{"embedding":[1e400]}]}`, want: -1},
		{name: "string component", raw: `{"data":[{"embedding":["0.5"]}]}`, want: -1},
		{name: "null component", raw: `{"data":[{"embedding":[null]}]}`, want: -1},
		{name: "object component", raw: `{"data":[{"embedding":[{"a":1}]}]}`, want: -1},
		{name: "empty vector", raw: `{"data":[{"embedding":[]}]}`, want: -1},
		{name: "no data", raw: `{"data":[]}`, want: -1},
		{name: "negative and subnormal", raw: `{"data":[{"embedding":[-0.75,4294967,1e-320]}]}`, want: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vector, err := DecodeEmbedding([]byte(tc.raw))
			if tc.want < 0 {
				if err == nil {
					t.Fatalf("malformed embedding accepted: %v", vector)
				}
				return
			}
			if err != nil || len(vector) != tc.want {
				t.Fatalf("valid embedding rejected: %v %v", vector, err)
			}
			for _, component := range vector {
				if math.IsNaN(float64(component)) || math.IsInf(float64(component), 0) {
					t.Fatalf("non-finite component stored: %v", vector)
				}
			}
		})
	}
	// The valid 1024-dimensional control stays accepted, matching the
	// defect-6 coverage that must not change behavior for valid responses.
	raw := `{"data":[{"embedding":[` + strings.TrimSuffix(strings.Repeat("0.25,", 1024), ",") + `]}]}`
	if vector, err := DecodeEmbedding([]byte(raw)); err != nil || len(vector) != 1024 {
		t.Fatalf("1024-dimensional control: %v %v", vector, err)
	}
}

// TestOverflowEmbeddingStaysLexical proves an overflow vector (valid JSON,
// finite float64, infinite as float32) reaching the learner through the
// embeddings endpoint degrades exactly like the other malformed shapes: one
// usable lexical memory, zero vector, one degradation.
func TestOverflowEmbeddingStaysLexical(t *testing.T) {
	f := newFixture(t, false, func(fx *fixture, s *scripted) {
		fx.cfg.Embeddings.Enabled = true
		fx.cfg.Embeddings.Model = "emb"
		s.chats = []reply{{200, extractionResponse(map[string]any{"content": "durable fact"})}}
		overflow := `{"data":[{"embedding":[1e100,1,1,1,1,1,1,1]}]}`
		s.embeds = []reply{{200, overflow}, {200, overflow}, {200, overflow}}
	})
	res, err := f.learner.Learn(t.Context(), f.payload(t, "q", "answer"))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Writes) != 1 || res.Writes[0].Vector != nil {
		t.Fatalf("overflow vector attached to a memory: %+v", res.Writes)
	}
	if counters := f.learner.Counters(); counters.Degraded != 1 {
		t.Fatalf("counters %+v", counters)
	}
}

// TestSiblingEpisodicCrossTopic is the second review finding 2 unit
// regression: a single extraction returning the identical episodic text
// under two unrelated topic slugs must create one row, in either sibling
// order, and the skip must be counted exactly what the split-across-two-
// turns twin counts on the committed-row arm: one duplicate, one episodic
// skip, one shared meta increment. Two distinct episodes and two distinct
// facts on one topic must still both create.
func TestSiblingEpisodicCrossTopic(t *testing.T) {
	const fact = "The Osprey test service moved its quartz samples to Cerulean on Tuesday."
	const distinct = "The Osprey test service rotates its incident commander weekly."
	episodic := func(topic, content string) map[string]any {
		return map[string]any{"memory_type": "episodic", "topic": topic, "content": content}
	}
	metaCount := func(t *testing.T, f *fixture) string {
		t.Helper()
		var value string
		if err := f.db.QueryRowForTest(t.Context(), "SELECT value FROM meta WHERE key='episodic_skips_total'").Scan(&value); err != nil {
			value = "0"
		}
		return value
	}
	assertSkip := func(t *testing.T, f *fixture) {
		t.Helper()
		counters := f.learner.Counters()
		if counters.Duplicate != 1 || counters.EpisodicSkips != 1 || counters.Created != 0 {
			t.Fatalf("skip counters diverge from the split-turn twin: %+v", counters)
		}
		if got := metaCount(t, f); got != "1" {
			t.Fatalf("shared episodic counter %q", got)
		}
	}
	for _, order := range [][2]string{{"osprey-quartz", "tuesday-relocation"}, {"tuesday-relocation", "osprey-quartz"}} {
		t.Run("single answer "+order[0]+" first", func(t *testing.T) {
			f := newFixture(t, false, func(fx *fixture, s *scripted) {
				s.chats = []reply{{200, extractionResponse(episodic(order[0], fact), episodic(order[1], fact))}}
			})
			res, err := f.learner.Learn(t.Context(), f.payload(t, "q", "answer"))
			if err != nil {
				t.Fatal(err)
			}
			if len(res.Writes) != 1 {
				t.Fatalf("cross-topic siblings both created: %+v", res.Writes)
			}
			assertSkip(t, f)
		})
	}
	t.Run("split-turn twin counts identical", func(t *testing.T) {
		f := newFixture(t, false, func(fx *fixture, s *scripted) {
			seedMemoryAt(t, fx.db, "mem-osprey", "episodic", "osprey-quartz", fact, fx.now)
			s.chats = []reply{{200, extractionResponse(episodic("tuesday-relocation", fact))}}
		})
		res, err := f.learner.Learn(t.Context(), f.payload(t, "q", "answer"))
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Writes) != 0 {
			t.Fatalf("committed cross-topic episodic twin recreated: %+v", res.Writes)
		}
		assertSkip(t, f)
	})
	t.Run("two distinct episodes both create", func(t *testing.T) {
		f := newFixture(t, false, func(fx *fixture, s *scripted) {
			s.chats = []reply{{200, extractionResponse(episodic("osprey-quartz", fact), episodic("osprey-command", distinct))}}
		})
		res, err := f.learner.Learn(t.Context(), f.payload(t, "q", "answer"))
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Writes) != 2 {
			t.Fatalf("distinct episodes collapsed: %+v", res.Writes)
		}
	})
	t.Run("distinct facts same topic both create", func(t *testing.T) {
		f := newFixture(t, false, func(fx *fixture, s *scripted) {
			s.chats = []reply{{200, extractionResponse(episodic("osprey-quartz", fact), episodic("osprey-quartz", distinct))}}
		})
		res, err := f.learner.Learn(t.Context(), f.payload(t, "q", "answer"))
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Writes) != 2 {
			t.Fatalf("same-topic neighbours collapsed: %+v", res.Writes)
		}
	})
}

// TestRecoverySingleFieldMutationsFailClosed is the unit layer of the second
// review finding 3 matrix: replaying an authentic Go-owned payload with one
// drifted field each — project id swap, injected tool results, model swap,
// an appended or substituted request.received source — must reject
// fail-closed before any outbound call, with a fixed content-free reason,
// zero derived rows and zero moved counters, while a clean replay still
// creates exactly one memory over exactly the two message sources.
func TestRecoverySingleFieldMutationsFailClosed(t *testing.T) {
	const marker = "synthetic-unrecorded-field-3381"
	for _, tc := range []struct {
		name   string
		clean  bool
		change func(t *testing.T, m map[string]any)
	}{
		{name: "clean replay", clean: true},
		{name: "project swap", change: func(t *testing.T, m map[string]any) {
			m["request_context"].(map[string]any)["project_id"] = marker
		}},
		{name: "injected tool results", change: func(t *testing.T, m map[string]any) {
			m["tool_results"] = "[look] " + marker
		}},
		{name: "model swap", change: func(t *testing.T, m map[string]any) { m["model"] = marker }},
		{name: "appended archive source", change: func(t *testing.T, m map[string]any) {
			s := m["source_event_ids"].([]any)
			m["source_event_ids"] = append(s, strings.Replace(s[0].(string), "u-", "r-", 1))
		}},
		{name: "assistant substituted with archive", change: func(t *testing.T, m map[string]any) {
			s := m["source_event_ids"].([]any)
			s[1] = strings.Replace(s[0].(string), "u-", "r-", 1)
		}},
		{name: "null context versus recorded empty", change: func(t *testing.T, m map[string]any) {
			// Nullable-versus-empty equivalence: rewriting the recorded
			// empty-string shape as null must stay authentic, not drift.
			m["request_context"].(map[string]any)["user_id"] = nil
		}, clean: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, false, func(fx *fixture, s *scripted) {
				s.chats = []reply{{200, extractionResponse(map[string]any{
					"content": "The Osprey test service files quartz samples in Cerulean.",
					"topic":   "osprey-quartz", "memory_type": "fact",
				})}}
			})
			var m map[string]any
			if err := json.Unmarshal(f.payload(t, "the osprey fact", "understood"), &m); err != nil {
				t.Fatal(err)
			}
			if tc.change != nil {
				tc.change(t, m)
			}
			body, err := json.Marshal(m)
			if err != nil {
				t.Fatal(err)
			}
			logs := bytes.Buffer{}
			before := log.Writer()
			log.SetOutput(&logs)
			res, learnErr := f.learner.Learn(t.Context(), body)
			log.SetOutput(before)
			if strings.Contains(logs.String(), marker) {
				t.Fatalf("marker leaked into logs: %s", logs.String())
			}
			f.srv.mu.Lock()
			calls := len(f.srv.paths)
			f.srv.mu.Unlock()
			if tc.clean {
				if learnErr != nil || len(res.Writes) != 1 {
					t.Fatalf("authentic payload rejected: %v %+v", learnErr, res.Writes)
				}
				if len(res.Writes[0].Sources) != 2 {
					t.Fatalf("clean replay sources: %v", res.Writes[0].Sources)
				}
				return
			}
			if !errors.Is(learnErr, ErrProvenance) {
				t.Fatalf("drifted payload not rejected fail-closed: %v", learnErr)
			}
			if got := learnErr.Error(); got != "learn payload provenance failed" || strings.Contains(got, marker) {
				t.Fatalf("rejection reason not fixed and content-free: %q", got)
			}
			if calls != 0 {
				t.Fatalf("rejected payload made %d outbound calls", calls)
			}
			if counters := f.learner.Counters(); counters != (Counters{}) {
				t.Fatalf("rejection moved counters: %+v", counters)
			}
			var rows int
			if err := f.db.QueryRowForTest(t.Context(), "SELECT count(*) FROM memories").Scan(&rows); err != nil || rows != 0 {
				t.Fatalf("rejection left memory rows behind: %d %v", rows, err)
			}
			// Later valid work still flows on the same process and store.
			if _, err := f.learner.Learn(t.Context(), f.payload(t, "q", "answer")); err != nil {
				t.Fatalf("valid work after rejection: %v", err)
			}
		})
	}
}

// TestFrozenClockPinsLearnerScoring is the second review finding 4 unit
// regression: with a pinned instant and a ten-day half-life, a memory one
// half-life old scores freshness 0.5 through the learner's own search —
// the engine must be constructed from the supplied instant, not from the
// wall clock with a freeze on top. With no instant supplied the engine
// keeps tracking wall time, as the Python learner does.
func TestFrozenClockPinsLearnerScoring(t *testing.T) {
	const content = "Osprey stores the quartz samples in Cerulean."
	t.Run("pinned instant halves at one half-life", func(t *testing.T) {
		f := newFixture(t, false, func(fx *fixture, s *scripted) {
			fx.now = time.Date(2090, 1, 1, 12, 0, 0, 0, time.UTC)
			fx.cfg.Embeddings.Enabled = false
			fx.cfg.Memory.HalfLife = 10
		})
		seedMemoryAt(t, f.db, "mem-old", "fact", "quartz", content, f.now.AddDate(0, 0, -10))
		hits, err := f.learner.search(t.Context(), requestContext{}, content)
		if err != nil || len(hits) != 1 {
			t.Fatal("setup failed", err, len(hits))
		}
		if math.Abs(hits[0].Fresh-0.5) > 1e-9 {
			t.Fatalf("frozen clock, one half-life old: got freshness %v, want 0.5", hits[0].Fresh)
		}
	})
	t.Run("no instant keeps wall time", func(t *testing.T) {
		f := newFixture(t, false, func(fx *fixture, s *scripted) {
			fx.now = time.Time{}
			fx.cfg.Embeddings.Enabled = false
			fx.cfg.Memory.HalfLife = 10
		})
		seedMemoryAt(t, f.db, "mem-now", "fact", "quartz", content, time.Now().UTC())
		hits, err := f.learner.search(t.Context(), requestContext{}, content)
		if err != nil || len(hits) != 1 {
			t.Fatal("setup failed", err, len(hits))
		}
		// A wall-clock engine barely ages a just-written memory; a 2090-pinned
		// one would decay it to zero. The tolerance covers the microseconds
		// between the seed write and the search read.
		if hits[0].Fresh < 0.999 {
			t.Fatalf("wall-clock engine decayed a just-written memory: %v", hits[0].Fresh)
		}
		var rows int
		if err := f.db.QueryRowForTest(t.Context(), "SELECT count(*) FROM memories WHERE id='mem-now'").Scan(&rows); err != nil || rows != 1 {
			t.Fatalf("seed vanished: %d %v", rows, err)
		}
	})
}

// TestProjectionMatchesPreparePayload locks the shared-projection contract:
// the fields ProjectEvidence derives from recorded events are exactly the
// fields the learn payload carries — the same comparison the recovery gate
// runs — so preparation and recovery cannot drift by construction.
func TestProjectionMatchesPreparePayload(t *testing.T) {
	f := newFixture(t, false, nil)
	body := f.payloadWithTools(t, "the osprey question", "quartz moved", "moved to cerulean")
	var p learnPayload
	if json.Unmarshal(body, &p) != nil {
		t.Fatal("payload must parse")
	}
	n := strings.TrimPrefix(p.RequestID, "req-")
	loaded, err := f.db.EventsByIDs(t.Context(), []string{"r-" + n, "u-" + n, "a-" + n})
	if err != nil || len(loaded) != 3 {
		t.Fatal(loaded, err)
	}
	byID := map[string]store.Event{}
	for _, e := range loaded {
		byID[e.ID] = e
	}
	proj, err := ProjectEvidence(p.RequestID, TurnEvidence{
		Received: byID["r-"+n], User: byID["u-"+n], Answer: byID["a-"+n],
	})
	if err != nil {
		t.Fatal(err)
	}
	if p.SessionID != proj.SessionID || p.Model != proj.Model ||
		p.UserText != proj.UserText || p.AssistantText != proj.AssistantText ||
		p.ToolResults != proj.ToolResults || p.context() != proj.Context {
		t.Fatalf("projection drifted from the prepared payload: %+v %+v", p, proj)
	}
}

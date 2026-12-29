# Infinitum Roadmap

This roadmap describes the intended evolution from the current global-memory runtime into the larger AI Runtime & Context Platform design. The goal is to preserve the event-sourced memory core while adding identity, hierarchical scopes, organization directives, document provenance, deep retrieval, distributed storage, and enterprise governance.

## Go optimization backlog

Use this table to pick and track the next optimization. Each ID links to a [work brief](OPTIMIZATIONS.md) with observations, relevant Go code, tests and a decision to make. The first deliverable for each item is evidence. No change to production defaults is implied. [Milestone 11](#go-runtime-milestones) tracks operator validation separately.

| ID and work brief | State | First deliverable | PR or findings |
| --- | --- | --- | --- |
| [OPT-1 Repeated private searches](OPTIMIZATIONS.md#opt-1-repeated-private-searches) | Ready | Separate duplicate searches from useful follow-ups and count upstream rounds. | — |
| [OPT-2 Topic reuse](OPTIMIZATIONS.md#opt-2-topic-reuse) | Ready | Identify missed reuse in the prompt and at apply time using T2. | — |
| [OPT-3 Conflicting facts](OPTIMIZATIONS.md#opt-3-conflicting-facts) | In progress | Check whether the three incorrect reinforcement proposals reach a database commit. | `fix/opt-3-conflicting-facts` · [Decision probe](OPTIMIZATIONS.md#reproduced-learner-decisions) |
| [OPT-4 Retrieval candidates](OPTIMIZATIONS.md#opt-4-retrieval-candidates) | Ready | Explain each fallback and compare ordered hits with an exhaustive search. | — |
| [OPT-5 Large stores](OPTIMIZATIONS.md#opt-5-large-stores) | Ready | Isolate the text cache budget from the full-scan row limit. | — |
| [OPT-6 Cross-topic duplicates](OPTIMIZATIONS.md#opt-6-cross-topic-duplicates) | Waiting | Only if OPT-2 finds missed duplicates and OPT-3 supplies conflict tests, evaluate pairs offline. | — |
| [OPT-7 Retrieval outcomes](OPTIMIZATIONS.md#opt-7-retrieval-outcomes) | Ready | Measure correction and drill-down signals offline before considering ranking changes. | — |

**Start with OPT-3.** The learner proposed reinforcement for opposite facts in isolation. Verify the end-to-end impact first. OPT-1 addresses chat latency and OPT-2 covers topic quality. The other ready investigations can proceed independently. Use the same search fixtures for OPT-4 and OPT-5.

1. Pick one ID. Change its state to **In progress** and put the branch or PR in the last column. Keep status here so the briefs and older design notes cannot drift out of sync.
2. Record the command, baseline, result, controls and decision in the PR or a linked repository note. Remove private data. Link the evidence in the row.
3. Mark **Done** when the decision is documented and any agreed change is verified. A measured decision to leave behavior alone can close an item. If more work remains, name the next experiment or mark **Waiting** with its dependency.

---

## Go runtime milestones

Go is the release runtime. The [binary and configuration guide](GO_STARTUP.md) and [manual release action](RELEASING.md) define the installation and publishing paths. The pinned legacy suite remains a development reference. The table separates implemented code from field validation.

| Milestone | State | Scope and completion check |
| --- | --- | --- |
| 1–3 | Implemented | [Single binary, snapshots, retrieval and HTTP](GO_PORT.md). Compare search, context, streaming and tool behavior with Python. |
| 4 | Implemented | [Chat recording](GO_HTTP.md#record-chat-history). Preserve events, requests and injected memory links. |
| 5 | Implemented | [Background jobs](GO_HTTP.md#prepare-learning-jobs) and [create-only learning](GO_HTTP.md#learn-new-memories). Recover interrupted Go work and verify evidence. |
| 6 | Implemented | [Memory evolution](GO_PORT.md#memory-evolution). Reinforce, refine and supersede with evidence, history and immediate invalidation. |
| 7 | Implemented, opt-in | [Incremental summaries](GO_PORT.md#incremental-topic-summaries). Compare bounded prompts, fallback, recovery and concurrent corrections. Confirm refresh behavior with a local model on a private copy before cutover. |
| 8 | Implemented, opt-in | [Memory lifecycle and maintenance](GO_PORT.md#memory-lifecycle-and-maintenance). Track access, retire weak episodes, backfill vectors, compress legacy events and purge aged Go jobs. Check [trial counters and restart behavior](GO_HTTP.md#run-maintenance) on a private copy before cutover. |
| 9 | Implemented, opt-in | [Topic consolidation](GO_PORT.md#topic-consolidation). Compare proposals, conflict events, evidence, continuation and recovery with Python. Review real model decisions on a [dedicated copy](GO_HTTP.md#consolidate-topics) before cutover. |
| 9a | Implemented | [Live consolidation eligibility](API.md#go-consolidation-diagnostics) and read-only threshold projections. Reproduce the [fragmentation investigation](#topic-fragmentation-and-consolidation) without a live model. |
| 10a | Implemented | [Fresh Go databases](GO_PORT.md#fresh-databases). Verify schema parity, refusal to overwrite, and an evidence round trip through Python. |
| 10b | Implemented | [Copy-only database migration](GO_MIGRATION.md). Check a committed SQLite view, import supported layouts, compare all application rows, backfill evidence and rebuild FTS. [Test](../parity/migration.py) rollback, interruption, rerun, backup and Python reopen. |
| 10c | Implemented | [Queue review and handoff](GO_HANDOFF.md). Leave unselected work with its original owner. |
| 10d | Implemented | [Go management routes](API.md#go-management-routes). All 12 application routes are present. Creation and archive require explicit permission. |
| 10e | Rehearsal implemented | [Writer drill](GO_CUTOVER.md#rehearse-on-a-stopped-copy). Python startup, post-switch writes and Go restart on private copies. Run on a representative stopped store before live use. |
| 10f | Packaging implemented | [Linux, macOS and Windows archives](GO_CUTOVER.md#install), checksums, [container](DOCKER.md#go-image) and release workflow. Exercise published assets on each supported platform. |
| 10g | Implemented, opt-in | [Startup profiles, environment and YAML](GO_STARTUP.md), configuration preview and independent read-only MCP access. Check the [startup fixture](../parity/startup.py) before testing a real client. |
| 10h | Implemented | [Manual release](RELEASING.md) with bump or exact version, dated notes, six native archive checks, SHA-256 manifest, atomic ref push and the Go-only image. Verify the first hosted dispatch and published checksums. |
| 11 | Operator validation pending | Real clients, monitored single-writer switch, rollback rehearsal and an upgrade from a published tag. |

### Production transition

1. **Check the store.** [Drain the owner](GO_HANDOFF.md#drain-the-original-queue), stop it and review the inventory. An observed trial had four failed interaction jobs and two failed refreshes, zero active jobs and no dirty changes. The six failed rows are history. Preserve them and compare later failures with that baseline. A clean inventory needs no adoption. It does not measure response quality.
2. **Verify recovery.** Run [the private drill](GO_CUTOVER.md#rehearse-on-a-stopped-copy). The earlier migration fixture has two memories without observations. Python startup backfills them. If the drill reports an unexpected observation count, inspect `migrate --check`, create a migrated copy and repeat. Never hide unexplained differences by resetting the baseline.
3. **Exercise clients and packaging.** Check the [release run](RELEASING.md), download a matching archive and manifest, and run the [native smoke and client checks](GO_CUTOVER.md#exercise-the-actual-clients). Compare cold and warm retrieval, cancellation and restart behavior.
4. **Switch one writer.** Follow [the cutover and rollback procedure](GO_CUTOVER.md#switch-and-roll-back). Back up the stopped store, verify it, route one client and check retrieval, learning, error counters and recovery before expanding traffic. Test the reverse switch using the latest data and a known Python version.
5. **Maintain the comparison baseline.** Retain the frozen reference, fixtures and cross-runtime tests for regressions. Keep the prior executable and database available for the rollback window.

### MCP client validation

A proxied chat can use private memory functions without a client MCP connection. A direct client needs a separate [Streamable HTTP connection](GO_STARTUP.md#mcp-listener). Both can expose tools with similar names. On a private copy, compare `serve --check` with `/status`, connect the real agent, list tools and retrieve one known active fact. Restrict the server to `search` and verify that lookup disappears and direct calls fail. Exercise a restart and a bad token. Verify no new chat events from standalone tool calls.

If the client discovers duplicate names, check whether it prefixes MCP names and try `--memory-tools=false`. If it fails to connect, inspect its transport, URL, network namespace and authorization header before changing access. A client that requires a persistent GET event stream will need another transport option. Keep external access opt-in. Record the tested client version and results before claiming interoperability.

### Writer rehearsal evidence

A synthetic trial exercised 109,559 events (512 compressed), 34,707 requests, 273,009 injection links, 1,961 active facts with 1,024-dimensional vectors and six historical failures. The [copy-only drill](../parity/cutover.py) passed and the original database file kept its checksum. This trial used a local scripted model, short synthetic content and a subset of the observed compression volume. Use representative private data to measure real recovery time and model quality.

To repeat on a new release, [rehearse an upgrade](GO_CUTOVER.md#rehearse-on-a-stopped-copy) on a stopped store. Contributors can repeat the full cross-runtime rehearsal with [the development checks](GO_PORT.md#management-and-release-checks).

### Go HTTP coverage

| Surface | Behavior | Regression check |
| --- | --- | --- |
| `GET /health`, `GET /status` | Whole-store counts alongside Go worker counters | Compare six historical failures with per-process failures in [admin parity](../parity/admin.py). |
| `GET /v1/models`, `POST /v1/chat/completions` | Proxy, streaming and private tools | [HTTP comparisons](../parity/http_contract.py) and [Go tests](../internal/proxy/service_test.go) exercise headers, cancellation and request controls. |
| `GET /memory/{id}`, `POST /memory/search` | Evidence, search and temporal views | Check a missing ID, manual provenance, scan diagnostics and session invalidation. |
| `GET /request-context` | Local header resolution | Compare aliases, derived project, absent headers, parent session and subsession. |
| `GET /events`, `GET /topics`, `GET /memory` | Cursor pagination on snapshots and recorders | Compare tied positions, Unicode, filtered history, compressed events, invalid input and unchanged rows. |
| `POST /memory`, `DELETE /memory/{id}` | Explicit `--admin-writes` on recorders | Check null-session evidence, embedding failure, FTS, soft archive, [transaction rollback](../internal/store/admin_test.go) and [late summaries](../internal/store/summary_test.go). |

## Topic fragmentation and consolidation

[OPT-2](OPTIMIZATIONS.md#opt-2-topic-reuse) tracks T2 and any justified T3 experiment. [OPT-6](OPTIMIZATIONS.md#opt-6-cross-topic-duplicates) covers the read-only part of T4.

**Why this matters.** A healthy scheduler can do no work indefinitely if related facts keep landing under different names. A low merge count can also be correct if each topic really is distinct. Determine which explanation fits before broadening eligibility. This investigation follows the existing [N1 work](#n1--topic-discipline-canonicalization-at-apply-time-boilerplate-suppression-quality-root-cause) and the [topic-level scheduler](#15-periodic-deep-consolidation-scheduler).

### Evidence and limits

On 2026-12-28 a dedicated copy reported 1,955 active memories with 1,955 active 1,024-dimensional vectors. Two successful sweeps enqueued nothing. A stopped-copy check of `memories.topic` found the following.

| Observation | Result |
| --- | ---: |
| Distinct nonempty topics among active memories | 1,541 |
| Singletons | 1,331 (86.4% of topics) |
| Multiple active memories, too few changes | 210 |
| Excluded by the seven-day interval | 0 |
| Already queued in Go or blocked by an unenrolled job after other checks | 0 |
| Most changes in any multi-memory topic outside the interval | 6 |
| Required changes per topic | 8 |
| Eligible topics | 0 |

The change threshold alone excludes all 210 multi-memory topics. Waiting seven days cannot fix that without more changes. At least one topic clears the numeric requirement at four. An existing job can still block it, because the earlier check counted below-threshold topics before testing for pending work. Use the projections to see how many actually qualify. Lowering the threshold cannot help singletons. Distinct active topic names and rows in `topics` measure different things. The latter contains summaries.

A subsequent live eligibility report at a floor of four recorded 1,961 active memories, all with 1,024-dimensional vectors. The six first-match counts reconcile to 1,545 topics. Nine were inside the interval, 1,334 were singletons and 202 were below the floor. Neither queue check blocked a topic and none qualified. The largest multi-memory change count outside the interval was three. The projection at two was **42 eligible topics**, with zero at four, six and eight. The seven-day audit reported nine passes and one merge while the current process reported zero passes. These counters cover different periods. The corpus and checkpoints changed between observations, so the comparison cannot attribute a merge to the threshold change. Review the merge and retained evidence on a private copy before changing defaults.

The December 8 Python baseline was already 86% singletons. This snapshot cannot establish a Go regression, over-fragmentation, or that two similar names represent the same fact. Separately, one live model test with four synthetic memories in **one** topic merged a duplicate pair, kept both contradictory ports active and preserved source links and audits. That tested the proposal and commit path. It says nothing about whether real duplicates ever meet in the same topic.

### T1. Explain the scheduler on a live trial — implemented

1. Follow [the trial setup](GO_HTTP.md#consolidate-topics) using a dedicated writable copy. After the idle grace, read [eligibility](GO_HTTP.md#explain-an-idle-sweep) twice. A null report means no successful sweep yet. Check `as_of`, `sweeps` and `jobs.store_errors` before interpreting zeros. The exclusive writer blocks external SQLite readers. Stop it before inspecting the file or taking another snapshot.
2. Confirm the six first-match counts sum to `topics`. Compare `eligible_now` to the matching threshold projection if listed. A projection estimates schedulable topics. Cluster count, model calls and merges require separate observations. To try another floor, use separate copies of the **same** starting backup and YAML, changing only `learning.consolidation_min_changed_memories`. Keep the interval fixed. Stop the trial between runs. Reusing a modified copy confounds the comparison with earlier checkpoints and merges.
3. Reproduce without private data from the repository root. The [synthetic fixture](../parity/consolidation.py) uses 1,331 singletons, nine pairs, 200 triples and one group of six. These synthetic sizes match the observed totals. The actual size distribution was unavailable. Python and Go should agree on 210, 1, 1 and 0 eligible topics at floors 2, 4, 6 and 8. At eight there must be no job, model call or exposed topic name.

```sh
make go-build
.venv/bin/python3 -m parity.consolidation --binary build/infinitum
go test ./internal/store ./internal/jobs -run 'Consolidation|Eligibility'
go test ./internal/store -run '^$' -bench '^BenchmarkConsolidationSweep$' -benchmem
```

The benchmark uses 50,000 active rows, 25,000 topics and 3,000 outstanding jobs. It should project 22,000 available topics at two and zero at eight. Compare timing on the same host when changing the query. Keep classification off the request path.

### T2. Measure missed reuse — next quality investigation

- Start with an offline, read-only report on a standalone private backup. Compare both runtimes from the same starting state and scripted proposals. Group active rows by the exact nonempty name, then by type within each name. Separate old rows from newly learned ones and episodic memories from durable facts. Measure singleton share, distribution of sizes and changes, summary coverage and repeated facts split across names. Report aggregate counts by default. Keep any review of names, evidence and content local.
- Trace the extraction prompt and the **actual** apply-time decision. [Go](../internal/learn/learn.go) and [Python](../src/infinitum/learning.py) offer up to `memory.topic_canonicalization_prompt_topics` additional existing topics (default 40). The prompt can omit rare topics even though deterministic matching sees the full active list. Check [Go candidate parsing](../internal/learn/parse.go), `canonicalTopic`, [TopicSlugSimilarity](../internal/recall/text.go), Python `MemoryLearner._canonical_topic` and the [one-time Python backfill](../src/infinitum/runtime.py). Check its completion marker without resetting it. Determine whether the desired name was shown, returned, remapped or missed.
- Extend the [topic-discipline scenario](../benchmarks/scenarios/topic-discipline.yaml) in a separate evaluation fixture while the reference is pinned. Replay paraphrases across sessions, a rare name omitted from a list of 40, unrelated one-off facts, similar project names, date/version siblings, an undated bridge, and contradictory settings. Label expected reuse, distinct subjects, duplicate facts, conflicts and uncertain pairs separately. Measure candidate recall, false joins, retrieval precision and recall, and prompt cost against the current policy. A smaller topic count alone is insufficient.
- Deliver a reproducible command, synthetic fixtures and before/after counts. Report the number of reviewed pairs and unresolved cases. If the sample contains mostly distinct facts, retain the existing grouping and document that conclusion.

### T3. Improve name reuse only where T2 demonstrates misses — proposed

Try a bounded, relevance-ranked set of existing names within the current prompt budget before changing `memory.topic_canonical_floor` (default 0.85). Compare against today's frequency ordering. For spelling variants, evaluate deterministic aliases with a preview of collisions. Preserve the representative order (active count descending, earliest creation, then lexical order), numeric veto, exact memory type on reinforcement and explicit correction behavior. A shared name does not authorize a fact merge.

Keep bulk renames separate from ingestion. For any repair, preview the mapping, compare with Python `Database.rename_topics`, and test FTS, dirty summaries, checkpoints, queued work and cache invalidation. Preserve IDs, raw events, source links and observation fingerprints. A second run should produce no changes. Reject any regression on protected distinct pairs or contradiction retention.

```sh
go test ./internal/recall ./internal/learn -run 'Topic|Canonical'
.venv/bin/python3 -m pytest -q tests/test_topic_slug_similarity.py tests/test_topic_canonicalization.py tests/test_topic_backfill.py tests/test_topic_rename.py
.venv/bin/python3 -m parity.corpus --both-tokenizers
```

### T4. Evaluate cross-topic consolidation — deferred

Start with an offline candidate report only if T2 shows meaningful duplicates across stable, distinct names. Compare bounded same-type lexical neighbors with nearest stored vectors from the same model and dimension. Include missing vectors, similar facts in different projects, opposing port numbers and transitive chains as negative controls. Apply any future hard scope filter before ranking. Today project and user context are soft signals.

Review candidate precision and missed duplicates against T2. Require zero destructive merges on the negative controls. Keep unrelated, contradictory or ambiguous facts active. Any future write path needs separate opt-in, an explicit surviving topic, deterministic checks on both topics after model calls, atomic evidence and audit updates, invalidation for both summaries and retrieval caches, and restart, stale-claim and rollback tests. See [the current guarded commit](../internal/store/consolidation_commit.go). This branch makes no cross-topic writes.

## Progress at a glance

This historical feature checklist records the original product phases. See the [Go milestones](#go-runtime-milestones) for current release status. A checked box means the item is shipped; unchecked headings with checked sub-items are partially complete. Details and caveats live in each section below.

For current optimization work, use the [Go backlog](#go-optimization-backlog). The [earlier work packages](#historical-work-order-after-v060) explain the measurements and decisions behind this checklist.

- [x] **Phase 0 — Global intelligent memory** — shipped by v0.3
  - [x] Event-sourced global memory, hybrid retrieval, bounded context compilation, async learning
  - [x] Request-context provenance and soft affinity (`X-Infinitum-*` headers)
  - [x] Every-interaction learning and incremental topic summaries
  - [x] Learning-output resilience (V0.2.1) and structured-output transport resilience (V0.2.2)
- [ ] **Phase 1 — Evaluation and memory quality loop** — mostly complete
  - [x] 1.1 Golden benchmark corpus, offline runner, pytest corpus gate, live replay
  - [ ] 1.2 Retrieval feedback — injection recording works offline; outcome-signal ingestion deferred
  - [x] 1.3 Temporal truth at minimum depth — validity windows + temporal views (no typed edges; natural-expiry cache caveat)
  - [x] 1.4 First-class evidence ledger — idempotent observations; ranking integration implemented (dormant default)
  - [x] 1.5 Periodic deep consolidation — implemented at topic-level depth — cross-topic/corpus passes deferred
- [ ] **Phase 2 — Progressive and tool-assisted retrieval** — partial
  - [ ] 2.1 Native memory tools — `infinitum_memory_search`/`infinitum_memory_get` shipped; `memory_history`/`event_get` open
  - [x] 2.2 Progressive context — cache-stable injection (v0.2.3) plus tool-loop drill-down with deeper-detail hints
  - [ ] 2.3 Retrieval planning — not started
- [ ] **Phase 3 — User-global and project memory** — not started (`RequestContext` groundwork only)
- [ ] **Phase 4 — Authenticated LiteLLM edge integration** — not started
- [ ] **Phase 5 — Organization, team, and authoritative directives** — not started
- [ ] **Phase 6 — Goal engine** — not started
- [ ] **Phase 7 — Documents, files, and source expansion** — not started
- [ ] **Phase 8 — Headroom context optimization** — not started
- [ ] **Phase 9 — PostgreSQL/pgvector production storage** — not started
- [ ] **Phase 10 — Responses API and protocol adapters** — not started
- [ ] **Phase 11 — Adaptive context compiler optimizer** — not started
- [ ] **Phase 12 — Knowledge relationships without a mandatory graph** — not started
- [ ] **Phase 13 — Enterprise security and governance** — not started
- [ ] **Phase 14 — Admin and inspection UI** — not started
- [ ] **Phase 15 — Long-term event-derived intelligence** — not started

---

## Historical work order after v0.6.0

Work packages N1–N7, ordered by evidence collected 2026-10-09 from the maintainer's daily-driver instance (v0.6.0, one user, three CWD-derived projects, ~480 interactions in a five-hour working window, 42 days of history), refreshed with live-store measurements on 2026-10-17 (v0.6.2, six CWD-derived projects) and 2026-12-08. Rows carry their own measurement date; older rows stay as dated history, not current values.

| Measured | Value |
|---|---|
| Active memories vs topics | 1,971 active memories across 1,549 distinct topics; 86% singleton topics (2026-12-08; was 2,385 across 1,744 topics at 84% on 2026-10-17) |
| Episodic share | episodic is 0.16 of the store (2026-12-08; was 941 actives = 39% on 2026-10-17) |
| Growth | active count ~flat over the last 30 days (2026-12-08; the 2026-10-17 pass measured ≈ 50/day) |
| Reinforcement | 71% of active memories never reinforced (`observation_count = 1`) (2026-12-08; was 84% on 2026-10-17) |
| Evidence ledger | 5,754 `user_assertion`, 2,099 `legacy`, and 26 `agent_observation` observations (2026-12-08); session attribution now live end to end — new evidence rows carry their interaction session and older rows were attributed from source events by a startup pass (N4 prereq) |
| Topic-summary coverage | 133 topic-summary rows against 1,744 topics (summaries require `learning.topic_summary_min_memories = 3`) (2026-10-17) |
| Live retrieval signals | embeddings enabled (the semantic weight is live, vector coverage complete); drill-down tools in real use (468 `memory.tool_call` events); consolidation running but reaching only the ≥3-memory topics (2026-10-17) |
| Consolidation output | 8 memories merged across 5,086 `consolidation.pass` events (changed dist: 2,937 zero-churn, 1,886 one-churn); fixed by the store-quality-loop release — the churn floor now gates the enqueue itself and the checkpoint advances only on executed passes (2026-10-17) |
| Scale headroom | the N2 candidate fast path is live and working (retrieval latency 0.37–1.07s at ~2.4k actives) (2026-10-17) |

N1–N7 describe the original Python work order. Keep the [comparison suite](GO_PORT.md#build-and-test) pinned. For the Go follow-ups to N1, N2 and N5, see [OPT-2, OPT-4, OPT-5 and OPT-7](#go-optimization-backlog).

### N1 — Topic discipline: canonicalization at apply time, boilerplate suppression (quality root cause)

**Status.** Python implements apply-time canonicalization at `memory.topic_canonical_floor`, a bounded existing-topics list in the extraction prompt, similarity checks for implicit supersede and refine routes, and a one-time idempotent startup backfill. The `topic-discipline` corpus scenario is the standing regression gate. The learner skips near-verbatim duplicates of fresh active episodes and periodically retires stale unreinforced episodes. The prompt also discourages session-start boilerplate and housekeeping notices. See [the follow-up investigation](#topic-fragmentation-and-consolidation) for the Go comparison.

**Original problem.** Topic strings were free-form LLM output. The extraction prompt requested a `"short-stable-topic"` without validating the name against existing topics. A historical sample had 1,760 distinct topics for 2,121 active memories. Repeated session-start notices with names like `...-execution-start-2026-09-24` could create a new name per run. Singletons missed the summary threshold, topic scoring had little to match against, and duplicates separated by topic could escape consolidation. The sample suggested several possible improvements.

**Design guidance.**

1. Apply-time canonicalization (deterministic, owns mutation per invariant 2): before `create` in `MemoryLearner._apply`, fuzzy-match the candidate's topic against the existing topic list using the similarity helpers already in `text.py`; at or above a configured floor, remap the candidate onto the existing canonical topic instead of minting a new one.
2. Reuse over invention: include a bounded list of the current top topics (by memory count or churn; a few hundred tokens) in the extraction prompt so the extractor reuses names.
3. Boilerplate suppression: extraction prompt guidance plus the deterministic layer must not learn session-start scaffolding text (repeated template lines with no new content).
4. One-time backfill: a merge pass over the existing topic-slug soup (rename memories onto canonical topics, rebuild affected summaries) that rides the existing consolidation/dirty-topic machinery — renames touch only the `topic` column; memory content, ids, observation chains, and provenance are untouched.

**Invariants.** Deterministic code owns the remap decision; the LLM only proposes. Topic renames never mutate events. Replaying a job converges (no observation inflation).

**Acceptance.** Same-fact paraphrases across sessions land on one topic and reinforce (corpus scenario required, mirroring the issue #34 style); summary coverage on a seeded replay store rises materially above the 15% baseline; a re-run backfill writes zero changes; existing corpus gate stays green.

**Deferred.** Learned topic taxonomy; embedding-clustered topic merging (N1 is lexical-first — the `ponytail:` ceiling: upgrade to embedding clustering if lexical canonicalization measurably falls short).

### N2 — FTS-first retrieval candidate generation

**Status.** Implemented in `feat/n2-fts-first-candidates`. Above `memory.full_scan_threshold` (default 500), retrieval combines FTS5, semantic matches, high-authority memories and two phrase-length filters. A saturated candidate set triggers a full scan. Python and Go score up to 50,000 active memories in that scan. Debug searches report truncation only when rows remain beyond the window.

The Python candidate builder accepts the N7 eligibility predicate through `extra_predicate_sql`. For the Go implementation, follow [OPT-4](OPTIMIZATIONS.md#opt-4-retrieval-candidates) and [OPT-5](OPTIMIZATIONS.md#opt-5-large-stores). ANN indexes and scoped eligibility remain open. See [retrieval behavior](ARCHITECTURE.md#relevance-eligibility) for the conditions that trigger a fallback.

**Original problem.** Earlier versions scored every active memory on each request and silently stopped at 5,000. The following design notes describe the original plan.

**Design guidance.**

1. Immediate stopgap (one line, ship separately if convenient): log a warning when the cap is hit.
2. Real fix: construct the candidate set before scoring — union of FTS5 matches (`fts_memory_ids` already exists), topic-table matches, and embedding nearest neighbors when embeddings are enabled — then score only that union. Under a small-store threshold (or when the union underflows a floor), fall back to today's full scan so small stores behave byte-identically and the corpus gate is unaffected.
3. The eligibility filter must land here: any scope filter (N7) must be a SQL predicate inside candidate construction, never a post-ranking filter (invariants 9–10). Design the candidate-builder seam so N7 drops in without restructuring.

**Invariants.** The relevance gate semantics are unchanged (at least one genuine signal before query-independent terms qualify a memory); ranking weights are unchanged; results must be a superset of today's top-k for stores below the fallback threshold.

**Acceptance.** Zero silent truncation at any store size (warning proves it); corpus gate and temporal-view probes green; a scale test or benchmark shows scoring cost bounded by candidate count, not active count.

**Out of scope.** ANN indexes, pgvector, persistence of candidate sets (Phase 9).

### N3 — Live-instance decision: enable embeddings and drill-down tools (ops, not code)

**Status.** Resolved 2026-10-17 with option (a): the live instance now runs with embeddings enabled (an OpenAI-compatible embedding model on the same hardware, vector coverage complete including superseded rows) and the drill-down tools on and in real use (468 `memory.tool_call` events with genuine queries). Retrieval latency measures 0.37–1.07s at ~2.4k actives via the N2 candidate fast path. The scorer's largest weight (semantic, 0.45 by default) is no longer inert.

**Decision record.** The config-only trial plus evaluation pass called for in option (a) was completed on the live store; the measured outcomes are in the evidence table above and in the CHANGELOG. Option (b) (lexical-only retune) is moot with embeddings live.

**Deferred.** Vector storage beyond float32 blobs; embedding version migration tooling.

### N4 — Evidence features in retrieval ranking (completes 1.4)

**Status.** Implemented. One bounded feature now feeds the shared scorer: per memory, the sum over distinct sessions of that session's strongest `evidence_weight`, normalized as `min(1, log1p(raw) / log1p(8))` Python-side (the SQL stays math-function-free). It enters only the `base_score` numerator and the weight total of `retrieval_weights.evidence` — the relevance gate still reads solely `max(semantic, lexical, topic)`, so evidence reorders gate-passed candidates and never confers eligibility. The prerequisite session-wiring gap found in the live store (every `memory_observations.session_id` was NULL) is fixed: new rows carry their interaction session, and a one-time idempotent startup pass attributes existing rows from their source events; session-less rows count as one episode each via `COALESCE(session_id, observation id)`.

**Measured outcome.** The offline corpus sweep (weights {0, 0.03, 0.06, 0.10, 0.15}, both scan modes) is flat: retrieval P/R stay at 1.000/1.000 across the golden corpus at every weight, because the corpus store is small and its scenarios already saturate exact-match retrieval. So the knob ships **off** (`retrieval_weights.evidence: 0.0`, ledger not even queried) with the negative result recorded here — matching how prior N-items were dispositioned. The feature's ordering, idempotency, gate-integrity, and chunking behavior is locked by focused tests; a live-store A/B (does multi-session corroboration reorder real near-ties?) is the natural follow-up before enabling it, and the ledger is now shaped for exactly that measurement.

**Problem.** The `memory_observations`/`memory_observation_sources` ledger ships, but ranking ignored it (1.4's own text: "retrieval ranking still ignores the evidence features... deferred"). With ~87% singletons, a stale repeated fact and a freshly corrected one ranked on importance/freshness alone.

**Design guidance** (as executed). Bounded feature in `base_score` via `log1p` of the independent-session count, weighted by the stored `evidence_type` authority rather than re-derived; default 0.0 behind the existing weights validation; swept against the corpus offline before enabling. Repetition alone cannot dominate a newer explicit correction: the term is small, saturating, and never an eligibility signal.

**Acceptance.** Met: corpus precision/recall does not regress at weight 0 (byte-identical, zero added queries) nor at any swept weight; replayed evidence never changes scores (fingerprints dedupe, pinned by test); docs/CONFIGURATION.md gained the knob.

**Live-store A/B (measured 2026-12-08, pre-merge, on a consistent snapshot copy of the maintainer's instance; the production store was not modified).** Three results. (1) The session-attribution prerequisite is proven on real data: the startup backfill attributed session provenance to 7,877 of 7,879 observation rows in ~79 ms (the 2 survivors are source-less legacy rows that stay NULL by design), re-runs write zero rows, and no event or memory row is touched. (2) After attribution, the evidence feature is near-constant on the real store: across 1,971 actives the median, p75, and p95 all sit at the single-assertion value (0.32), with 8 distinct values total and a max of 0.95 — the naive pre-attribution spread was inflated by exactly the same-session repetition the per-session MAX exists to collapse. (3) The reason is structural, not a timing artifact: cross-session corroborations are 3.4% of observations (Sep) and 4.5% (Oct) historically — reinforcements happen overwhelmingly within single sessions in real usage. The offline corpus sweep is correspondingly flat by saturation and was reproduced independently; reorder frequency at 0.08 is predicted near-zero by the distribution above. **Disposition:** merge and deploy (dormant, zero behavior change), leave `retrieval_weights.evidence` at `0.0`, and re-run the distribution probe at 30 days or +2,000 observations, whichever comes first, counting memories above the 0.32 plateau. If the tail is still under ~2% at the second checkpoint, retire the ranking term to diagnostics permanently — the ledger's corroboration data remains valuable for display regardless of ranking frequency (see the N6 reframe). Enablement does not depend on deployment timing for data preservation: source-event session attribution is recovered by the startup backfill at first boot of any newer build, so no provenance is lost while an older build is still serving.

### N5 — Retrieval outcome signals v0 (completes 1.2)

Start with [OPT-7](OPTIMIZATIONS.md#opt-7-retrieval-outcomes) to check which signals the Go recorder can support before adding events.

**Problem.** 1.2 is offline-only: `request_memories` records injections, but no outcome signals are ingested, so quality loops run on manual replay alone.

**Design guidance.** v0 emits deterministic outcome events only — no online ranking loop (1.2's own warning against self-reinforcement):

1. Next-turn correction detection: when the next user message lexically contradicts content that was injected into the immediately prior request (compare against the injected set already recorded in `request_memories`), record one event (new `event_type`, e.g. `retrieval.outcome`, with the memory ids and the signal kind).
2. Drill-down outcomes: `memory.tool_call` events already record calls and stripping; classify hit/miss against what was injected.

Consumption stays offline: `benchmarks/` and the eval skill read these events; nothing feeds live ranking until evaluation proves benefit. Cost must stay on the background path, never the foreground response path (invariant 5).

**Acceptance.** Detection fires on a scripted corpus probe (correction-after-injection) and on a negative control (unrelated follow-up) does not; event volume bounded (one per turn pair); replay tool/eval skill report outcome counts.

**Deferred.** Application-facing feedback endpoints (thumbs, task callbacks) — no client exists yet; keep the event schema open for them.

### N6 — `memory_history` and `event_get` tools (completes 2.1)

**Design guidance.** The `TOOL_DEFS`/`build_tool_defs`/name-dispatch `execute` scaffolding in `memory_tools.py` is already generic; add exactly two read-only tools: `memory_history(memory_id)` walks the `superseded_by` chain plus source events and observations (the "why does it believe this" drill path), `event_get(event_id)` returns one raw event through the existing transparent decode path (events are truth — return recorded content as stored, including `request.received` byte-exactness). The hallucination contract is unchanged: any `infinitum_`-prefixed call not exposed this request is rejected server-side; streaming/non-stream loop behavior is untouched. Update the docs/API.md tool contract and the memory-block footer hint (watch the footer literal coupling noted in `compiler.py` — share one constant).

**Acceptance.** Both tools appear only with `memory.tools_enabled`; hallucinated names still rejected; debug reject counter unchanged for them; focused tests on both transport paths (this codebase's streaming loop tests are the template).

**Measured reframe (2026-12-08).** The N4 live-store A/B shifted this package's value calculus: cross-session corroboration is rare in real usage (3–5% of observations), which makes the ledger weak as a continuous ranking signal but ideal as an explanation timeline — the same rows are exactly what `memory_history` renders ("seen in session X on date D as a user assertion; reinforced across three sessions; superseded by M' after an explicit correction"). With session attribution now in place, this tool became the ledger's highest-value consumer: its usefulness does not depend on corroboration frequency at all. The implementation surface is small and fully reuses shipped parts: one `TOOL_DEFS`/`TOOL_NAMES` entry and one `execute` branch per tool, `list_observations` (already returns per-session evidence type/weight plus source event ids), the `superseded_by` walk via `get_memory`, `_cap_payload` rendering, and the existing transparent event decode for `event_get` — plus the standing footer-constant housekeeping note. Trust surface is unchanged from `memory_get` (raw content into model context at the same tier); hallucination handling is the existing `infinitum_`-prefix contract with no new branches.

### N7 — Phase 3-lite: hard PROJECT vs GLOBAL eligibility (plan deliberately)

**Why now.** The three live projects already contaminate each other's context (cross-scope interference is N1-adjacent but survives topic fixes), and the `subtle-supersession` corpus canary in this file's Phase 0 section is the standing expectation this retires. Full Phase 3 (USER/SESSION/AGENT scopes, promotion, trusted identity) stays deferred — but the minimal two-scope boundary is small, and it must be built into N2's candidate construction, which is why N2 precedes it.

**Design guidance.**

1. Additive column `memories.scope` (`'global'|'project'`, existing rows migrate to `'global'`) plus `project_key` resolved through the existing `RequestContextResolver`.
2. Learner-side classification stays deterministic: a candidate whose source events all share one resolved project AND matches an existing project-scoped topic/type may be project-scoped; everything else defaults global. Promotion project→global requires evidence across distinct projects.
3. Retrieval: eligible set = `GLOBAL ∪ PROJECT(current)` as a SQL filter **before** semantic ranking (invariants 9–10). Supersession/refine eligibility gated to the same boundary: one request never silently rewrites another scope's derived state.
4. Identity remains untrusted headers — this is a scoping-hygiene boundary, not security (invariant 9; Phase 4 supplies real identity). Say exactly that in docs.

**Acceptance.** The `subtle-supersession` shared-store probe passes unmodified (the canary retires); cross-project replay probes show project A's memories absent from project B's candidate set (eligibility-before-ranking, proven by test); an old database opens and migrates in place with zero behavior change until `scope` is written; all existing tests green with the default-everything migration.

**Out of scope.** Authentication, signed identity, USER/SESSION scopes, promotion machinery beyond the two-scope rule, any UI.

### Housekeeping bundle (fold into any PR touching these files)

- The roadmap progress header carries an evidence date (v0.6.0, 2026-10-09), not a maintained version stamp; AGENTS.md no longer duplicates the version number at all — `__version__` in `src/infinitum/__init__.py` is the only source, per the AGENTS.md versioning rules.
- Memory-block footer literal is coupled across three sites (`compiler.py` ×2, `routes/openai.py`) with no test tying them — extract one shared constant.
- Keep the pinned corpus checks separate from end-user installation.
- Thin coverage: `upstream.py` (2 tests), retrieval-limit behavior (2 tests), `tokenizer.py` (none).
- Optional: a single `GET /status` diagnostics endpoint consolidating health + queue/topic/store stats for operator visibility (a previously approved plan for it never landed).

---

## Phase 0 — V0.2.0 global intelligent memory

**Status:** implemented in this project.

Core properties:

- OpenAI-compatible `POST /v1/chat/completions` proxy;
- transparent streaming and unknown-field passthrough;
- configurable OpenAI-compatible upstream;
- immutable event history;
- derived memory objects;
- fact/decision/preference/goal/procedure/lesson/episodic types;
- active/superseded/contested/archived lifecycle;
- provenance from memory to source event IDs;
- reinforcement instead of duplicate creation;
- deterministic validation around LLM-proposed memory changes;
- optional OpenAI-compatible embeddings;
- hybrid retrieval;
- multi-resolution topic summaries;
- debounced incremental topic-summary maintenance from changed-memory deltas;
- token-aware context compiler;
- durable background learning jobs;
- request-to-memory audit records;
- OpenCode-compatible user/project/CWD request-context capture and provenance, including `x-opencode-directory`;
- OpenCode-compatible session-header capture (`x-opencode-session`, `x-session-id`, `x-session-affinity`);
- deterministic project-key derivation from CWD when no explicit project ID is present;
- soft same-user/project/CWD retrieval affinity while the namespace remains global;
- optional canonical context forwarding to a downstream Headroom proxy;
- SQLite-only deployment.

The success test is continuity across independent conversations plus correct handling of changed facts.

### Request-context groundwork implemented in V0.2.0

V0.2.0 intentionally implements the **provenance and ranking half** of future scoped memory before implementing authorization. Incoming requests can resolve:

```python
RequestContext(
    user_id="example-user",
    project_id="infinitum",
    cwd="/home/example/infinitum",
)
```

These values are persisted on requests/events, included in learning jobs, and used to softly boost globally relevant memories whose source events share the same context. This provides immediate usefulness in OpenCode while preserving the simple global-memory model.

What V0.2.0 deliberately does **not** do:

- assign an ownership scope to a memory;
- prevent one user/project from retrieving another user's/project's memory;
- trust client headers as authenticated identity;
- create project-specific topic summaries;
- promote/demote memory between global/user/project scopes.

Phase 3 should reuse this `RequestContext` and provenance data but change retrieval from soft affinity to hard **eligible-scope construction before similarity search**. Phase 4 should replace client-trusted user identity with a trusted/signed edge identity.

Known evaluation impact until Phase 3 scoping lands: the `subtle-supersession` corpus probe (`must_include: "DynamoDB tables"`) fails when the ten benchmark scenarios share a single store, because `temporal-supersession-history` explicitly corrects the same session-store topic afterwards. That is cross-scope interference by design, not a learner defect, and it is the concrete test expectation that scoped retrieval is expected to retire.

### Memory processing cadence: every / incremental / periodic

The memory runtime should deliberately operate on three different timescales rather than repeatedly feeding an ever-growing memory corpus back into an LLM. This is a core design principle for future versions.

```mermaid
flowchart TD
    T[New interaction] --> E[EVERY: extract durable memory]
    E --> D[Create / reinforce / supersede]
    D --> Q[(Dirty topic deltas)]
    Q --> I[INCREMENTAL: coalesced summary update]
    I --> S[(Current topic summaries)]
    D --> P[PERIODIC: deep consolidation scheduler]
    S --> P
    P --> C[Canonical memories / conflict state / rebuilt derived views]
```

**Every interaction — implemented:** after a completed model interaction, retrieve only a small set of nearby memories and make one bounded extraction call. The LLM proposes durable facts/decisions/preferences/goals/procedures/lessons/episodes; deterministic code owns create/reinforce/supersede mutations. This is optimized for low latency and immediate continuity.

**Incremental — implemented in V0.1.2+:** memory changes mark their topic dirty. Dirty memory IDs persist independently from the job queue. Related changes are debounced/coalesced; after a quiet period (or after a configurable change threshold), a background call updates the **existing** topic summary from: (1) the current summary, (2) a bounded batch of changed records, and (3) a small current-topic context sample. The entire topic is not resent on every turn. Initial summary creation uses a bounded bootstrap sample. Dirty revisions are cleared only after a successful update, and a memory that changes again while the summary call is running remains dirty for a follow-up.

**Periodic — future deep maintenance:** on a much slower cadence, inspect larger topic clusters or the broader memory corpus. This is where expensive operations belong: global duplicate detection, canonicalization, temporal/conflict reconciliation, cross-topic relationships, stale-memory review, summary rebuilding, embedding/index migrations, and quality repair. Periodic work should be triggerable by time, corpus growth, topic churn, or evaluation signals, and must remain fully reconstructable from immutable events. It should never sit on the foreground request path.

The intended cost model is therefore:

```text
per user turn:        small bounded extraction
per burst/topic:      small bounded delta summary update
occasionally:         larger asynchronous consolidation
```

This makes memory cost grow with **new information and meaningful change**, rather than with total historical memory size.

---

## V0.2.2 structured-output transport resilience

The global-memory runtime now treats OpenAI-compatible `message.content` and schema-shaped tool/function arguments as two possible transports for the same bounded memory-extraction result. This addresses local model deployments where an automatic tool parser can convert the model's requested JSON into `finish_reason="tool_calls"` even when Infinitum did not advertise tools. The acceptance rule is intentionally narrow: only arguments matching the Infinitum memory schema are consumed; arbitrary tool calls are ignored.

Future structured-learning stages should preserve this principle: distinguish the **semantic result contract** from the provider/model's **wire representation**. Prefer explicit structured-output mechanisms when a backend supports them reliably, but keep provider-neutral parsing/fallbacks and never allow output-transport quirks to bypass deterministic mutation, provenance, scope, or validation rules.

For deployments with aggressive tool parsing, `learning.extra_body.tool_choice: none` is the preferred prevention knob, while parser recovery remains a resilience layer rather than the primary protocol.

## V0.2.1 learning-output resilience

The current global-memory runtime now treats model-generated summaries as an optimization rather than a single point of failure. Empty final output from a reasoning-capable learning model falls back to bounded active canonical memories, and deployment-specific background controls can be supplied through `learning.extra_body`. This principle should carry into periodic consolidation: expensive LLM maintenance must be restartable and optional, while canonical detailed memory and immutable evidence remain usable without it.

## Phase 1 — Evaluation and memory quality loop

Before adding tenancy, improve and measure the core memory behavior.

### 1.1 Golden memory benchmark

**Status: implemented.** The reproducible corpus and deterministic offline runner live in [`benchmarks/`](../benchmarks/README.md): golden scenario YAML files, a scripted-extraction runner, precision/recall + token-cost metrics, a pytest corpus gate, and a live-replay command against a running instance.

Create a reproducible evaluation corpus of conversation sequences containing:

- durable facts;
- temporary facts that should not become memory;
- repeated confirmations;
- explicit corrections;
- subtle supersession;
- unrelated distractors;
- long gaps between relevant turns;
- user preferences;
- goals;
- procedures;
- tool-result-derived facts.

Each scenario should declare expected:

- memories created;
- memories ignored;
- memories reinforced;
- memories superseded;
- memories retrieved for later prompts;
- memories that must not be retrieved.

Track precision/recall separately for extraction and retrieval. Also track context token cost and added latency.

### 1.2 Retrieval feedback

**Status: implemented as offline analysis.** The `request_memories` table records which memory was injected into each request, and the benchmark harness consumes that recorded state for offline evaluation. Feedback ingestion (the outcome signals listed below) is deferred: no client exists today to post such signals, so there is nothing to ingest yet.

The `request_memories` table already records which memory was injected. Extend request outcomes with signals such as:

- user correction on the next turn;
- explicit thumbs-up/down from an application;
- task success/failure callbacks;
- whether an answer references facts only found in selected memory;
- repeated retrieval with no observed usefulness.

Use these signals first for offline evaluation. Do not immediately create a self-reinforcing online ranking loop.

### 1.3 Better temporal truth

**Status: implemented at minimum depth.** Memories gained nullable `valid_from`/`valid_until`/`observed_at` columns; supersession now closes the superseded memory's `valid_until` at the moment of supersession (history closes without being rewritten); and retrieval plus `POST /memory/search` expose temporal views (`current`, `all`, `as_of`). No typed `supersedes`/`contradicts` edges were added; supersession chains are traversed via the existing `superseded_by` link. Known limitation: natural expiry (a `valid_until` date passing with no row write) never bumps `updated_at`, so session-pinned context blocks stay cached until the next memory write. Update: the `current` view now demotes naturally-expired facts (score × `EXPIRED_FACTOR = 0.70`, applied after the relevance gates) rather than hiding them, and the context compiler compiles its injected block with the `current` view while the learner and drill-down tools keep using `all`.

Add structured temporal metadata:

```text
valid_from
valid_until
observed_at
supersedes
contradicts
```

The consolidator should reason explicitly about current state versus historical state. Queries such as "what do we use now?" and "what did we use before PostgreSQL?" can then choose different views.

### 1.4 First-class observation/evidence records

**Status: implemented.** The `memory_observations` and `memory_observation_sources` tables exist with idempotent UNIQUE fingerprints, so retried or replayed evidence writes zero duplicate rows; every create and reinforcement records an observation, memories pre-dating the tables were backfilled with weight-0.5 `legacy` rows, and `observation_count` is now a derived cache that is never recomputed. Retrieval ranking now consumes one bounded feature built from these rows — a per-session MAX evidence weight, summed over distinct sessions and log-scaled — through `retrieval_weights.evidence` (default `0.0`, dormant; sweep and disposition under N4 above), so the ranking integration is complete while the enablement decision stays evidence-gated.

V0.2.0 retains the V0.1.3 improvements that make the existing integer `observation_count` safer by deduplicating retries and by merging more semantically equivalent observations. The longer-term model should make the evidence itself first-class rather than encoding all support in a counter and a flat source-event list.

Add normalized tables such as:

```text
memory_observations
-------------------
id
memory_id
observed_at
session_id
evidence_type
evidence_weight
confidence
fingerprint UNIQUE
metadata_json

memory_observation_sources
--------------------------
observation_id
event_id
```

Suggested `evidence_type` values include:

```text
user_assertion
tool_verified
document_source
assistant_inference
agent_observation
manual_admin
```

The purpose is to separate several concepts that should not collapse into one number:

- **observation count:** how many distinct observations supported the memory;
- **independent evidence count:** how many materially independent sources/episodes support it;
- **evidence weight:** source quality/authority, not repetition frequency;
- **confidence:** how confidently the canonical memory represents the evidence;
- **importance:** how useful the memory is likely to be;
- **current status:** active/superseded/contested/archived.

A repeated assistant paraphrase of its own prior statement should carry little or no new evidence weight. A direct user correction or verified tool result can outweigh many old low-authority observations. `observation_count` may remain as a cached/denormalized column for fast display, but it should be derivable from observation rows.

Each observation should have an idempotency `fingerprint` derived from the underlying interaction/evidence so retries cannot create duplicate support. When periodic consolidation merges two canonical memories, their observation rows should be reassigned/linked to the surviving canonical memory without losing provenance.

Retrieval ranking can later use bounded evidence features such as `log1p(independent_evidence_count)` rather than linearly rewarding repetition. This prevents frequently repeated but stale facts from overpowering a single newer authoritative correction.

### 1.5 Periodic deep consolidation scheduler

**Topic-level consolidation is implemented.** See [the cross-topic evaluation plan](#t4-evaluate-cross-topic-consolidation--deferred) for the next evidence requirements. The historical design follows.

V0.1.2+ already handles the **incremental** layer, so the next scheduler should be explicitly slower and deeper rather than another per-turn summarizer. It should operate on dirty/high-churn topics first, then optionally across topic boundaries.

Potential triggers:

- every N hours/days;
- topic gained N memories since last deep consolidation;
- duplicate density exceeds a threshold;
- contested/superseded chains become long;
- a topic summary has received many incremental patches;
- retrieval evaluation shows repeated irrelevant or contradictory results;
- embedding model/index version changes.

A periodic topic pass should:

1. load a larger but still bounded topic/cluster working set;
2. cluster semantically related active memories;
3. detect exact and near duplicates missed by per-turn reinforcement;
4. reconcile temporal state (`current`, `historical`, `superseded`, `contested`);
5. create or update canonical memories while retaining every supporting source event;
6. supersede redundant **derived** memories rather than deleting evidence;
7. detect important contradictions that cannot safely be auto-resolved and mark them contested;
8. rebuild the topic summary from the newly canonical current state;
9. optionally derive typed relationship edges (`supports`, `supersedes`, `contradicts`, `part_of`, etc.);
10. emit consolidation events and metrics so the entire derivation is auditable.

A broader corpus pass can then look for cross-topic duplicates/relationships and identify memories whose topic classification should change. This should be less frequent than topic-level consolidation.

The periodic worker should use leases/checkpoints and process bounded batches so a large corpus never requires one enormous LLM prompt. A useful pattern is map/reduce-style consolidation:

```text
large topic
  -> deterministic/embedding clusters
  -> consolidate each cluster independently
  -> merge cluster summaries/canonical states
  -> final bounded topic summary
```

The periodic layer should also be able to rebuild derived state from immutable events after algorithm/model upgrades. All mutations should themselves be emitted as events so the derivation process is auditable and reversible.

---

## Phase 2 — Progressive and tool-assisted retrieval

Automatic prompt injection should remain the first layer, but the model should be able to retrieve deeper history when the initial compiler cannot know everything it will need.

### 2.1 Native memory tools

**Status:** partially implemented. `memory_search` and `memory_get` ship as the read-only `infinitum_memory_search` / `infinitum_memory_get` tools behind `memory.tools_enabled`, with the server-side tool loop transparent in both the streaming and non-streaming proxy paths. `memory_history`, `event_get`, and the 2.3 retrieval-planning step remain open.

Expose tool definitions that can be injected when enabled:

```text
memory_search(query, filters?, limit?)
memory_get(memory_id)
memory_history(memory_id)
event_get(event_id)
```

`memory_history` follows source events and supersession chains rather than returning only the current text.

### 2.2 Progressive context

**Status note:** cache-stable injection (session pinning, static tool exposure, suffix injection position) shipped in v0.2.3.

The compiler should be able to give the model:

- authoritative/current summaries;
- top detailed memories;
- compact hints that more history exists.

The model can then call `memory_search` only if it realizes deeper historical context is necessary. This creates an effective context far larger than the physical model window.

### 2.3 Retrieval planning

For complex requests, optionally perform a cheap deterministic/query-planning step that produces multiple retrieval queries, for example:

```text
current-state query
historical-decision query
named-entity query
goal query
```

Merge and rerank their candidate sets before compilation. Avoid putting a full LLM reasoning call on every request unless evaluation proves the benefit is worth the latency.

---

## Phase 3 — User-global and project memory

This is the first major scope expansion and should be added before organization-level memory.

### 3.1 Request identity object

Introduce a first-class request context:

```python
RequestContext(
    user_id="usr_123",
    project_id="project_abc",
    cwd="/home/user/src/project",
    session_id="ses_...",
    agent_id="oracle",
)
```

V0.2.0 already persists `user_id`, `project_id`, and `cwd` on requests/events as untrusted provenance. Phase 3 extends that object with session/agent scope and adds explicit scope columns to derived memories. Existing global memories migrate to a legacy/global scope.

### 3.2 Scope types

Implement at least:

```text
GLOBAL
USER
PROJECT
USER_PROJECT
SESSION
AGENT_TASK
```

A memory is stored in exactly one logical scope but can have provenance from narrower events.

### 3.3 Retrieval eligibility before similarity

For user `A` working in project `P`, construct the eligible set before embedding search:

```text
GLOBAL
USER(A)
PROJECT(P)
USER_PROJECT(A,P)
SESSION(current)
AGENT_TASK(current)
```

Never perform an unrestricted semantic search and filter unauthorized records afterward. Scope should be part of the physical/index query boundary where possible.

Supersession eligibility follows the same boundary: an explicit correction may supersede only memories inside the request's eligible write scope. Retrieval from other scopes may inform ranking and context, but it must never silently rewrite another scope's derived state. The `subtle-supersession` corpus canary noted in the V0.2.0 provenance section is the standing test expectation this rule retires.

### 3.4 Automatic scope classification

Extend extraction candidates with `scope`. The deterministic layer validates the choice using evidence:

- statements about the current repository/application -> project;
- stable preference observed across projects -> user;
- project-specific preference -> user+project;
- transient details -> session/episodic or ignored.

Promotion from project to user-global should require evidence across distinct projects, not repeated evidence from one project.

### 3.5 Project resolution

V0.2.0 already supports explicit `X-Infinitum-Project-ID` and a CWD hint:

```text
X-Infinitum-CWD: /home/user/src/project
```

Today it normalizes CWD and derives a deterministic **local** project key when the explicit ID is absent. Phase 3 should make project resolution pluggable and stronger:

1. explicit trusted project ID;
2. configured local-path -> project mapping;
3. Git repository remote/origin + repository-relative root fingerprint;
4. workspace/repository ID supplied by an authenticated development gateway;
5. CWD hash only as a local fallback.

This allows `/home/alice/src/app` and `/Users/bob/src/app` to resolve to the same shared project when desired, while avoiding accidental collisions between unrelated directories with the same basename.

---

## Phase 4 — Authenticated LiteLLM edge integration

The enterprise design should not trust a client-provided user ID.

### 4.1 Topology

```text
OpenCode / SDK
    -> LiteLLM Edge
        -> Infinitum
            -> Headroom (optional)
                -> LiteLLM Core / model router
```

LiteLLM Edge authenticates a virtual key and resolves the authoritative `user_id`, `team_id`, and `organization_id`.

### 4.2 Trusted identity contract

Create a signed or network-trusted identity header contract. Do not merely forward arbitrary client headers.

Example logical fields:

```text
x-infinitum-user-id
x-infinitum-team-id
x-infinitum-org-id
x-infinitum-authenticated=true
```

The edge must delete any inbound copies before injecting its own values.

A stronger version signs a compact identity envelope with HMAC or JWT so Infinitum can verify that identity came from a trusted gateway even across network boundaries.

### 4.3 Service authentication for background jobs

Learning and embedding workers must not depend on the short-lived caller's API key. Give the runtime service credentials for its extraction/embedding endpoints with the least model access required.

---

## Phase 5 — Organization, team, and authoritative directives

Normal memory and authoritative governance must remain separate concepts.

### 5.1 New hierarchy

```text
Organization
  -> Team
  -> User-global
  -> Project-shared
  -> User+Project
  -> Session
  -> Agent/Task
```

### 5.2 Directive store

Add a separate `directives` model with fields such as:

```text
id
organization_id
team_id? / project_id?
authority (CEO/CTO/Security/Admin)
priority
status
text
created_at
updated_at
effective_from
expires_at
supersedes
version
source/provenance
```

Directives are human/admin controlled. Automatic learning can create **directive candidates** but may never activate, edit, or supersede authoritative directives on its own.

### 5.3 Context precedence

The Context Compiler should have deterministic precedence rules roughly like:

```text
mandatory organization/security directive
> team directive
> authoritative project directive
> current project decision
> user preference
> learned behavior
> episodic observation
```

Precedence does not necessarily mean every higher-level item is injected; applicability still matters. But a lower-authority memory cannot silently override an applicable mandatory directive.

### 5.4 Always-present versus retrieved organization context

Separate:

- small critical directives that are always injected when applicable;
- larger shared organization memory that uses semantic retrieval.

CEO/CTO ultimate goals should normally be structured goals/directives with explicit lifecycle, not ordinary vector chunks.

---

## Phase 6 — Goal engine

Goals deserve first-class state because simple semantic retrieval can fail to surface a long-lived objective whose wording is dissimilar to the current task.

### 6.1 Goal object

```text
id
scope
owner
priority
status
statement
success criteria
started_at
target date?
parent goal?
related projects
supporting decisions
conflicts
supersedes
```

### 6.2 Goal relevance

The compiler performs a goal-matching pass independently from ordinary memory search. Relevant active goals receive high priority in context assembly.

### 6.3 Goal progress events

Tool results, project decisions, and human updates can create goal-progress events. Summaries are derived from those events without overwriting the original history.

---

## Phase 7 — Documents, files, and source expansion

Do not copy entire documents into memory. Memories should be able to reference source material that can be expanded when exact detail is required.

### 7.1 Source object

Create a durable source registry:

```text
source_id
source_type (file/url/message/tool_result/etc.)
content_hash
version
location/connector reference
access policy
metadata
created_at
```

### 7.2 Memory-to-source references

A memory can say:

```text
"MTP-4 had roughly 50% acceptance in the benchmark."
source: benchmark-run-2026-08-24.json
source ranges/records: ...
```

The initial context uses the compact memory. If exact measurements are needed, the model calls a source/document retrieval tool using the stored reference.

### 7.3 Access control inheritance

Source expansion must re-check access at read time. Possession of a memory derived from a source must not automatically grant permission to open the original document.

---

## Phase 8 — Headroom integration as context optimization

Headroom should remain optional and non-authoritative.

Preferred chain:

```text
Infinitum
    -> selected, governed, provenance-aware context
        -> Headroom
            -> compression / CCR
                -> model gateway
```

Responsibility boundary:

- Infinitum decides **what the model should know**.
- Headroom decides **how efficiently that chosen context can be represented**.

Headroom learning can be treated as an observation/candidate source. Learned patterns should enter the same validation and scope-classification pipeline before becoming authoritative Infinitum memory.

Do not create two unrelated automatic long-term memory systems that independently store the same facts; that will create duplicate and contradictory state.

---

## Phase 9 — PostgreSQL/pgvector and production storage

Move from SQLite when corpus size, concurrency, multi-process workers, or tenancy requires it.

### 9.1 Storage interfaces

Keep repository APIs stable while implementing:

```text
PostgresEventRepository
PostgresMemoryRepository
PgVectorIndex
PostgresJobQueue
```

### 9.2 Suggested physical design

Use PostgreSQL for events, memories, directives, provenance, jobs, and ACL metadata. Use pgvector for embeddings. Partition/index by organization and scope dimensions before vector similarity.

### 9.3 Event scale

If raw event volume eventually becomes very large, move immutable payload bodies to object storage while retaining searchable metadata and content hashes in PostgreSQL. Do not introduce Kafka solely because the design is event-sourced; an event-sourced data model does not require a streaming broker.

---

## Phase 10 — Responses API and broader protocol adapters

Add OpenAI-compatible `/v1/responses` while preserving the core library boundary.

Create adapters so the memory engine can also be used:

- as a Python library;
- as LiteLLM middleware/plugin;
- around the OpenAI Python SDK;
- from OpenCode-specific integrations;
- from non-OpenAI protocols through translation adapters.

The HTTP gateway should remain one consumer of the core Infinitum, not the architecture itself.

---

## Phase 11 — Context compiler as an adaptive optimizer

As evaluation data grows, improve context selection beyond hand-authored weights.

### 11.1 Candidate value model

Estimate the expected value per token of each candidate using features such as:

```text
semantic relevance
lexical relevance
scope specificity
authority
confidence
freshness
goal relevance
historical usefulness
novelty
token cost
contradiction risk
```

Then solve a bounded packing problem instead of simply taking top-k.

### 11.2 Dynamic budgets

Classify requests roughly into routine, architectural, historical-continuation, and deep-research modes and permit larger memory budgets only when useful. The maximum model context is a ceiling, never a fill target.

### 11.3 Conflict bundles

When credible active memories conflict and the runtime cannot deterministically resolve them, inject a compact contested-state bundle instead of arbitrarily choosing one.

---

## Phase 12 — Knowledge relationships without making a graph mandatory

Start by adding explicit typed relationships to memories/events:

```text
supports
supersedes
contradicts
caused_by
related_to
implements
part_of
```

Use them for local graph expansion during retrieval. A dedicated graph database should be introduced only if query patterns justify it; relational edges in PostgreSQL are sufficient initially.

---

## Phase 13 — Enterprise security and governance

Before broad multi-user deployment, add:

- encryption at rest and transport;
- administrative authentication;
- organization/user/project deletion workflows;
- retention policies for raw events versus derived memory;
- audit logs for reads as well as writes;
- PII/PHI-sensitive memory policies;
- per-scope learning opt-out;
- secret/token redaction before storage;
- model/provider restrictions for extraction and embeddings;
- backup/restore procedures;
- tenant-isolation tests;
- signed identity from the edge gateway;
- rate limits and abuse controls on memory APIs.

Memory retrieval should fail closed with respect to identity. If project/user identity cannot be established, omit private memory rather than broadening the search.

---

## Phase 14 — Admin and inspection UI

A memory system needs observability that humans can understand.

The UI should provide:

- current memories by scope/type/topic;
- source events and provenance;
- supersession history;
- confidence and observation count;
- why a memory was injected into a specific request;
- topic summaries;
- extraction candidates awaiting review where applicable;
- directives/goals with version history;
- search and manual correction;
- evaluation dashboards.

A key operational requirement is the ability to answer: **"Why did the model know/believe this?"**

---

## Phase 15 — Long-term event-derived intelligence

The mature system should treat raw events as a durable historical substrate and build multiple replaceable derived views:

```text
Immutable event stream
    -> semantic memories
    -> episodic memories
    -> procedures/lessons
    -> entity state
    -> topic summaries
    -> goals/progress
    -> relationship edges
    -> vector/search indexes
```

Derived views can be regenerated as extraction models and algorithms improve. This is the mechanism that makes the system safer to evolve than a conventional vector database that permanently conflates raw evidence with inferred memory.

---

# Intended end-state architecture

```mermaid
flowchart TB
    Clients[OpenCode / SDKs / Agents / Apps]
    Edge[LiteLLM Edge\nAuth / user-org-team identity / policy]
    Gateway[Infinitum Gateway\nOpenAI-compatible API]
    Compiler[Context Compiler\nprecedence / retrieval / dedup / token budget]
    Event[(Immutable Event Store)]
    Memory[(Hierarchical Memory)]
    Directives[(Directives + Goals)]
    Sources[(Documents / Source Registry)]
    Workers[Extraction / Consolidation Workers]
    Headroom[Optional Headroom\ncompression / CCR]
    Core[LiteLLM Core / Model Router]
    Models[Local + approved external models]

    Clients --> Edge --> Gateway --> Compiler
    Compiler --> Memory
    Compiler --> Directives
    Compiler --> Sources
    Gateway --> Event
    Event --> Workers --> Memory
    Workers --> Directives
    Compiler --> Gateway --> Headroom --> Core --> Models
```

The critical architectural principle is that Infinitum remains the authoritative memory/context system. LiteLLM authenticates and routes; Headroom optimizes representation; model providers remain interchangeable.

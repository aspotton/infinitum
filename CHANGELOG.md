# Changelog

## Unreleased

- Added [Go startup profiles and configuration checks](docs/GO_STARTUP.md). Explicit flags override environment variables and YAML. Existing manual startup remains the default. Linux archives now include a Go example and startup guide.
- Added an optional [read-only MCP server](docs/GO_STARTUP.md#mcp-listener) with independent listener, bearer token, tool selection and result limits. The [two-listener test](parity/startup.py) exercises both protocols, credential separation and restart.

- Added [Go history and management routes](docs/API.md#go-management-routes), shared pagination cursors, whole-store statistics and `--admin-writes` for manual creation and archival. Writes keep evidence, FTS and retrieval caches consistent.
- Added [a full Python rollback drill](docs/GO_CUTOVER.md#rehearse-on-a-stopped-copy) and direct [HTTP comparisons](parity/admin.py) covering compressed events, admin evidence, job totals, session reuse and restart.
- Added `version`, `healthcheck`, Linux amd64 and arm64 release archives with SHA256SUMS and a [separate Go container](docs/DOCKER.md#go-image). Existing Python release tags remain available.

- Added [offline queue review and handoff](docs/GO_HANDOFF.md). Inspect ownership, worker modes, failures and unassigned summary changes with `handoff --check`. A confirmed selection can transfer untouched topic summaries and initial consolidation jobs to a new database. Chat learning permissions stay unchanged.
- Added a [cross-runtime queue test](parity/handoff.py) to `make go-check`, plus optional interruption and retry checks for Linux.
- Added [Go database migration](docs/GO_MIGRATION.md). Use `migrate --source FILE --check` to check compatibility and count outstanding jobs. Use `--out NEW_FILE` to create a verified copy with evidence backfills and rebuilt FTS5. The importer leaves job ownership and the original database intact.
- Added [Python migration and recovery comparisons](parity/migration.py) to `make go-check` and an optional Linux interruption drill. New database outputs reject filenames ending in a SQLite journal or WAL sidecar suffix.
- Added [live consolidation eligibility](docs/API.md#eligibility-snapshot) to Go status. Operators can see how many topics passed each check and compare thresholds without stopping the recorder or changing the configuration.
- Added [`infinitum init --out NEW_FILE`](docs/GO_HTTP.md#start-empty) to create an empty Go trial database with FTS5. Existing files are preserved. The [schema comparison](parity/initialize.py) checks a recording and learning round trip through Python.

- Added [opt-in topic consolidation](docs/GO_HTTP.md#consolidate-topics) to the Go evolution trial. A bounded proposal can merge near-duplicates within a topic or flag conflicts for review. Commits preserve evidence, reject stale proposals, and checkpoint progress with the audit events.
- Added [offline consolidation comparisons](parity/consolidation.py) to `make go-check` covering the Python prompt, evidence fingerprints, conflicts, interrupted calls, concurrent reinforcement, oversized topics and vector refresh.

- Added [opt-in maintenance](docs/GO_HTTP.md#run-maintenance) for dedicated Go evolution copies. The trial tracks fresh injections, archives stale episodes, fills missing embeddings, compresses legacy events and removes aged, completed Go jobs. [Status counters](docs/API.md#go-maintenance-diagnostics) expose progress and failures.
- Added [lifecycle comparisons](parity/lifecycle.py) to `make go-check`. They reopen a Go-written copy in Python, compare decoded events and vectors, and check recovery after a failed or interrupted provider call.

- Added [incremental topic summaries](docs/GO_HTTP.md#refresh-topic-summaries) to the Go evolution trial behind `--topic-summaries`. Workers combine changes by topic, update summaries from bounded samples and fall back to active facts when a model returns no final text. A later correction invalidates an in-flight result. New diagnostics report pending, recovered, failed and stale work.
- Added [Python and Go summary comparisons](parity/summaries.py) to `make go-check`, including interrupted jobs, a delayed response during correction and cache visibility. Updated the [Go migration roadmap](docs/ROADMAP.md#go-runtime-milestones).

- Added [opt-in memory evolution](docs/GO_HTTP.md#evolve-existing-memories) for the Go trial. The new `--learn-evolve` mode reinforces existing facts, refines wording and preserves supersession history. The existing `--learn-new` mode remains create-only. Added four-turn Python comparisons, overlap and recovery checks and a fix for delayed readers evicting newer session pins.

- Closed the five defects found in the second independent review of the Go creation path: an embedding response that is not one complete JSON document of finite, float32-representable numbers can no longer be stored or poison ranking, degrading instead to a usable lexical memory with a visible failure signal, and JSON responses are encoded before status and headers so an encoding failure can never surface as an empty success; one model answer can no longer file the same episode twice under two topic names; recovered jobs are replayed against the recorded turn through the same deterministic projection that prepared them, comparing model, request context and tool results before any outbound call and ending failed on any drift; background scoring runs on the pinned clock when one is supplied; and an older in-flight request can no longer evict a newer session cache pin. The cross-runtime learning gate grew process-level matrices for all five, replaying authentic durable jobs offline with planted negative controls so no new check can pass vacuously.
- Hardened the Go background creation path against every defect found in independent review of the first cut: a memory with a missing, empty or unreadable access timestamp can no longer crash the worker, two competing jobs proposing the same fact now commit exactly one row with the loser writing nothing anywhere, durable payloads whose evidence does not match the recorded events are rejected fail-closed before any model or embedding call, session-cached context blocks are stamped with the corpus version they were computed against, an in-flight embedding is interrupted by shutdown or cancellation instead of outliving it, a malformed embedding response can never be stored, a refused startup now leaves every job row untouched, creation counts report only committed rows, and diagnostics carry counts and fixed categories instead of any provider-supplied string.
- Added [opt-in background memory extraction to the Go recorder](docs/GO_HTTP.md#learn-new-memories). With `serve --learn-new`, chats enrolled while the flag was on are learned in the background without any foreground response waiting: genuinely new memories are created with their evidence links, one session-attributed observation and a vector when embeddings are enabled, committed atomically with the job's terminal transition so restarts and retries never duplicate a fact, and immediately retrievable in fresh sessions. Correction, reinforcement and supersession proposals create nothing; embedding outages degrade to lexical memories instead of failures; and read-only modes, preparation-only behavior and flag-off behavior are unchanged. Reinforcement, refinement, supersession, topic summaries and consolidation remain Python's.
- Added [cross-runtime learning checks](docs/GO_PORT.md#reference-material-and-tests) to `make go-check`: one scripted create-only scenario replays through the pinned Python runtime and the Go binary, the two stores compare row by row across evidence, FTS and vector data after integrity checks and two restarts, and isolation, fault, concurrency, cache and repair matrices run with seeded-mutation negative controls so the lane cannot pass vacuously, including a true-overlap twin, crafted-payload rejection, committed-count truth through a forced rollback, provider-marker privacy and embedding-interrupt shutdown. The Python reference runtime and its tests stay untouched.
- Added [optional Go background workers](docs/GO_HTTP.md#prepare-learning-jobs) to queue completed chats for learning on a dedicated recording copy. Workers defer to foreground traffic, retry failed preparation and recover interrupted work. Prepared jobs stay pending for a learner.
- Added queue counters, restart and concurrency checks, and comparisons of prepared jobs against Python.
- Added [opt-in Go chat recording](docs/GO_HTTP.md#record-chat-history) on a dedicated SQLite copy. The proxy stores request provenance, original messages, private tool evidence, assistant replies and ranked memory injections. Read-only trials remain available. Learning stays disabled in Go.
- Added recording counters and cross-runtime checks for compressed events, partial streams, session reuse, restart and Python compatibility.
- Raised the full-scan limit to 50,000 active memories in Python and Go. Debug searches report when a scan leaves rows unread. Python now batches context lookups so large searches with user, project or working directory headers stay within SQLite parameter limits.
- Added [database comparisons](docs/GO_PORT.md#reference-material-and-tests) for stored evidence, event contents and scripted request IDs, plus a [local benchmark](docs/GO_HTTP.md#measure-independent-retrieval) for larger stores.
- Accelerated repeated Go snapshot searches by reusing memory records, provenance and text indexes. Active vectors alone count toward the shortlist. Each independent search recomputes context affinity and ranking. Added [scan timing diagnostics and a local benchmark](docs/GO_HTTP.md#measure-independent-retrieval).
- Added a [read-only Go HTTP trial](docs/GO_HTTP.md) for model listing, memory lookup, chat completions, streaming, private memory tools and live query embeddings. The proxy serves an isolated SQLite backup and leaves learning and durable writes to Python.
- Added timing, embedding coverage and scan fallback diagnostics, HTTP comparisons against Python and concurrent request checks under the Go race detector.
- Added an offline Go comparison tool for SQLite snapshots, retrieval, context compilation and first-round chat requests. The Python service and release images remain unchanged. See [the migration guide](docs/GO_PORT.md).

## 0.7.0

Added:

- Retrieval ranking gained a bounded evidence corroboration feature (roadmap N4): each memory scores one feature derived from the observation ledger — the sum, over distinct sessions, of the strongest evidence weight seen per session, log-scaled and clamped so corroboration saturates instead of rewarding repetition. The new `retrieval_weights.evidence` knob defaults to `0.0` (dormant: the ledger is not queried and ranking is byte-identical), enters only the weighted score sum and never the relevance gate, and an offline corpus sweep across weights up to 0.15 found no measurable precision or recall change on the current corpus, so it ships off with the mechanism and diagnostics in place for a live-store decision later. Evidence rows now also carry their interaction session — new rows are attributed as they are learned and a one-time idempotent startup pass attributes existing rows from their source events — so per-session corroboration reflects history, while session-less rows conservatively count as one episode each.
- Embedding calls gained a configurable input cap: the new `embeddings.max_input_chars` (default `4096`, `0` disables) truncates text client-side before it is sent, so an oversized input can no longer monopolize an embedding server. The cap applies to every embedding input — foreground query vectors, learner-written and refined memory vectors, the startup vector backfill, and admin memory creation — not just queries, so after upgrading, semantic scores for content beyond 4 KB shift (stored vectors keep their prior content until re-embedded; set `0` to restore full-text embedding). Lexical and topic scoring always see the full text. Embedding-failure warnings now include the exception class name and the attempt duration, so a slow timeout is tellable from an instant connection error even when the timeout itself serializes no message.

## 0.6.3

Changed:

- Tuned minimal-setup defaults so a configuration file now needs only the `upstream:` block (base URL and key); every other setting ships with a working value. A reference table of every key and its default is in [docs/CONFIGURATION.md](docs/CONFIGURATION.md#defaults-at-a-glance).
- `memory.tools_enabled` now defaults to true, so the read-only drill-down memory tools are exposed on memory-enabled requests out of the box; set it to false to restore the prior tool-free behavior on strict upstreams without an automatic tool-call parser.
- `learning.extra_body` now defaults to `{tool_choice: none}`, keeping background extraction calls from spuriously emitting tool calls; only vendor switches such as `chat_template_kwargs` remain an opt-in addition.
- Background learning now defers job starts while the upstream is busy (`skip_when_upstream_busy` defaults to true) with a 5-second idle grace (`upstream_idle_grace_seconds`), so deferred learning no longer competes with foreground traffic on the same model.
- The store-quality loop: episodic discipline, consolidation correctness, and an operator diagnostics window. A near-verbatim episodic re-propose is now skipped deterministically at apply time: an episodic candidate matching a still-fresh active episodic at `memory.dedup_similarity` mints no new memory, topic, or observation (raw events remain the record, explicit corrections and supersede proposals are untouched), and the extraction-prompt rule against transient text now names session-start boilerplate and housekeeping notices explicitly. Episodic memories that stop being useful leave the active set on their own: `memory.episodic_retention_days` (default 30, `0` disables) bounds a periodic deterministic pass that archives never-reinforced (`observation_count < 2`) active episodic rows past both their update and their last access, at up to 200 rows per worker tick, a pure status flip with events untouched and the affected topic summaries rebuilt (a topic emptied by retirement gets its summary cleared, not left stale). Consolidation no longer wastes its cycles: the `learning.consolidation_min_changed_memories` churn floor now gates the enqueue itself, so sub-floor topics are never queued, and the per-topic checkpoint advances only on executed passes (stamped even at zero merges), so pending sub-floor churn accumulates toward a real pass instead of being silently discarded every interval. A new read-only `GET /status` reports the health payload plus store shape (active total/by-type/topic count, episodic share, 7-day growth), durable-queue state, the last 7 days of consolidation passes/no-ops/merges, and the lifetime episodic skip-guard counter, at the same trust level as `/health`. This release carries the live-instance resolution of the roadmap's pending ops decision (N3): embeddings and the drill-down tools are now enabled on the maintainer's instance, measured at 2,385 active memories across 1,744 topics with episodic at 39% of the store, 468 drill-down tool calls recorded, and 8 memories merged across 5,086 consolidation passes before the gating fix. Operators of long-lived databases may reclaim the free pages left by the earlier event-compression migration with a one-time out-of-band `VACUUM`; this stays a manual operator action and is never invoked by product code.

## 0.6.2

Added:

- Memory retrieval shortlists instead of reading the whole store. Above `memory.full_scan_threshold` (default `500` active memories), each search scores a provably-complete candidate shortlist — FTS5 text matches, semantic-membership matches, topic and phrase-length windows, and high-importance goals/decisions — while smaller stores keep byte-identical full-scan behavior and a huge threshold value is the kill switch back to always scanning. A shortlist that cannot narrow retreats to the full scan with a warning logged at most once per cause, never silently, and per-request row loads no longer run a sources query per memory. Results, gates, weights, and ranking are unchanged; a seeded parity test and both corpus-gate modes pin that down.
- Active memories missing an embedding vector heal themselves at startup: a model-scoped, bounded, non-blocking backfill embeds whatever lacks a vector for the configured embedding model, so enabling embeddings or changing models no longer leaves part of the store silently invisible to semantic search.
- The offline corpus runner gained a `--candidates` flag that forces the fast candidate path, so the evaluation gate now exercises both retrieval modes.

Changed:

- A retrieval pass that reads its 5,000-row ceiling now logs a warning. Above the cap truncation was silent, so recall decayed with no signal.
- Memory extraction is more selective about procedures. A generic how-to answer — a reply to a question about a tool the user merely asked about, not one they work through — is no longer stored as a procedure, so tool-agnostic snippets stop polluting the store and surfacing in unrelated retrieval. A procedure is remembered only when it describes the user's own project, environment, or decisions, so genuinely user-taught runbooks are still learned. (#57)

## 0.6.1

Added:

- Topic canonicalization makes repeated facts converge onto one topic instead of sprouting lexical variants. A candidate topic is snapped deterministically to an existing topic at apply time when slug similarity reaches `memory.topic_canonical_floor` (default 0.85), with a hard veto: two slugs carrying different digit sequences (dates) are never treated as the same topic, so date-distinct episodic records never merge. The extraction prompt now shows the model the current active-topic list so it reuses canonical names, supersede/refine proposals that name a shown, active, type-equal, topic-equivalent target resolve to a refine of that memory rather than a duplicate-plus-supersede, and misnamed targets are gated by the same similarity floor. A one-time, idempotent startup backfill clusters and renames accumulated topic variants in existing stores inside a single transaction (search index, queued jobs, and consolidation checkpoints kept consistent, provenance preserved), stamping a done flag so every later boot is a zero-write no-op; no manual migration or configuration is required, and the digit veto is enforced at cluster level so an undated bridge topic can never transitively join date-distinct siblings. (#54)
- The benchmarks corpus gained a `topic-discipline` scenario locking this behavior into the evaluation gate. (#54)

## 0.6.0

Added:

- Periodic deep consolidation now ships as an opt-in third processing timescale (roadmap 1.5), off by default and gated on `learning.enabled` and a configured `learning.model`. A sweep inside the learning worker enqueues at most one `consolidate_topic` job per minute for stale, high-churn topics, and each pass clusters a bounded working set deterministically, makes a single bounded model proposal, and applies merges only through the same guarded reinforce/supersede primitives the per-turn learner already trusts, so the model proposes and deterministic code owns mutation. A per-topic checkpoint is stamped after the mutations, so a pass's own writes never count as churn for the next window, and oversized topics advance through explicit continuation passes that bypass only the churn floor. Every pass writes a `consolidation.pass` audit event, contradictions surface as inert `consolidation.conflict` events that nothing auto-resolves, and the affected topic summary is rebuilt through the existing dirty-marking path. Consolidation is implemented at topic-level depth; cross-topic and corpus-wide passes remain deferred.

## 0.5.3

Changed:

- Event content longer than 2048 characters is now stored transparently lzma-compressed in a new `events.content_blob` column behind a one-byte codec header, and reads reconstruct it byte-for-byte, so `GET /events` is unchanged while raw request-audit records shrink to roughly a third of their stored size. New events compress at write time; pre-existing rows migrate in bounded, idempotent background batches at startup so serving is never blocked. The behavior is lossless and unconditional, with no new config keys, and OpenAI-compatible servers fronting these stores see identical response content before and after migration. A corrupt stored blob deliberately fails loud (`GET /events` returns a 500) instead of serving truncated audit data, and a store that has run compression should not be reopened by a pre-compression build, which would read those rows as empty content (the data stays intact and re-upgrading restores it). A manual `VACUUM` once after the first boot on a large store reclaims the freed file space; automatic VACUUM is intentionally not performed. (#32)
- Finished background queue rows are now swept at startup once they are older than 7 days, trimming years of accumulated done jobs from the database. Pending, running, and failed jobs are untouched. (#32)

## 0.5.2

Changed:

- Background learning now refines instead of replaces when an elaboration is misread as a replacement (issue #34). An unmarked supersede proposal (`explicit_correction: false`) that names exactly one shown, active, same type/topic target with lexical similarity at or above `memory.supersede_similarity_floor` is applied as a content-preserving reinforcement of that target: same memory id, growing observation chain, untouched validity window, zero rows superseded. Every declined case falls through to the prior create-plus-supersede path unchanged, and explicit corrections keep their existing supersede behavior. The extraction prompt gains a matching rule: adding detail without contradicting an existing memory proposes an unmarked supersede naming that memory, so the deterministic refine route fires and the detail is applied in place. A new dev-only golden corpus scenario locks the route in, and the refinement primitive is idempotent under replay: a reprocessed job converges the memory's content without inflating `observation_count` or writing extra observation rows.
- Offline corpus contract note: the `subtle-supersession` scenario's scripted replacement turn now marks itself an explicit correction, because under the issue #34 routing an unmarked supersede proposal against a related, compatible memory would refine it in place instead of superseding it, which the scenario's supersession probes would then fail.

## 0.5.1

Changed:

- The learn payload may include a capped rendering of the current turn's `role: "tool"` results (1200 characters per message, 4000 characters total, whole entries only), and the extraction prompt gains a matching `TOOL RESULTS` section when present, so delegated sub-agent outcomes are learned once from the parent session instead of being lost to the sub-session gate. Tool-less requests keep byte-identical payloads and extraction prompts; sub-agent session traffic itself remains gated off by `learning.skip_subsessions`.

## 0.5.0

Added:

- Sub-session learning gate: requests carrying a parent-session marker (`X-Infinitum-Parent-Session-ID` or its bare `x-parent-session-id` alias) no longer enqueue `learn_interaction` jobs by default, so delegated sub-agent scaffolding stops diluting the memory store. Controlled by `learning.skip_subsessions` (default `true`); events and retrieval for those requests are unaffected.
- Header precedence for that gate: explicit `X-Infinitum-Learning: off` beats explicit `on`, which beats the sub-session skip, which beats default learning; an unparseable header value counts as absent. The marker headers are stripped before upstream forwarding like the other runtime control headers.

Changed:

- Docker documentation now defaults to the `latest` image tag and documents how to pin a specific release tag.

## 0.4.0

Added:

- Docker image for bind-mounted operation: all state (config file, database directory) lives as operator-owned files on the host, nothing in the image; setup guide in `docs/DOCKER.md`.
- Multi-arch release images (linux/amd64 and linux/arm64) published to GHCR automatically when a GitHub release is published.
- The CLI now exits with a single clear line instead of a traceback when the config file is missing or the database directory is missing or not writable.

Changed:

- `GET /memory`, `GET /events`, and `GET /topics` now paginate by cursor: pass the opaque `X-Next-Cursor` response-header value back as `?cursor` and the walk reaches every row exactly once, with the header's absence marking end-of-population. Response bodies are unchanged. (#11)
- The `offset` query parameter on those three listing endpoints now returns HTTP 400 instead of being silently ignored; ignored, it re-served page 1 forever, the duplication trap this replaces. (#11)
- Listing order is now total: `updated_at DESC` (events: `created_at DESC`) plus an id/topic tiebreaker, so pages stay stable and disjoint across requests even when rows share a timestamp. (#11)
- The `"current"` temporal search view now demotes naturally-expired facts rather than hiding them: each expired row's score is multiplied by `EXPIRED_FACTOR = 0.70`, applied after the relevance gates, so a mis-dated static fact can still surface when nothing fresher matches while staying ranked below its active successor.
- The injected-context retrieval path now compiles with the `"current"` view, so naturally-expired facts are de-prioritized in context blocks while remaining fully visible to drill-down memory tools and the learner, which still search with `"all"`.
- Dev-only golden corpus: the temporal successor-ordering scenario's second turn is reworded into deliberately additive phrasing, because explicit-correction cues ("Update", "now") make live learning supersede the scenario's expired-but-active survivor and void its demotion probes; deterministic offline results are unchanged.
- The temporal successor-ordering scenario's expired-but-active premise is graded by the offline runner only: live learning still supersedes an elaboration when the follow-up adds specificity, because the recorded reply's restatement reads as a replacement even with cue-free user wording, so live replay shows a superseded survivor by design.

Fixed:

- Graceful shutdown now cancels a wedged background learning job after a 5-second grace (`STOP_GRACE_SECONDS`), bounding Ctrl-C latency independently of learning.timeout_seconds (#24).

## 0.3.0

Added:

- A dev-only evaluation harness in `benchmarks/`: golden conversation scenarios declared as YAML, a deterministic offline runner with a scripted extractor, extraction/retrieval precision-recall and context-token metrics, a pytest corpus gate that runs every scenario on each check, and a live-replay command that replays the same corpus against a running instance and prints the memories learned per turn. No client-facing behavior changes.
- Additive temporal metadata on memories: nullable `valid_from`, `valid_until`, and `observed_at` columns, migrated in place. Superseding a memory now closes the superseded memory's validity window at that moment instead of rewriting history.
- Temporal search views on `POST /memory/search`: `temporal_view: "current"` (default; facts whose validity window has passed are dropped), `"all"` (no temporal filtering), and `"as_of"` with an ISO date or datetime (facts whose window covers that moment). Invalid view or `as_of` values return HTTP 400. The injected-context retrieval path keeps its prior all-rows behavior unchanged.
- A first-class evidence ledger: every memory create and reinforcement records an observation row with an idempotency fingerprint, so retried or replayed evidence writes zero duplicates and cannot inflate `observation_count`; `observation_count` is now a cached counter derived from these rows. `GET /memory/{id}` gained an `observations` array. Memories that predate the ledger are backfilled once at startup with weight-0.5 `legacy` rows derived from their source events.

Fixed:

- Explicit corrections may now supersede across topic drift: a supersede proposal the extractor marked as an explicit correction was previously dropped in silence whenever its topic string differed from the target memory's. The topic gate now applies to implicit supersede only, which still requires an exact topic match plus similarity at or above the floor; the shown-set and active-status checks gate every supersede.
- The extraction prompt now tells the model to copy the superseded memory's `memory_type` and topic exactly when superseding — reducing the drift that caused dropped corrections — and excludes facts the user marks as temporary or today-only.
- Supersede skips are logged at debug level with the failing check, so dropped corrections are traceable without code changes.

Removed:

- The pre-0.2 `context_runtime` Python namespace and the `context-runtime` command alias; the `infinitum` package and CLI are now the only entry points.
- The `CONTEXT_RUNTIME_CONFIG` environment variable; `INFINITUM_CONFIG` is the only config-file override.
- The pre-0.2 `x-context-*` request-context, control, and session header aliases; canonical `X-Infinitum-*` headers and the OpenCode/Headroom/LiteLLM integration aliases are unchanged, and a leftover `x-context-*` header from an old client now passes through to the upstream like any other header.
- Automatic reuse of an `./context-runtime.db` file under a default configuration; such installs now start on a fresh `infinitum.db`, and an older database must be named explicitly via `memory.database_path`, where in-place schema migration still applies.
- The migration guide that shipped with the rename.

## 0.2.11

- Huge learn-time queries (up to `learning.max_tokens`) no longer stall learning and retrieval; the expensive phrase term is now skipped or capped when a size bound proves it cannot move the score by 0.005, so normal-sized scores stay byte-identical.
- Fixed a mixed-round leak where a memory-tool call emitted alongside a client tool call on a terminal round was forwarded to the client, streaming and non-streaming alike. Such calls are now stripped from the forwarded response, so the client sees only its own tool calls and "visible text, invisible machinery" holds for mixed rounds too. Stripped calls are never answered, are recorded as `memory.tool_call` events with a `stripped` provenance flag, and count into the `x-infinitum-memory-tool-rejects` debug counter alongside rejected calls. Requests with memory tools off stay byte-for-byte unchanged.
- Fixed forced answer rounds that ignored `tool_choice: "none"` and came back re-emitting the memory tools alongside text: those calls are now rejected like the same calls on any other round, and a loop that runs out of rounds this way ends with an answer synthesized from the tool results already gathered instead of a dangling tool call.
- Known limitation: an upstream that splits a tool-call name across stream chunks is decided on its first name fragment, matching the round classifier's own verdict, so a name split inside the `infinitum_` prefix slips past both the stripper and the classifier.

## 0.2.10

- Learn jobs that crashed mid-flight are now re-queued instead of stranding in `running` state: a startup pass in `build_runtime` requeues jobs that were running when the process died, and job claims adopt stale `running` locks once they pass a lease of `learning.timeout_seconds + 60s`. The lease is derived from `learning.timeout_seconds`, so there is no new config key.
- A recovered replay of the same source events stays idempotent and cannot inflate `observation_count`.
- Known limitation: a replayed mid-crash learn job re-asks the extraction model and can create a near-duplicate memory if the re-extraction is phrased differently; event provenance and the observation-count guard are unaffected.
- Known limitation: `learning.max_attempts` is enforced only on the worker's exception path, so a job that hard-crashes the process would loop crash-requeue-crash every lease. Accepted for the single-process scope; the upgrade path is a one-line attempts check on the adoption path.
- Fixed a streaming leak where a memory-tool round that also carried plain text, such as a whitespace or preamble artifact, forwarded Infinitum's own tool-call bytes to the client. Such a round now suppresses and loops, matching the non-streaming path, while its plain text may still stream under `live`; foreign and client tool names keep their verbatim terminal contract, and requests with memory tools off stay byte-for-byte unchanged.
- Behavior change: with memory tools enabled, a buffered answer round is now held until generation completes, because plain text no longer short-circuits the round decision; the default `live` mode is unaffected and streams answer content incrementally.
- Fixed blank exhausted memory-tool loops: when the final forced answer round returns blank, or the loop runs out of rounds with every round suppressed, both streaming and non-streaming responses now deliver an answer synthesized from the already-gathered tool results, leading with `Based on the retrieved memories:`, instead of silence or a dangling tool call.
- Behavior change: with memory tools enabled, a buffered stream that fails upstream after a suppressed round now returns HTTP 502 rather than an in-stream SSE error event, because no client bytes precede the failure anymore.
- Fixed forced answer rounds that ended the turn with a dangling "Let me check..." narration line instead of an answer: alongside stripping its tool definitions and `tool_choice: "none"`, the forced request now appends an explicit server-side instruction telling the model to write the complete final answer from the tool results already gathered, so a mid-planning model cannot trail off with nothing delivered. The instruction never reaches the client transcript or the recorded events.

## 0.2.9

- In the default `live` mode, round-1 model reasoning deltas now stream to the client as they arrive instead of being held until the round's decision; `buffered` mode is unchanged and still holds every token until the decision.
- A round-1 upstream failure before any streamed byte still returns a plain HTTP response, while a failure after reasoning bytes have been forwarded surfaces as an in-stream SSE error event.

## 0.2.8

- Added `memory.stream_reasoning` (default `live`): streaming responses now pass a thinking model's reasoning deltas through to the client while a round is still undecided, instead of holding every token until the round's purpose is known; set `buffered` to restore the prior hold-everything behavior.
- Added `memory.reasoning_delta_fields` to name the SSE delta fields that carry model reasoning for the live mode.
- Memory tool calls and tool results are still never forwarded in either mode, and a live stream freezes the moment a tool-call line appears; under `live`, thinking text from intermediate tool rounds may now be visible in the client stream.
- Streaming tool rounds after the first now run inside the streamed response; an upstream failure there surfaces either verbatim with zero bytes already sent, or as an in-stream SSE error event once bytes are committed, rather than failing a response whose status is already fixed.
- Streaming `X-Infinitum-Debug` round counters now ride the stream as trailing SSE comment lines after `[DONE]` instead of response headers; SDK parsers that stop at the sentinel never see them, and non-stream responses keep their debug headers unchanged.
- Added regression tests for the live and buffered modes, byte parity, reasoning passthrough, and error surfacing.
- Memory extraction now skips interactions whose assistant text is empty or whitespace-only, such as tool-call-only or blank turns. Those interactions complete their learning job as an instant no-op instead of firing a full extraction call, which previously flooded the upstream during client retry loops.
- Skipped interactions are still recorded as immutable events; events remain the truth, and only the derived-memory work is skipped.
- Known limitation: a durable statement made only in a user message on a turn that never receives an assistant answer is no longer extracted at that moment; it stays in events and is learned if a later answered turn repeats the context.
- Added regression tests for the contentless-interaction skip; the full suite now covers 196 tests.

## 0.2.7

- Retrieval eligibility now requires at least one genuine relevance signal (semantic, lexical, or topic) above `memory.minimum_relevance_score` (default `0.08`; set `0.0` to disable) before importance, confidence, or freshness can qualify a memory; the high-importance goal/decision exemption is unchanged and the drill-down memory tools and `POST /memory/search` share the same gated scorer.
- A topic-summary refresh that regenerates an identical summary no longer writes the topic row, so it no longer bumps the cache-invalidation watermark that pins compiled context; memory-write bumps still move the watermark by design.
- Recorded user/assistant text, learn-job payloads, and `memory.tool_call` metadata now strip echoed `<infinitum_memory>` regions, so quoted context blocks can never be re-learned into memory, while the `request.received` audit event stays byte-exact with what the client sent.
- Added regression tests for the relevance gate, the identical-summary watermark guard, and echo sanitization; the full suite now covers 163 tests.

## 0.2.6

- Added `learning.skip_when_upstream_busy` (default `false`): the learning worker no longer claims new jobs while Infinitum is actively proxying a request to the upstream.
- Added `learning.upstream_idle_grace_seconds` (default `0`): keeps learning deferred until the upstream has been continuously idle for that long after traffic drains; any new foreground request restarts the window.
- Deferral happens only at job boundaries — an in-flight extraction or topic-summary operation is never interrupted.
- Deferred learning work stays in the durable job queue, so nothing is lost while the worker waits for the upstream to go idle.
- `GET /health` now reports a live `active_requests` count showing why the learning worker is idle.
- Both options default to off, so unset configurations keep byte-identical prior behavior.
- Added regression tests for the defer/drain paths and idle-grace windows; the full suite now covers 135 tests.

## 0.2.5

- Fixed a cache-pollution bug in session pinning: headerless requests previously generated a fresh session id per call, never hit the pin cache, and evicted real sessions' pins from the 64-entry cache.
- A generated session id is now used only for event provenance; headerless requests compile fresh every time without touching the cache.
- Clients that send `X-Infinitum-Session-ID` (or an alias/metadata session id) are byte-for-byte unaffected.
- Memory injection itself is unchanged for every client; only the pin cache's bookkeeping changed.

## 0.2.4

- Added a reject-and-instruct guard for hallucinated memory-tool calls: an `infinitum_*` call that Infinitum did not expose and the client did not define is rejected server-side with an instructive tool result naming the two real memory tools, and the tool loop continues.
- Covers model-invented names such as `infinitum_retrieve`, and Infinitum's own names when an upstream prompt-cache diff drops the tool definitions mid-conversation.
- Names the client defines are always still forwarded, even when they start with `infinitum_`.
- Streaming never leaks the hallucinated name's bytes to the client; the non-streaming tool loop rejects the call before anything is forwarded.
- Model-facing wording now states that the memory tool set is complete and exclusive.
- With `X-Infinitum-Debug: true`, responses gain `x-infinitum-memory-tool-rejects` alongside the existing call counter.
- The guard is fully dormant when memory tools are off.

## 0.2.3

- Made the compiled memory block cache-stable for upstream prompt caching: the block is session-pinned and byte-identical across turns until memory or topic state changes, tracked by an invalidation watermark over memories and topics.
- Added `context.inject_position` config, default `suffix`, placing the memory message immediately before the last user message; set `prefix` for strict chat templates that require the system message at index 0.
- The two drill-down tool definitions are now exposed statically on every memory-enabled request when `memory.tools_enabled` is on (unless the client defines the same names), so the tools region never flickers.
- Retrieval ranking breaks ties on memory id for deterministic ordering at equal scores.
- The memory tool loop now forces a final answer round with Infinitum's tool definitions removed after its 4-round cap.

## 0.2.2

- Fixed lost memory-learning turns when an OpenAI-compatible server returns `finish_reason="tool_calls"` with empty assistant content.
- Memory extraction now recovers schema-shaped `message.tool_calls[].function.arguments` or legacy `function_call.arguments` when they contain the expected memory JSON; unrelated tool calls are ignored.
- Topic summarization can recover a simple `summary`, `text`, or `content` value from tool-call arguments before using the deterministic fallback.
- Extraction and summary prompts explicitly instruct background models not to call tools/functions.
- Empty-output diagnostics now include tool-call count and function names.
- Documented `learning.extra_body.tool_choice: none` as the preferred defense for servers with aggressive automatic tool-call parsing; this composes with `chat_template_kwargs.enable_thinking: false`.
- Added regression tests for schema-shaped tool-call extraction, unrelated tool-call rejection, and tool-call topic-summary recovery.

## 0.2.1

- Fixed repeated topic-summary job failures when an OpenAI-compatible learning model returns an empty final `message.content`.
- Empty topic-summary output now degrades to a bounded deterministic summary of active canonical memories instead of retrying the same doomed job up to `learning.max_attempts` times.
- Added non-content diagnostics for empty learning responses (`finish_reason`, reasoning character count, and completion-token usage when available).
- Added `learning.extra_body` for vendor-specific OpenAI-compatible background-learning controls. This can be used with some OpenAI-compatible servers that expose chat-template controls, to disable reasoning/thinking for memory extraction and topic summarization.
- Added `learning.topic_summary_fallback_memories` to bound deterministic fallback summaries.
- On startup, dirty topic state left behind by an older failed summary job is requeued automatically when its learning model can be recovered, so upgrading fixes existing failed topics without waiting for a new interaction.
- Memory extraction now uses the same robust assistant-content parser as normal non-streaming responses and treats empty final content as a logged no-op rather than a retry storm.
- Added regression tests for empty reasoning-model topic output and background-learning request extensions.

## 0.2.0

- Renamed the project to **Infinitum**.
- Renamed the primary Python distribution/package to `infinitum`.
- Renamed the primary CLI to `infinitum`.
- Added compatibility shims for the pre-0.2 `context_runtime` Python namespace and `context-runtime` CLI.
- Added canonical `INFINITUM_CONFIG` configuration environment variable while retaining `CONTEXT_RUNTIME_CONFIG` as a fallback.
- Added canonical `x-infinitum-*` request-context/control headers while retaining pre-0.2 `x-context-*` aliases.
- Renamed the injected memory envelope to `<infinitum_memory>`.
- Changed the default database filename for new installations to `infinitum.db`.
- Added automatic reuse of an existing `./context-runtime.db` when no database path is explicitly configured and no `./infinitum.db` exists.
- Updated README, architecture, roadmap, examples, Docker configuration, tests, and agent-development guidance for the Infinitum name.
- Preserved all v0.1.4 memory, request-context, semantic-reinforcement, and incremental-topic behavior.

## 0.1.4

- Added a first-class request-context resolver for user, project, and CWD hints.
- Added canonical `x-context-user-id`, `x-context-project-id`, and `x-context-cwd` support plus configurable OpenCode, Headroom, and LiteLLM-compatible aliases, including OpenCode's `x-opencode-directory`.
- Added OpenCode-compatible session header resolution from `x-opencode-session`, `x-session-id`, and `x-session-affinity`.
- Added deterministic project-ID derivation from normalized CWD when no explicit project ID is supplied.
- Persisted request context on `events` and `requests`; existing databases migrate in place with nullable columns.
- Carried request context into asynchronous learning jobs and stored learned-memory origin/reinforcement context metadata.
- Added soft same-user / same-project / same-CWD retrieval affinity after the normal relevance threshold; memory remains globally visible.
- Added per-memory affinity diagnostics to search results.
- Stripped consumed identity/context aliases before ordinary upstream forwarding.
- Added optional canonical `x-headroom-*` forwarding from resolved context for Infinitum -> Headroom deployments.
- Added `GET /request-context` diagnostics and user/project filters to `GET /events`.
- Added debug response headers for resolved user/project identity and CWD-derived project status.
- Added migration, header-resolution, affinity, upstream-header, and API provenance tests.

## 0.1.3

- Replaced lexical-only reinforcement with guarded lexical + semantic equivalence.
- Reinforcement now requires exact memory type and topic compatibility.
- Added learner-proposed `reinforces_memory_id` targeting with deterministic validation.
- Explicit corrections/supersession can no longer be accidentally reinforced due to similar wording.
- Made reinforcement idempotent for already-attached source interactions so retries do not inflate `observation_count`.
- Added reinforcement decision metadata (method and match scores) for debugging/audit.
- Fixed explicit `MemoryRetriever.search(..., limit=N)` so it actually returns at most `N` results; this bounds the learning prompt to the intended nearby-memory count.
- Added tests for semantic reinforcement, type/topic guards, targeted reinforce hints, supersession precedence, idempotent observation counting, and retrieval limits.
- Expanded the roadmap with first-class `memory_observations` / evidence weighting and independent-source semantics.

## 0.1.2

- Replaced per-interaction full-topic summary regeneration with incremental topic-summary maintenance.
- Added durable `topic_updates` dirty state.
- Added coalescing/debounce and immediate threshold-triggered summary scheduling.
- Existing summaries now update from changed records plus a bounded context sample.
- Initial topic summaries bootstrap from a bounded recent active-memory sample.
- Dirty revisions are cleared only after successful summarization and are revision-safe if the same memory changes while a summary is running.
- Added dedicated topic-summary generation token cap.
- Added tests for coalescing and bounded incremental summary prompts.
- Expanded architecture/roadmap around three processing timescales: every interaction, incremental, and periodic deep consolidation.

## 0.1.1

- Added a separate background-learning timeout and bounded learning completion tokens.
- Improved learning timeout diagnostics.

## 0.1.0

- Initial global-memory OpenAI-compatible proxy prototype.

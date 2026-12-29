# Infinitum v0.7.0 Architecture

## Request path

### Python runtime

```mermaid
flowchart TD
    A[Client request + optional user/project/CWD headers] --> X[Resolve RequestContext]
    X --> B[Persist request + event provenance]
    B --> C[Build retrieval query from recent turn]
    C --> D[Hybrid memory retrieval + soft context affinity]
    D --> E[Topic-summary retrieval]
    E --> F[Remove superseded / deduplicate]
    F --> G[Token-aware context compiler]
    G --> H[Inject infinitum_memory block]
    H --> I[Forward to OpenAI-compatible upstream]
    I --> J[Stream or return response]
    J --> K[Persist assistant event]
    K --> L[Queue durable learning job]
```

### Go recording trial

[Startup](../cmd/infinitum/options.go) resolves flags, environment and YAML into one validated plan. The [server](../cmd/infinitum/serve.go) binds the API and any optional [MCP listener](GO_STARTUP.md#mcp-listener) before worker recovery. Both share a single database handle and cancellation context. [MCP](../internal/mcp/server.go) checks host, origin, optional bearer token and tool selection. Its [backend](../internal/proxy/mcp.go) reuses the live retrieval engine and reads active rows by ID. Chat, manual edits and job controls stay outside the MCP interface. MCP credentials never become provider credentials.

The Go runtime implements all application HTTP routes. [Local list handlers](../internal/proxy/pages.go) use stable SQLite keysets. Memory pages read their source links in the same transaction. Event pages release the connection before decompression. A generation number protects cached retrieval, embedding dimensions and session context.

[Manual edits](../internal/store/admin.go) require `--admin-writes` on a recorder. Creation validates immutable sources before embedding. It commits memory, source links, one sessionless observation, FTS and any valid vector together. A fresh store records completion of the empty legacy session backfill before adding sourced manual evidence. Existing unassigned sourced evidence requires migration first. Archival preserves the evidence and vector, removes the FTS row and clears any affected active summary. A [summary worker](../internal/store/summary.go) rechecks its bounded inputs after concurrent corpus changes so a late answer cannot republish archived material. Manual edits never enroll new model jobs.

The [writer switch procedure](GO_CUTOVER.md) uses separate stores and one writer at a time.

The [Go importer](GO_PORT.md#existing-databases) opens a private destination with the embedded schema and attaches the source read-only. Validation, copying, evidence backfills, FTS reconstruction and verification share one transaction. Publication happens after the connection closes and the standalone file passes a reopen check. No queue recovery, topic renaming or model calls occur during import.

The [Go recorder](GO_HTTP.md#record-chat-history) uses a dedicated current-schema database prepared by [`init`](GO_PORT.md#fresh-databases), `snapshot` or [`migrate`](GO_MIGRATION.md). It never creates a store during server startup. The foreground path records `requests`, `events` and `request_memories`. The recorder holds an exclusive SQLite connection for the trial. Each transaction ends before the next network call.

1. Validate and compile the request. Keep the caller's original messages separate from the injected prompt. A generated session ID supplies provenance only.
2. Commit the request, `request.received`, `message.user` and all selected links together. Each link retains the one-based rank, retrieval score and rendered token cost. Session cache hits reuse the same selection. Memory-off requests retain the transcript without links.
3. Persist private `memory.tool_call` events between rounds. Keep mixed-call evidence before filtering the client response. Strip memory echoes from derived text and preserve the original input array. Event content longer than 2,048 characters uses the same XZ format as Python.
4. Commit `message.assistant` before sending the final JSON or stream terminator. Partial streams are marked incomplete. A failed upstream HTTP request can leave the initial transaction without an assistant reply. Each received chat has its own ID, including client retries.

With no workers this completes recording. With `--job-workers`, the terminal transaction also stages references for eligible turns. [Create-only learning](GO_HTTP.md#learn-new-memories) adds new memories and evidence. [Evolution](GO_HTTP.md#evolve-existing-memories) can update or replace existing memories, including the associated indexes and topic invalidation. Evolution supports independent options for [summary refresh](GO_HTTP.md#refresh-topic-summaries), [maintenance](GO_HTTP.md#run-maintenance) and [consolidation](GO_HTTP.md#consolidate-topics). Python owns the live store.

[Queue handoff](GO_HANDOFF.md) is an offline operation on a new backup. It checks job ownership independently of worker startup and migration. Explicitly selected topic jobs retain their IDs and schedules. Enrollment, dirty revisions and audit records commit in one transaction. Existing claim and completion checks still apply at execution time. Chat learning enrollment remains tied to the original interaction.

### Context compilation

The compiled block is designed to be cache-stable. Within one session the block is pinned byte-for-byte and only invalidated when memory or topic state actually changes, tracked by a watermark over the memories and topics tables. The pin applies only when the client supplies a session id (session header or request metadata); a request without one is compiled fresh under a generated, provenance-only id and never enters the block cache. The memory message is injected immediately before the last user message by default (`context.inject_position: suffix`), leaving the system prompt and the conversation history ahead of it byte-identical for upstream prompt caches; `inject_position: prefix` restores injection after the leading system messages for strict chat templates; because the injected memory message uses the default `memory_message_role: system`, strict chat templates that raise on any system message not at index 0, or providers that reject mid-list system messages, must set `inject_position: prefix`. When `memory.tools_enabled` is on, the two drill-down tool definitions are exposed statically on memory-enabled requests unless the client defines tools with the same names, so the tools region never flickers between turns.
A topic-summary refresh that produces an identical summary does not bump the invalidation watermark; memory-write updates still do, by design.

Echo protection is deliberately asymmetric: raw `request.received` events keep exactly what the client sent, while derived interaction text used for later recording and learning has echoed `<infinitum_memory>` regions stripped so quoted context never re-enters memory. That split is intentional and should not be harmonized away.

### Relevance eligibility

Eligibility requires at least one genuine relevance signal (semantic, lexical, or topic) above `memory.minimum_relevance_score` (default `0.08`, set `0.0` to disable) before query-independent terms such as importance, confidence, and freshness can qualify a memory, with the high-importance goal/decision exemption unchanged. The same scorer, and hence the same gate, also backs the drill-down memory tools and `POST /memory/search`. The lexical phrase comparison is skipped on roughly 80:1 size-skewed inputs, where the mathematical bound proves it cannot change any score by 0.005 or more.

Temporal handling is view-scoped on the same path. `as_of` stays a pre-scoring eligibility filter (a hard window evaluated against an explicit date). `current` is now a post-scoring demotion rather than an eligibility gate: rows whose `valid_until` is already past remain in the candidate set and their final score is multiplied by `EXPIRED_FACTOR = 0.70` after the relevance gates, so naturally-expired facts are shadowed rather than lost and mis-dated static facts stay recoverable. `all` applies no temporal weighting and remains the retrieval-side default for the learner and the drill-down memory tools. A memory with no temporal columns set is unbounded and always eligible; supersession closes the superseded memory's `valid_until` at the moment of supersession. Known limitation: natural expiry (a `valid_until` date passing with no row write) moves no `updated_at` watermark, so a session-pinned context block reflects the demotion only at the next memory write or cache miss.

Retrieval does not read the whole store per request once a store grows. When the active-memory count exceeds `memory.full_scan_threshold` (default `500`) and `memory.minimum_relevance_score` sits at or above `0.08`, only a candidate shortlist is scored. Its arms are derived from the scorer's own gate arithmetic, so the shortlist is a superset of everything the full scan could pass the `0.08` relevance gate: an FTS5 text-match arm over all query terms (content and topic columns), a semantic-membership arm of rows whose cosine reaches the floor (model- and dimension-filtered; embedding reads are served through a watermark-guarded cache in both modes), a 4x non-whitespace length window over content plus the same window over topic — the derivation is that a zero-token-intersection gate clear requires SequenceMatcher ratio >= 0.4, which forces the longer normalized text to sit within 4x the shorter one, and each window's >8192-character OR-clause also admits the long rows the scorer's phrase cap cannot fully read — and a high-authority arm for goal/decision memories at importance >= 0.85. Below the threshold, below the floor, or whenever the shortlist degenerates (over the ceiling, an arm unavailable or erroring, or the union exceeding `max(full_scan_threshold, 3 * candidate_limit)`), retrieval runs the byte-identical full scan and logs a fallback WARNING at most once per (reason, watermark). Scoring, gates, weights, temporal handling, affinity-after-gate ordering, and tie-breaks are the same code on both paths, and the N7 scoped-eligibility filter will AND into candidate construction as a SQL predicate, never a post-ranking filter.

One honest limitation: the fast path is not unconditionally sublinear. On stores where the semantic-membership arm saturates the ceiling — for example an embedding model whose cosines between unrelated memories routinely sit above the floor — the union degenerates and the loud fallback runs (on slug-heavy topic stores above the ceiling, the topic-window arm can degenerate independently), until the retrieval-gate decision this surfaced lands. The wins that hold in both modes anyway are the batched sources loader, which removes the per-row sources N+1, and the bounded, watermark-guarded embedding reads. Sublinear candidate narrowing materializes on lexical-dominant stores. A full scan scores up to 50,000 active rows. Both runtimes probe one extra row. Debug searches on `/memory/search` include `X-Infinitum-Scan-Cap-Reached: true` only if the probe finds another row. Python batches context-affinity lookups in groups of 500 IDs to keep the queries within SQLite parameter limits. Progressive retrieval beyond this window remains [roadmap work](./ROADMAP.md).

## Server-side memory tool loop

With `memory.tools_enabled` and an injected memory block, the request path may run a transparent tool loop before responding:

```mermaid
sequenceDiagram
    participant C as Client
    participant I as Infinitum
    participant U as Upstream
    C->>I: chat/completions
    I->>U: augmented request (memory block + tool defs)
    U-->>I: tool_calls (infinitum_memory_*)
    Note over I: suppressed from client, audited as memory.tool_call events
    I->>U: follow-up request with tool results
    U-->>I: final answer
    I-->>C: final answer only
```

The loop runs on the foreground path while background learning stays on its usual path afterwards: learning is enqueued exactly once per HTTP request, at final completion. Intermediate rounds never reach the client or the assistant event stream. Each suppressed call is persisted as a `memory.tool_call` event whose metadata carries the reconstructed assistant message (including its `tool_calls`) as the audit trail. The loop caps at 4 rounds; any tool call naming a function other than the two Infinitum tools is terminal and forwarded verbatim. With the memory-namespace guard active, a round classifies on its tool-call structure rather than on content, so plain text sitting beside an Infinitum tool call suppresses the round and the loop continues instead of the text ending it. The same guard wires mixed-round stripping into every forwarded byte-yield site (accum replay, live tail, mid-round consume output, held-burst flush, and buffered/forced replays), so a forwarded stream carries no `infinitum_` bytes while `completed()` and the recorded events stay on raw bytes. The client-visible rule is visible text, invisible machinery: the client sees only its own tool calls, and client-defined names are always forwarded even when they begin with `infinitum_`.

## Storage model

```mermaid
erDiagram
    EVENTS ||--o{ MEMORY_SOURCES : supports
    MEMORIES ||--o{ MEMORY_SOURCES : derived_from
    MEMORIES ||--o| MEMORY_EMBEDDINGS : has
    MEMORIES ||--o{ MEMORY_OBSERVATIONS : supported_by
    MEMORY_OBSERVATIONS ||--o{ MEMORY_OBSERVATION_SOURCES : cites
    EVENTS ||--o{ MEMORY_OBSERVATION_SOURCES : evidences
    REQUESTS ||--o{ REQUEST_MEMORIES : injects
    MEMORIES ||--o{ REQUEST_MEMORIES : selected

    EVENTS {
      text id PK
      text session_id
      text user_id
      text project_id
      text cwd
      text request_id
      text event_type
      text role
      text content
      text metadata_json
      text created_at
    }
    MEMORIES {
      text id PK
      text memory_type
      text topic
      text content
      text status
      real importance
      real confidence
      int observation_count
      text superseded_by
      text valid_from
      text valid_until
      text observed_at
    }
    MEMORY_OBSERVATIONS {
      text id PK
      text memory_id FK
      text observed_at
      text session_id
      text evidence_type
      real evidence_weight
      real confidence
      text fingerprint
      text metadata_json
    }
    MEMORY_OBSERVATION_SOURCES {
      text observation_id FK
      text event_id FK
    }
    REQUESTS {
      text id PK
      text session_id
      text user_id
      text project_id
      text cwd
      text query
      text model
      text created_at
    }
```

### Event content compression

Event content longer than 2048 characters is stored transparently lzma-compressed (preset 1) in a `content_blob` BLOB column on `events`, behind a one-byte codec header, with the plain `content` column left empty for those rows. Reads reconstruct byte-identical content, so `GET /events` output is unchanged before, during, and after migration. The behavior is unconditional; there are no config keys. At this threshold most `message.*` rows compress too, not only the large `request.received` audit records (the originating issue's claim that the threshold keeps `message.*` untouched was wrong for its own size averages; harmless either way because the codec is lossless). Rows written below the threshold stay bit-identical to the pre-compression storage format.

On boot, a background maintenance task migrates pre-existing rows in bounded batches (at most 200 rows or 8 MB of raw content each, so the write lock is never held long enough to stall serving; idempotent and resumable via a cursor in the `meta` table), and separately sweeps finished background jobs older than 7 days out of the `jobs` table. Compression alone does not shrink the database file, so a manual `VACUUM` is recommended once, after the first boot on a large store, to reclaim the freed space; automatic VACUUM is intentionally not performed.

Two failure semantics are deliberate. A corrupt or foreign `content_blob` fails loud: decoding raises `ValueError` and `GET /events` returns a 500, rather than serving silently truncated audit data. And once compression has run on a store, do not downgrade to a pre-compression build: old builds read compressed rows as empty `content`. The data is intact in `content_blob`, and re-upgrading restores it.

## Request context and global-memory affinity

V0.2.0 introduces a first-class `RequestContext` containing nullable `user_id`, `project_id`, and `cwd`. The HTTP resolver accepts configurable canonical and compatibility aliases, including OpenCode's `x-opencode-directory`. An explicit project ID wins; otherwise a normalized CWD may produce a deterministic local project key. Chat Completions also recognizes OpenCode-compatible session headers (`x-opencode-session`, `x-session-id`, and `x-session-affinity`) when no explicit `x-infinitum-session-id` is supplied.

```mermaid
flowchart LR
    H[Incoming headers] --> R[RequestContext resolver]
    R --> P[(requests/events provenance)]
    R --> Q[Memory retrieval]
    Q --> G{Memory already globally relevant?}
    G -->|No| N[Reject from candidate set]
    G -->|Yes| A[Add bounded context affinity]
    A --> K[Rank / compile]
    R --> L[Async learning payload]
```

The affinity score is deliberately **post-relevance**. A matching project/user/CWD cannot rescue an unrelated memory; it can only reorder memories that already pass the normal global relevance threshold. A canonical memory receives affinity when any of its source events match the current request context. This lets repeated global memories accumulate provenance from multiple projects/users without forcing a scalar owner field onto the memory itself.

The current bonus order is configurable and defaults to project > user > exact CWD. This is convenience and retrieval quality, **not access control**. V0.2.0 still has one globally visible memory namespace and global topic summaries. Future scoped memory must enforce eligibility before vector/lexical ranking.

Consumed context aliases are stripped before normal upstream forwarding. When `request_context.forward_to_headroom` is enabled, Infinitum emits canonical `x-headroom-user-id`, `x-headroom-project-id`, and `x-headroom-cwd` from the resolved context.

Existing V0.1-V0.1.4 SQLite databases are migrated in place: nullable `user_id`, `project_id`, and `cwd` columns are added to `events` and `requests`. Old rows naturally remain context-less legacy/global evidence.

## Why event sourcing is kept

A memory database alone loses the distinction between historical observations and current derived belief. Infinitum therefore stores the raw interaction separately from the memory that the learner derives from it. A bad future consolidation pass can be corrected and memories can be rebuilt without losing the original evidence.

## Supersession

```mermaid
stateDiagram-v2
    [*] --> Active
    Active --> Active: reinforced
    Active --> Superseded: replaced by newer state
    Active --> Contested: conflicting evidence
    Active --> Archived: manual retirement
    Superseded --> Archived
    Contested --> Active: resolved
```

The current implementation creates the replacement memory first and only then marks validated old memories as superseded. Source events remain untouched.

Supersede validation is deterministic: the target must be active and must have been shown to the extractor. Implicit supersede additionally requires an exact topic match and lexical similarity at or above the configured floor. An explicit correction bypasses the topic gate and the similarity floor, but never the shown-set or active-status checks. Known limitation: in the flat global namespace, one project's memory can still supersede another's when topic strings and similarity align; scoped memory is the roadmap remedy.

## Reinforcement equivalence

V0.2.0 retains the V0.1.3 rule that retrieval and reinforcement are different decisions. Retrieval may be broad; reinforcement is a mutation and therefore requires stricter compatibility.

```mermaid
flowchart TD
    C[Extracted memory candidate] --> M[Retrieve nearby active memories]
    M --> T{Same memory type + exact topic?}
    T -->|No| N[Create distinct memory]
    T -->|Yes| X{Explicit correction / supersede?}
    X -->|Yes| S[Create replacement and validate supersession]
    X -->|No| L{High lexical equivalence?}
    L -->|Yes| R[Reinforce canonical memory]
    L -->|No| E{High semantic similarity?}
    E -->|Yes| R
    E -->|No| H{Learner reinforce hint + guarded score?}
    H -->|Yes| R
    H -->|No| N
```

The learner may return `reinforces_memory_id` for a memory from the bounded nearby set it was shown. That target is advisory only: the runtime still requires type/topic compatibility and enough lexical/semantic/retrieval evidence. Reinforcement records its decision method and scores in `metadata.last_reinforcement`.

`observation_count` counts distinct supporting learning interactions, not job executions. If the same source event IDs are replayed because a worker retries, reinforcement is idempotent and the count is unchanged. This is still a denormalized early-version measure; the roadmap defines a future explicit observation/evidence table.

## Multi-resolution memory

Detailed memories preserve useful granularity. Topic summaries compress clusters of active memories into current-state summaries.

```text
raw events -> detailed memory -> topic summary
```

At retrieval time, relevant topic summaries can be injected alongside a bounded number of detailed memories from the same topic. This is the first layer of hierarchical memory and becomes more important as the memory corpus grows.

### Incremental summary maintenance

Topic summaries are not regenerated from the complete topic after every interaction. V0.1.2+ persists changed memory IDs in `topic_updates`, coalesces bursts, and updates the existing summary from a bounded delta.

```mermaid
flowchart TD
    I[Completed interaction] --> E[Extract memory candidates]
    E --> M[Create / reinforce / supersede]
    M --> D[(topic_updates dirty set)]
    D --> Q{Enough changes?}
    Q -->|No| B[Debounce quiet period]
    Q -->|Yes| J[Summary job eligible now]
    B --> J
    J --> C[Current topic summary]
    J --> X[Changed memory batch]
    J --> S[Small active-topic sample]
    C --> U[Incremental summary LLM call]
    X --> U
    S --> U
    U --> T[(Updated topic summary)]
    U --> K[Clear only summarized dirty revisions]
```

The dirty set is revision-safe: if the same memory changes again while a summary call is running, the newer dirty revision is retained for a follow-up job. Initial topic creation uses a bounded bootstrap sample; subsequent updates do not grow with total topic size.

#### Go summary worker

The Go trial schedules only changes enrolled on the dedicated copy. The worker releases SQLite before calling the model. An edit can proceed during that call and changes the topic revision even under a frozen clock.

```mermaid
flowchart TD
    A[Commit memory and mark topic] --> B[Coalesce refresh job]
    B --> C[Claim due batch]
    C --> D{Enough active facts?}
    D -->|Yes| E[Request bounded summary]
    D -->|No| F{Same claim and revision?}
    E -->|Final text| F
    E -->|Empty answer| G[Use active facts]
    G --> F
    E -->|Request failed| H[Keep changes for retry]
    F -->|Yes| I[Commit result and acknowledge batch]
    F -->|New edit| B
    F -->|Lost claim| J[Discard response]
    I -->|More changes| B
    I -->|Text changed| K[Invalidate chat context]
```

The [Go worker design](GO_PORT.md#incremental-topic-summaries) explains enrollment, stale response handling, and why a summary update leaves vector and full-scan caches intact.

### Episodic lifecycle

Episodic memory (session-continuity records) is the one type with a bounded lifecycle, guarded by two deterministic mechanisms on opposite ends of its useful life. At apply time the learner runs a duplicate-skip guard: an episodic candidate that is near-verbatim (`memory.dedup_similarity`) to an active episodic memory in the nearby set that is still inside the `memory.episodic_retention_days` window (`updated_at` or a non-null `last_accessed_at` within it) is not created at all: zero mutations, no observation, no dirty topic, and a diagnostic meta counter (`episodic_skips_total`, surfaced on `GET /status`) ticks; explicit corrections and supersede proposals never route through the guard, and the raw events remain the record either way. Later, the same window drives retirement: the learning worker's tick (every 60 seconds, up to 200 rows per tick, no LLM call) archives active episodic rows whose `observation_count < 2` and whose `updated_at` and last access (the `COALESCE`d `last_accessed_at`/`created_at`, so never-injected rows are included rather than silently exempted) both fall outside the window. Retirement is a status flip through the existing archival machinery (`archived` rows leave injection, retrieval, and FTS; events are untouched per invariant 1), the affected topics are marked dirty so their summaries rebuild without the retired rows, and a topic emptied by retirement gets its summary cleared rather than left stale. Reinforced, recently touched, and non-episodic memories are exempt; `episodic_retention_days: 0` turns the pass off.

#### Go lifecycle worker

The [Go trial](GO_PORT.md#memory-lifecycle-and-maintenance) records fresh access times with injection links. Session reuse preserves the original timestamps. The first evolution worker performs bounded retirement and rotates between startup cleanup, event compression and vector backfill. It checks foreground activity between steps. The other workers continue to handle enrolled jobs. Network requests and compression run outside SQLite write transactions.

Archival and vector changes advance the corpus version, invalidating cached sessions, scans and vector coverage. Access updates preserve ranking caches. Final search hits refresh access timestamps before they reach the client or the learner. Archival preserves source events and observations, clears obsolete summary text and records each changed topic. The summary flag controls enrollment for refresh. See [maintenance diagnostics](API.md#go-maintenance-diagnostics).

#### Go consolidation worker

The [first evolution worker](GO_PORT.md#topic-consolidation) classifies nonempty active topics and selects at most one per sweep, ranking by changed count and then name. One SQLite statement produces both the selected name and the aggregate [eligibility snapshot](API.md#eligibility-snapshot). The worker publishes only the counts, settings and timestamp together with the sweep counters after the transaction commits. Status reads leave the snapshot unchanged and issue no additional eligibility query.

The worker claims enrolled jobs independently of new scheduling. Each proposal covers a bounded page. The worker releases SQLite before clustering and calling the model. The commit rechecks the page and ownership. Continuations use a new claim and share the worker with ordinary learning and summary tasks.

```mermaid
flowchart TD
    A[Idle sweep] --> B[Claim enrolled topic and read oldest active rows]
    B --> C{Still eligible?}
    C -->|No| D[Audit without advancing checkpoint]
    C -->|Yes| E[Cluster by type and similarity]
    E -->|No clusters| H
    E -->|Clusters| F[Request one proposal outside SQLite]
    F --> G{Claim and page still current?}
    G -->|No| I[Discard result and recheck on retry]
    G -->|Yes| H[Commit decisions, audit, checkpoint and job together]
    H -->|Full page with a merge| J[Queue continuation in that commit]
```

Conflicts keep both memories active. A merge keeps the survivor ID and all predecessor evidence. A change to canonical wording drops the old vector. When enabled, maintenance rechecks missing vectors after the commit. Summary invalidation prevents stale text from entering future chat context.

### Three processing timescales

- **Every interaction:** extract durable memories using the current interaction, a small nearest-memory set, and a bounded list of existing topic names to reuse verbatim when the subject matches. A proposed topic slug is then canonicalized deterministically onto the nearest existing topic at or above `memory.topic_canonical_floor` (digit-vetoed, count/age/lexicographic representative rule) before any gate sees it.
- **Incremental:** coalesce topic changes and maintain current topic summaries from deltas. This is implemented in V0.1.2+.
- **Periodic:** implemented at topic-level depth, opt-in via `learning.consolidation` (off by default, requires `learning.enabled`). A gated sweep inside the learning worker enqueues `consolidate_topic` jobs for topics whose churn since their checkpoint reaches `learning.consolidation_min_changed_memories`. The floor gates the enqueue SQL itself (`HAVING churn >= floor`), so sub-floor topics are never queued and their changes accumulate (at most one topic per minute, only while `learning.model` is set). Each pass re-checks the floor, then clusters a bounded working set deterministically, makes one bounded LLM proposal call, and applies merges only through the guarded reinforce/supersede primitives the learner already trusts; it records `consolidation.pass` / `consolidation.conflict` audit events and stamps a per-topic checkpoint in the meta table **only when the pass actually executed** (after the mutations, even at zero clusters), while a churn-floor no-op writes its event without stamping so pending sub-floor churn is never discarded. The topic summary is rebuilt through the existing dirty-marking path; oversized topics advance via explicit continuation passes that bypass only the churn floor. Cross-topic and corpus-wide passes remain roadmap work. Controls: [docs/CONFIGURATION.md](CONFIGURATION.md#periodic-consolidation-controls).

## Context budgeting

```text
model context window
- existing request/messages
- reserved output
- safety/free-context reserve
= available memory budget

memory budget = min(available memory budget, configured max_memory_tokens)
```

Memories are added in score order only while they fit. The runtime is designed to work with very large context windows without treating the context maximum as a fill target.

## Empty-output resilience for background learning

Background memory extraction and topic summarization are deliberately separate from the foreground response path. Reasoning-capable OpenAI-compatible models may consume their generation budget in reasoning tokens and return an empty final `message.content`. Some model servers also run automatic tool-call parsers and return `finish_reason="tool_calls"` with structured data in `message.tool_calls` even though Infinitum supplied no tools. V0.2.2 treats both cases as output-shape/learning-quality problems rather than blindly replaying work.

For extraction, normal assistant content remains preferred. When it is empty, Infinitum may recover tool/function arguments only when they already match the expected memory schema (`{"memories": [...]}` or one candidate-shaped object). Arbitrary tool calls are ignored. This preserves the deterministic mutation boundary: a tool-call transport does not gain any more authority than ordinary extraction JSON.

For topic summaries, Infinitum records non-content diagnostics, then creates a bounded deterministic summary from current active canonical memories. Detailed memories remain authoritative, so this fallback is safe and can later be replaced by the next successful incremental LLM summary. For interaction extraction, empty final content is logged and produces no candidates; the immutable interaction events remain available for future replay/consolidation tooling.
Because failed summary jobs leave `topic_updates` untouched, startup recovery scans dirty topics and recreates a pending summary job when no pending/running owner exists and the learning model can be recovered from configuration or prior job payload. This lets an upgrade recover topics that previously exhausted their retry count.

`learning.extra_body` allows deployment-specific background controls such as `tool_choice: none` and disabling thinking on compatible servers exposing such controls. These extensions apply only to learning calls; Infinitum still fixes the learning model/messages, forces non-streaming mode, and enforces configured token caps.

## Deferring learning under upstream contention

When the learning model shares an upstream with the answering model, background extraction can steal throughput from user-facing requests. `learning.skip_when_upstream_busy` (default true) adds a best-effort gate between the two (set it false to disable).

The mechanism is a small in-process counter (`ActiveRequestCounter` in `runtime.py`) incremented only around foreground upstream calls in the Chat Completions proxy route; retrieval and compilation time are never counted. The non-streaming path increments around the request and completion-recording block, and the streaming path hands the byte iterator to a counted wrapper so the decrement runs on normal exhaustion, client disconnect, and error paths alike. The current value is exposed as `active_requests` on `/health`.

When the flag is on, `LearningWorker` checks the counter before `claim_job()`. If any foreground request is in flight, the worker claims nothing, sleeps for one `poll_interval_seconds` in a stop-interruptible way, and tries again on the next poll. Deferred jobs are skipped, never failed: no attempt count is consumed and the durable queue keeps the work until the proxy goes idle. With `learning.upstream_idle_grace_seconds` (default 5) above zero, deferral extends until the counter has been idle for that long, because the counter also stamps a `last_busy` monotonic timestamp on every effective increment/decrement and any new foreground request restarts that window; setting it to 0 disables the grace period.

This is single-node best-effort scheduling, not a coordination protocol. A request that starts just after the check overlaps one poll, which is harmless. The decrement saturates at zero, so even a leaked increment cannot permanently starve learning. Already-running jobs are not preempted, and the learner's own upstream calls bypass the counter by design, so a busy worker can never deadlock itself.

# API reference

The HTTP surface, request-control headers, and the server-side memory-tool contract. Configuration keys live in [./CONFIGURATION.md](./CONFIGURATION.md); mechanism internals in [./ARCHITECTURE.md](./ARCHITECTURE.md).

## OpenAI-compatible endpoints

### `POST /v1/chat/completions`

Supports normal and streaming Chat Completions. Unknown request fields are preserved and forwarded upstream.

### `GET /v1/models`

Transparent upstream passthrough.

## Runtime endpoints

### `GET /health`

Returns service and feature status.

### `GET /status`

Read-only consolidated diagnostics: everything `/health` reports, plus store, queue, consolidation, and episodic-skip counters. Same trust level as `/health` (no authentication, no state mutation, not a security boundary).

Example excerpt from a recorder at `http://127.0.0.1:8789/status`.

```json
{
  "status": "ok",
  "runtime": "go",
  "read_only": false,
  "recording_enabled": true,
  "mcp_enabled": false,
  "memory_enabled": true,
  "learning_enabled": true,
  "embeddings_enabled": true,
  "fts_enabled": true,
  "active_requests": 0,
  "store": {
    "active_total": 2385,
    "active_by_type": {"episodic": 941, "decision": 616, "lesson": 306},
    "active_topics": 1744,
    "episodic_share": 0.39,
    "created_7d": 263
  },
  "jobs": {"pending": 3, "running": 1, "failed": 0},
  "consolidation_7d": {"passes": 42, "no_ops": 30, "merges": 2},
  "skips": {"episodic_total": 7}
}
```

`store` counts only active memories (`episodic_share` is the episodic fraction of actives, `created_7d` memories created in the last 7 days). `jobs` is the durable queue by state. `consolidation_7d` aggregates `consolidation.pass` events from the last 7 days (executed and no-op passes, plus total memories merged). `skips.episodic_total` is the lifetime count of episodic duplicate-skip guard hits; it is a best-effort diagnostic (a retried learn job can re-count a skip), not a precise ledger.

For a whole-store inventory use [`handoff --check`](GO_HANDOFF.md#read-the-inventory) after stopping the recorder. Go's live summary and consolidation queues count enrolled work. An unenrolled job can block scheduling even when a live queue reports zero pending jobs. The offline command introduces no HTTP route.

#### Go runtime counters

`/health` and `/status` include `runtime`, `recording_enabled`, `admin_writes_enabled` and `read_only`. Go reports durable `jobs.pending`, `jobs.running` and `jobs.failed` even with workers off. These totals include unenrolled jobs. Worker-specific counts such as `jobs.failures` describe this process. `store.active_total` matches `active_memories`. `skips.episodic_total` and `consolidation_7d` reflect stored history.

`GET /status` reports `topic_selection` as `relevance` (default) or `frequency`. It identifies the configured [topic suggestion policy](GO_STARTUP.md#compare-topic-suggestions). Check `learning_enabled` separately.

Both endpoints report `mcp_enabled`. When enabled, `/status` also includes `mcp.tools`, `mcp.max_results`, `mcp.external` and `mcp.auth_required`. [MCP requests](GO_STARTUP.md#try-it-locally) go to a separate listener, by default `POST http://127.0.0.1:8790/mcp`. It exposes only the selected search and lookup tools. The API port and its permissions remain independent.

#### Go summary diagnostics

In [evolution mode](GO_HTTP.md#evolve-existing-memories), `GET /status` reports `topic_summaries_enabled`. When true, `jobs.summaries` contains the following fields. No topic names, prompt text or provider response bodies are exposed by these counters.

| Field under `jobs.summaries` | Meaning |
| --- | --- |
| `queue.pending`, `queue.running`, `queue.failed` | Enrolled Go refresh jobs in each persistent state. Pending includes delayed jobs. |
| `queue.dirty` | Outstanding enrolled memory changes, including changes retained after failure |
| `queue.recovered` | Interrupted refresh claims requeued at this startup |
| `done` | Successfully processed batches, including skips below the minimum size |
| `written` | Batches that changed stored summary text |
| `fallbacks` | Completed batches using deterministic active facts |
| `stale` | Responses discarded after a new edit to the same topic |
| `lost_claims` | Results discarded because the worker no longer owned the lease |
| `retries`, `failures` | Attempts rescheduled after errors and attempts ending in terminal failure |

Counters outside `queue` restart at zero. A completed batch may have more work queued. For a quiet test, check that pending, running and dirty counts all reach zero and inspect failures separately. See [the local exercise](GO_HTTP.md#check-a-refresh).

#### Go maintenance diagnostics

In evolution mode `GET /status` reports `maintenance_enabled`. The [maintenance trial](GO_HTTP.md#run-maintenance) adds `jobs.maintenance`. Counts restart at zero. Persistent checkpoints and changes remain in SQLite. These fields contain no prompts, memory IDs or provider response bodies.

| Field under `jobs.maintenance` | Meaning |
| --- | --- |
| `accesses` | Active memory timestamps advanced by committed fresh injections |
| `retirement` | `disabled`, `pending`, `idle` after a completed check, or `failed` until the next periodic attempt |
| `retirement_runs`, `archived` | Successful checks and episodes archived |
| `cleanup`, `compression`, `backfill` | Independent startup states of `pending`, `running`, `done` or `failed`. Backfill can also be `disabled`. |
| `purged_jobs`, `compressed_events` | Completed Go jobs removed and legacy events converted |
| `embeddings_backfilled`, `backfill_stale` | Vectors committed and candidates skipped after a concurrent change |
| `failures` | Failed maintenance steps, including provider errors. Check the phase states and `jobs.store_errors` for store failures. |

A running server can report `status: ok` during a failed sweep. Restart the same copy after fixing a failed startup pass. A completed backfill describes a single pass. Later edits can create new gaps.

#### Go consolidation diagnostics

In evolution mode `GET /status` reports `consolidation_enabled`. In all modes, `consolidation_7d` shows `passes`, `no_ops` and `merges` from the last seven days of consolidation audit events, including legacy history. The [Go trial](GO_HTTP.md#consolidate-topics) also reports `jobs.consolidation`.

| Field | Meaning |
| --- | --- |
| `queue.pending`, `queue.running`, `queue.failed` | Durable Go-enrolled jobs by state, including delayed retries under pending |
| `queue.recovered` | Interrupted Go claims requeued on this startup |
| `sweeps`, `enqueued` | Completed eligibility checks and new scheduled topics |
| `passes`, `no_ops` | Committed pass events and the subset that left the checkpoint untouched |
| `clusters`, `merged`, `conflicts` | Candidate groups, committed merges and recorded conflicts from model proposals or [deterministic checks](GO_PORT.md#conflict-checks) |
| `skipped` | Ineligible statements and discarded proposal entries |
| `continuations` | Follow-up jobs created after merges on full pages |
| `stale`, `lost_claims` | Changed snapshots and attempts that lost ownership |
| `retries`, `failures` | Attempts rescheduled and attempts that ended in terminal failure |

Process counts reset on restart. The separate `consolidation_7d` rollup survives. A zero-merge pass may still have advanced the checkpoint. Inspect `consolidation.pass` and `consolidation.conflict` on a stopped private copy for details. Conflict events can contain memory text. Status reports counts only.

##### Eligibility snapshot

With consolidation enabled, `jobs.consolidation.eligibility` is `null` until the first successful sweep. It describes the most recent successful sweep **before** its one possible enqueue. Even when a job finishes immediately, the selection remains visible until the next sweep. Use `queue` for current Go work and `passes` for completed passes. Restarting resets the snapshot. A failed sweep leaves the last successful snapshot intact and increments `jobs.store_errors` during normal operation.

| Field | Meaning |
| --- | --- |
| `as_of` | UTC scheduler time at selection. With `--now` the scheduler starts at the supplied instant and advances for leases and sweeps. |
| `min_changed`, `interval_seconds` | Effective configuration for this sweep |
| `active_memories` | All active rows at selection, including those without a name |
| `topics`, `singleton_topics` | Distinct nonempty active names and the subset with one row, including recent checkpoints |
| `max_changed_outside_interval_with_multiple_memories` | Largest changed count among named, multi-row topics outside the interval, including busy ones. Zero if none changed. |
| `eligible_at_min_changed` | Counts at hypothetical thresholds `2`, `4`, `6`, `8`. Each retains the interval, two-row minimum and busy-topic exclusions. No writes or model calls arise from these estimates. |

Each nonempty topic contributes to the **first matching** row below. These six counts sum to `topics`. A change is an active row created or updated strictly after the last consolidation checkpoint. With no checkpoint all ordinary dated rows count.

| Field | Test |
| --- | --- |
| `interval` | Checkpoint newer than the interval cutoff |
| `one_active_memory` | One active row after the interval check |
| `below_min_changed` | Fewer changed rows than `min_changed` |
| `already_queued_go` | A pending or running job has Go enrollment, even if an unenrolled one also exists |
| `blocked_by_unenrolled_job` | Only pending or running jobs without Go enrollment, such as copied legacy work |
| `eligible_now` | Available for new scheduling at the configured threshold |

A job can block selection even if its retry time is in the future. A busy topic below the configured threshold counts under `below_min_changed` and remains excluded from all projections. A continuation uses its existing job and can run with zero newly eligible topics. See [trial examples](GO_HTTP.md#explain-an-idle-sweep).

### Go management routes

Go serves lists, detail, search and request context on both snapshots and recorders. `GET /events` decodes compressed content after releasing the SQLite connection. A page may end before the requested limit near 64 MiB of event data. Follow `X-Next-Cursor` until absent. Use the returned opaque value directly, since JSON escaping can differ.

Manual mutations are disabled by default (405). Enable `serve --record-db FILE --admin-writes` on a trusted listener. There is no built-in authentication, user isolation or per-project access control. This option does not start workers.

- A create requires string content. The defaults are `fact`, topic `general`, importance 0.5 and confidence 1.0. Use JSON numbers in [0,1], an object for metadata and at most 1,000 distinct existing event IDs. Invalid fields or unknown or duplicate sources return 422. A store still requiring legacy session attribution can return 409 for sourced manual entries. [Migrate a copy](GO_MIGRATION.md) first.
- Each successful create records one `manual_admin` observation with null session. The detail response includes the earliest source time. The service embeds outside the transaction and can fall back to lexical retrieval. A retry after an ambiguous response can create a second memory. Check the list before retrying.
- DELETE archives the row, removes its FTS entry and keeps evidence and embeddings. Go also clears an affected active topic summary so archived text cannot survive through the old summary. An in-flight summary must recheck its inputs before publication. Neither mutation schedules a new learning job. A missing ID returns 404.
- Use the documented response fields and HTTP status codes. The binary exposes no framework-generated documentation routes.

### `GET /memory`

Lists memories. Optional `status` query parameter.

### `POST /memory`

Manually inserts a memory.

```json
{
  "memory_type": "goal",
  "topic": "runtime",
  "content": "Build an effective persistent memory layer for LLMs.",
  "importance": 1.0,
  "confidence": 1.0
}
```

### `POST /memory/search`

```json
{
  "query": "database choice",
  "limit": 20
}
```

Optional temporal parameters:

```json
{
  "query": "database choice",
  "temporal_view": "as_of",
  "as_of": "2024-03-15"
}
```

`temporal_view` selects how temporal information is applied: `"current"` (default; rows whose `valid_until` is already past are kept and their scores demoted to 0.70×, applied after the relevance gates rather than excluding them, so mis-dated static facts stay recoverable via shadowing), `"all"` (no temporal weighting), or `"as_of"` (a hard pre-scoring window filter: rows whose validity window covers `as_of`, an ISO date or datetime; a date-only value counts as 00:00:00 UTC that day). An `"as_of"` view without an `as_of` value, an unparseable `as_of`, or an unknown view string returns HTTP 400.

### `GET /memory/{id}`

Returns memory plus provenance event IDs. The response also carries an `observations` array: the memory's first-class evidence records, ordered by `observed_at` (fields: `id`, `memory_id`, `observed_at`, `session_id`, `evidence_type`, `evidence_weight`, `confidence`, `fingerprint`, `metadata_json`, `source_event_ids`). Memories predating the observations ledger carry weight-0.5 `legacy` rows derived from their source events.

### `DELETE /memory/{id}`

Archives the memory rather than destroying historical events.

### `GET /events`

Inspects immutable events. `session_id`, `user_id`, and `project_id` can be supplied to filter.

### `GET /request-context`

Returns the user/project/CWD context resolved from the current request headers. This is a diagnostic endpoint and does not authenticate the caller.

### `GET /topics`

Lists generated multi-memory topic summaries.

### Listing and pagination

`GET /memory`, `GET /events`, and `GET /topics` paginate by cursor. Pass the `X-Next-Cursor` response-header value back as the `cursor` query parameter to fetch the next page; the cursor is an opaque, server-stateless position hint, not a security token. A present `X-Next-Cursor` header means more rows exist; its absence means the walk is done. Passing `offset` (any value, including `0`) returns HTTP 400 by design — the parameter used to be silently ignored, which re-served page 1 forever, and that was the old trap. Rows are ordered by `updated_at DESC` (events: `created_at DESC`) with an `id` tiebreaker (`topic` for topics), so page boundaries are stable across requests. Caveat: the walk is not a snapshot — if a row's sort timestamp changes mid-walk, that row can appear again in a later page or shift position; the walk is duplicate-stable for stable populations only.

## Per-request control headers

Internal headers are stripped before forwarding upstream.

```text
X-Infinitum-Memory: off
X-Infinitum-Learning: off
X-Infinitum-Session-ID: my-session-id
# Also accepted: X-OpenCode-Session / X-Session-Id / X-Session-Affinity
X-Infinitum-User-ID: example-user
X-Infinitum-Project-ID: infinitum
X-Infinitum-CWD: /home/example/project
X-Infinitum-Parent-Session-ID: parent-session-id
# Also accepted: x-parent-session-id
X-Infinitum-Debug: true
```

`X-Infinitum-Learning` has three states:

- `off` / `false` / `0`: never learn from this request, whatever the config says;
- an explicit `on` / `true` / `1`: always learn from this request, outranking the sub-session skip below;
- absent or an unparseable value: the config decides, via `learning.skip_subsessions` (see [CONFIGURATION](./CONFIGURATION.md)).

A global `learning.enabled: false` outranks all of it. In every state the request is still recorded as events; the header governs only whether background learning runs afterward.

`X-Infinitum-Parent-Session-ID` (bare alias: `x-parent-session-id`) marks the request as a sub-session of a parent session. When `learning.skip_subsessions` is on (the default), sub-session requests are recorded and receive memory retrieval and injection exactly like any other request, but they never trigger learning; an explicit `X-Infinitum-Learning: on` overrides this. Both header forms are stripped before upstream forwarding, like all internal headers. OpenCode sends the alias automatically for task-tool subagents in releases after 2026-08.

`X-Infinitum-Debug: true` adds response metadata such as the number of detailed memories injected, token budget used, resolved user/project IDs, and whether project identity was derived from CWD. It intentionally does not return the full CWD in response headers.

## Memory drill-down tools

The compiler injects a bounded memory block per request. When the model needs more than that block shows, optional read-only tools let it drill deeper. The tools are enabled via `memory.tools_enabled`; see [CONFIGURATION](./CONFIGURATION.md).

When enabled, Infinitum appends two function tools to the client's tool list on every memory-enabled request, as long as the client has not defined a tool of the same name:

- `infinitum_memory_search(query, limit)`, a ranked search over active memories (default limit 10, max 50);
- `infinitum_memory_get(memory_id)`, full current content plus provenance source event ids for one memory.

The tool definitions are exposed statically on memory-enabled requests unless the client defines tools with the same names, so the tools region never flickers between turns.

The tools use the same scorer as injection, so results are ranked identically. They read the same global namespace, and request user/project/CWD context stays a soft affinity, never an access-control filter.

### Transparency

The tool loop runs server-side and is transparent to the client: intermediate tool-call rounds never appear in the client's response or stream, and the client sees only the final answer. The one caveat is plain model text on streaming responses: under the default `memory.stream_reasoning: live`, a round's visible output can reach the client as it streams, including reasoning deltas and even a plain-text preamble the model emits alongside an internal memory lookup, while that lookup itself runs server-side. Infinitum's own tool-call structures stay invisible even in a round where such text sits beside the call: visible text, invisible machinery. That transparency is unconditional for memory-named tool calls: a hallucinated `infinitum_*` call is answered server-side and never forwarded, per the parser-hazard note below.

### Rounds, forcing, and synthesis

Up to 4 tool rounds run per request. If the model keeps calling the memory tools past that cap, Infinitum makes one final forced answer round: its own tool definitions are removed and the standard `tool_choice: "none"` parameter is sent, so OpenAI-compatible servers with automatic tool-call parsers must answer in text instead of re-emitting the tool calls, and the server-side transcript carries an explicit instruction to answer now from the gathered tool results, so a model that was mid-planning cannot end the turn with a dangling "Let me check..." line.

If a server ignores `tool_choice` and the forced round still comes back blank, both the streaming and non-streaming paths synthesize an assistant answer from the already-gathered tool results, leading with `Based on the retrieved memories:`, rather than forwarding a null-content message or a dangling tool call. A tool loop that runs out of rounds with every round suppressed ends the same way, with a synthesized answer instead of silence.

### Event recording

Suppressed rounds are recorded as `memory.tool_call` events, and rejected calls are recorded the same way with a `rejected` provenance flag plus the exact instructive result the model was told, and forward-stripped calls from a mixed terminal round are recorded alongside them with a `stripped` provenance flag and are never answered; only the final assistant message becomes an assistant event.

### Debug counters

With `X-Infinitum-Debug: true`, the response carries `x-infinitum-memory-tool-calls` with the round count and, when calls were rejected or forward-stripped, `x-infinitum-memory-tool-rejects` with the combined count. On streaming responses these two counters instead arrive as SSE comment lines after the final `[DONE]` in the stream body; comment lines are ignored by SDK parsers that stop reading at `[DONE]`, so treat them as proxy- and log-visible. Non-stream responses keep the headers.

## Latency edges

Streaming reasoning is controlled by `memory.stream_reasoning`. In the default `live` mode, model reasoning deltas stream out immediately while the rest of a round is held only until Infinitum can tell whether it is a memory tool call; `buffered` holds everything back until that decision. Tool calls and results are never forwarded in either mode, though a round's plain text and thinking may be visible in the stream under `live`. With memory tools enabled, a round's plain text no longer short-circuits that decision, since the round is classified on its tool-call structure, so in `buffered` mode an answer round is held until the upstream finishes generating it (a slower first token there, the price of not leaking tool bytes); the default `live` mode streams answer content incrementally and is unaffected.

Each tool round is a full extra upstream round-trip. A long loop multiplies upstream latency and a client-side timeout can fire mid-loop.

If your upstream rejects or mishandles tool definitions, turn the flag off; requests then behave exactly as before.

## Parser-hazard note

Some upstreams run automatic tool-call parsers and emit tool calls on their own. A call to an `infinitum_*` name that Infinitum did not expose this request is rejected server-side: the model receives an instructive tool result listing the memory tools that actually exist, and the loop continues without the client seeing anything. That covers names Infinitum never had, such as `infinitum_retrieve`, and also Infinitum's own names when an upstream prompt-cache diff drops the tool definitions mid-conversation. Any other foreign name stays terminal and is forwarded to the client, except that any `infinitum_`-prefixed call the client did not define is dropped from the forwarded response, so the client sees only its own tool calls: visible text, invisible machinery now holds for mixed rounds too, where a memory lookup sits beside a client tool call. Names the client defines belong to the client: a client tool is forwarded even if its name starts with `infinitum_`.

See [../README.md](../README.md) for the product overview and [./ARCHITECTURE.md](./ARCHITECTURE.md) for how these behaviors are implemented.

# Try the Go proxy alongside Python

Keep Python running on its existing database. Point one test client at `http://127.0.0.1:8789/v1`. Go can read a private snapshot, record history, prepare jobs, [create new memories](#learn-new-memories) or [evolve existing memories](#evolve-existing-memories). Evolution supports independent flags for [summary refresh](#refresh-topic-summaries), [maintenance](#run-maintenance) and [consolidation](#consolidate-topics). Manual memory writes are [opt-in](#manage-memory). See the [writer switch guide](GO_CUTOVER.md) before promoting a trial. Choose exactly one database input.

| Serve option | Database | Chat history |
| --- | --- | --- |
| `--source FILE` | Creates a temporary backup of a live source | Read-only |
| `--snapshot FILE` | Opens an existing standalone backup | Read-only |
| `--record-db FILE` | Opens a [newly initialized store](#start-empty) or a dedicated writable copy | Appends requests, events and injection links |

The step-by-step examples use the default `manual` profile with no Go runtime overrides. To save your usual arguments, use the [startup settings](GO_STARTUP.md) and add `--check` before the first run. For a full recorder use `--profile full`. Optional [MCP access](GO_STARTUP.md#mcp-listener) works with all three database inputs and stays read-only. When an option is set in YAML or the environment, omit it from the command only if you want to inherit that setting. To override it use `--flag=false`.

## Start the trial

From a checkout, run `make go-build` with Go 1.26 or newer. For release archives, [verify the package](GO_CUTOVER.md#install) before extraction and substitute the extracted executable for `./build/infinitum` below.

Use the **host paths** to your SQLite file and YAML. Export any variables the YAML references in the same shell. Check that `upstream.base_url` points directly at the trusted model gateway with its API prefix, typically ending in `/v1`. Pointing it at either Infinitum instance can cause duplicate injection, unexpected writes or a loop. Docker service names may need to be replaced with addresses the host can reach.

```sh
./build/infinitum serve --source "$HOME/infinitum.db" \
  --config /path/to/your/config.yaml --timings
```

- `--source` opens the source in SQLite read-only mode, takes an online backup including committed WAL data and closes the source before listening. Normal SQLite WAL coordination files can appear beside the source. Allow space for the database in a private local temporary filesystem with hard-link support. Set `TMPDIR` if needed. Progress appears every ten seconds while copying.
- To reuse a stable, complete backup, replace `--source` with `--snapshot /path/to/backup.db`. Never pass a live database to this option. The file must stay unchanged and have no WAL, SHM or journal sidecars. Go leaves this file in place.
- `--config` takes precedence over `INFINITUM_CONFIG`. Without either, the upstream defaults to `http://localhost:4000/v1` and embeddings are off. Go ignores the YAML server address and database path. Queue settings take effect only with `--job-workers`. The default tokenizer is `fallback`. Use `--tokenizer cl100k_base` to match Python installations using that vocabulary.
- Keep the default `--listen 127.0.0.1:8789` on a trusted host. This trial has no client authentication or TLS. A container's loopback address belongs to the container. Start with a client running on the host. Requests can send queries to the embedding provider and retrieved memory to the upstream model. Use only approved endpoints.

For scripted comparisons only, `--now 2026-12-24T18:00:00Z` freezes retrieval time and locally generated timestamps. Add `--test-ids` to assign deterministic request IDs. The first scripted chat gets `req_0001_00001`. Searches and model listings use a separate counter. Leave both options off for normal trials.

## Start empty

To start a **new empty** Go trial without installing Python, use a new path in a private directory. For existing history, use [a current copy](#record-chat-history) or [upgrade a legacy file](#upgrade-an-existing-database). If you already have a trial, reuse its `--record-db` path directly.

```sh
trial="$HOME/infinitum-go-trial"
install -d -m 700 "$trial"
./build/infinitum init --out "$trial/empty.db"
./build/infinitum inspect --snapshot "$trial/empty.db"
```

Expect zero counts, an empty jobs object and `fts5: true`. Initialization fails if the destination or any SQLite sidecar already exists. Choose another path or confirm which existing store you intend to resume. Keep all sidecars intact. Never replace a missing historical database with an empty one to silence a path error.

Start the trial after a successful initialization. Use the same command for restarts. This example enables recording only. The opt-in learning flags also work with this store.

```sh
./build/infinitum serve --record-db "$HOME/infinitum-go-trial/empty.db" \
  --config "$HOME/infinitum.yaml" --timings
```

## Upgrade an existing database

For older layouts or a recovery rehearsal, follow the [migration and rollback guide](GO_MIGRATION.md). Stop any recorder holding the source first. Use `migrate --source FILE --check` for a compatibility and queue report. With `--out NEW_FILE` in place of `--check`, the importer builds a verified copy suitable for `--snapshot` or `--record-db`. Leave the original file available for rollback. Already using a current trial? You can restart it directly.

## Review copied jobs

Run [`handoff --check`](GO_HANDOFF.md) on a stopped trial before switching writers. Prefer draining the queue with the original owner. For untouched Python summaries and initial consolidations, the separate handoff command can enroll reviewed work on a new copy. Server flags alone do not transfer ownership. Keep unenrolled chats with their original owner.

## Record chat history

**Use a separate copy.** The file passed to `--record-db` is modified in place. Never point it at the live Python database. The YAML database path does not select the recording file. The copy contains existing history plus new original messages, model replies and tool evidence. Treat it as sensitive data. Keep the trial directory private.

Create the copy once, using the existing Python schema. The backup command refuses to overwrite a file. Stop any existing Go trial using the same port first.

```sh
install -d -m 700 "$HOME/infinitum-go-trial"
./build/infinitum snapshot --source "$HOME/infinitum.db" \
  --out "$HOME/infinitum-go-trial/history.db"
```

To start or resume the trial, run just the following command. Do not recreate the backup on restart.

```sh
./build/infinitum serve --record-db "$HOME/infinitum-go-trial/history.db" \
  --config "$HOME/infinitum.yaml" --timings
```

Go takes an exclusive SQLite lock for the lifetime of the process. Close other connections to the **copy** before starting. If a process exits unexpectedly, keep the database and its SQLite sidecars together and restart with the same recording command. Stop Go cleanly before offline inspection.

Chat responses include `X-Infinitum-Mode: record` and `X-Infinitum-Request-Id`. Check `/status` after the chat example below. Counters start at zero on every process start, while stored rows survive restarts.

| Counter | What to expect |
| --- | --- |
| `recorded_requests` | One per chat successfully recorded before forwarding |
| `recorded_events` | Two initial events, then any private tool events and the terminal assistant event |
| `recorded_assistant_events` | Includes partial streams with `stream_complete=false`. Upstream HTTP failures leave the initial events only on the first round. |
| `recorded_injections` | Actual memory links, including cached session selections. Zero for a memory-off chat. |
| `recording_failures` | Should remain zero. Check storage, permissions and free space if it rises. |

A failed initial write stops forwarding. A later recording failure returns an error before a successful JSON response or emits a stream error if streaming has started. Check the request ID before retrying because the model may already have run. Test IDs repeat on restart, so use them only with fresh disposable databases.

Press Ctrl+C to release the database. Check the persisted totals without printing message contents.

```sh
./build/infinitum inspect --snapshot "$HOME/infinitum-go-trial/history.db"
```

These totals include the original backup. To return to Python, restore the client's original URL. Go trial records stay in the copy. No history or jobs are synchronized to the live database.

## Manage memory

`GET /memory`, `/topics`, `/events` and `/request-context` are available in all modes. Test on a private store. The following commands display potentially sensitive data.

```sh
url=http://127.0.0.1:8789
curl -fsS -i "$url/memory?limit=2&status=active"
curl -fsS "$url/topics?limit=2"
curl -fsS "$url/events?limit=2"
curl -fsS -H 'X-Infinitum-Cwd: /work/demo' "$url/request-context"
```

To test manual creation and archive, stop the recorder. Restart it with `--admin-writes` added to its existing `--record-db` command. The flag is independent of worker and learning options. In a second terminal run this against the disposable trial only.

```sh
set -e
url=http://127.0.0.1:8789
id=$(curl -fsS -H 'Content-Type: application/json' \
  -d '{"topic":"test","content":"Bluejay staging uses Podman Quadlet."}' \
  "$url/memory" | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')
curl -fsS "$url/memory/$id"
curl -fsS -X DELETE "$url/memory/$id"
curl -fsS "$url/memory/$id"
```

Check for a `manual_admin` observation with a null session and then `status=archived` with evidence retained. Use [the API notes](API.md#go-management-routes) for validation, cursor and cache behavior. Omit `--admin-writes` on restart to disable these mutations.

## Prepare learning jobs

Stop the earlier Go recorder and reuse the same dedicated trial copy. Add `--job-workers 1` to enable background preparation. The default is zero workers. The flag accepts up to 16 workers, requires `--record-db` and refuses to start if the YAML sets `learning.enabled: false`. Read-only modes never queue work. Start with one worker because the recorder shares a single SQLite connection.

```sh
./build/infinitum serve --record-db "$HOME/infinitum-go-trial/history.db" \
  --config "$HOME/infinitum.yaml" --timings --job-workers 1
```

Send one [complete chat](#test-recall-and-streaming) without a parent session. Let the proxy sit idle for about seven seconds with the default settings. Check the local counters.

```sh
curl -fsS http://127.0.0.1:8789/status | python3 -m json.tool
```

Expect `jobs_enabled=true` and `learning_enabled=false`. An eligible chat adds one to `jobs.enqueued`. When preparation finishes, `jobs.published` and `jobs.queue.pending_learn_interaction` increase by one. The latter includes pending jobs from the original backup. In this preparation-only mode, **pending is the expected endpoint.** Go makes no background model calls and creates no memories. Previous chats recorded with workers off are never backfilled. Add `--learn-new` to [continue past pending into extraction](#learn-new-memories).

| Field under `jobs` | Meaning |
| --- | --- |
| `workers` | Number of preparation workers |
| `enqueued`, `published` | New staged jobs and completed preparations since launch. A restart can publish more jobs than it enqueued. |
| `recovered` | Interrupted preparations returned to the queue at startup |
| `retries`, `failures`, `store_errors` | Retries scheduled, terminal preparation failures and worker storage errors this run. Expect zero on a healthy copy. |
| `queue.staged`, `queue.preparing`, `queue.prepare_failed` | Stored preparation rows waiting, in progress or out of retries |
| `queue.pending_learn_interaction` | Stored complete learning inputs waiting for a learner |

**Controls.** A failed upstream request or incomplete stream creates no learning job. `X-Infinitum-Learning: off` skips job creation while keeping history. By default `learning.skip_subsessions` skips requests carrying `X-Infinitum-Parent-Session-ID` or `X-Parent-Session-ID`. Explicit `X-Infinitum-Learning: on` overrides that skip when workers are enabled. `X-Infinitum-Memory: off` affects retrieval independently. The prepared payload includes sanitized user and assistant text, event IDs, session and request context, plus current-turn tool results when present. Tool entries are capped at 1,200 characters each and 4,000 total. Treat the database as sensitive.

**Scheduling.** The default `learning.skip_when_upstream_busy: true` pauses new claims during foreground traffic and for `learning.upstream_idle_grace_seconds` (default 5) after launch or the most recent activity. Deferral consumes no attempts. Workers poll every `learning.poll_interval_seconds` (default 1) when idle. A failed attempt retries after 2, 4, 8 and 16 seconds with the default `learning.max_attempts: 5`. Higher limits cap delays at 60 seconds. `learning.timeout_seconds` defaults to 600. Workers can reclaim a stale lease after that timeout plus 60 seconds.

**Restart.** The final assistant event and the staged references commit together in the existing schema. Only Go processes `go_prepare_interaction` rows. It replaces each successful preparation in place with one pending `learn_interaction` and a fresh attempt count. Ctrl+C stops claims and allows five seconds for active work before cancellation. Restart with the same worker flag to resume unfinished preparations. Omitting the flag leaves those rows untouched. Existing Python jobs keep their status.

Before opening the trial copy with Python, let `staged` and `preparing` reach zero and check `prepare_failed`. Stop Go. A Python service with learning enabled can process **all** pending learning jobs on this copy, including ones from the original backup, and send their contents to its configured learner. To return your client to the original Python service, simply restore the original URL and leave the trial database separate. With `--learn-new` active, also let `pending_eligible_learn_interaction` reach zero before the handoff.

## Learn new memories

This milestone extends the trial past pending. Stop the recorder and restart it on the same trial copy with one more flag.

```sh
./build/infinitum serve --record-db "$HOME/infinitum-go-trial/history.db" \
  --config "$HOME/infinitum.yaml" --timings --job-workers 1 --learn-new
```

`--learn-new` is off by default and requires all three of a dedicated `--record-db` (never `--source` or `--snapshot`), a positive `--job-workers` count, and `learning.enabled: true` in the YAML. An incompatible combination is refused before any database is opened or mutated, naming the missing requirement. YAML keys or HTTP headers alone never enable extraction. `/status` reports `learning_enabled: true` only while this flag is active in the running process.

**Enrolment.** Only chats completed while the flag was on can ever be learned. Each one records its ownership, under a `go_learn_eligible|`-prefixed key, in the same transaction that stages its prepared reference, so eligibility survives a crash before or after publication. Claims consult only those rows, never a timestamp, ID prefix, status or payload shape. Pending, running, failed and completed `learn_interaction` jobs copied from a backup stay byte-identical and the copied backlog is never drained. A store restored from a pre-learning backup therefore under-learns rather than double-learns. Every consumed job ends `done` or `failed` with a fixed content-free reason, and an interrupted claim is requeued at startup with its eligibility intact. Restarts and retries cannot duplicate a fact: the accepted write set commits atomically with the job's terminal transition, fenced on the claim, so a taken-over worker's writes roll back entirely. If the corpus changed while a job was extracting, the commit re-runs the content duplicate checks against fresh state before inserting, so two competing jobs proposing the same fact also create exactly one row.

**Learning.** The worker extracts from the sanitized user and assistant text, request context and capped current-turn tool results that preparation already stored, queries nearby memories through the same retrieval engine, and calls the configured `learning.*` model (falling back to the chat's model, and to `upstream` for URL and key). It checks the request archive for provenance and capped tool results. It excludes injected memory blocks and hidden reasoning from extraction and never executes a returned tool call. Only genuinely new memories are created, with their evidence links, one session-attributed observation and a vector when embeddings are enabled. Correction, update, reinforcement and supersession proposals create no rows. A disabled or unavailable embedding service leaves a usable lexical memory instead of a failure, and a memory is never recreated to retry an embedding. A malformed embedding response — one that is not a single complete JSON document of finite, float32-representable numbers — is rejected before anything is stored: the create still lands as a usable lexical memory counted as degraded, and a foreground search that met the same bad response still answers with lexical hits and reports the embedding as unavailable rather than serving an empty or half-scored success. The foreground response never waits for this work.

**Controls.** The header contract from preparation is unchanged: explicit `X-Infinitum-Learning: off` wins over everything, then explicit `on`, then the parent-session sub-session skip under both header aliases. An incomplete or failed stream, or a chat without a usable final message, enqueues nothing, and private tool rounds never add jobs. `X-Infinitum-Memory: off` controls retrieval independently. On the same running process, a brand-new session immediately sees a committed memory in search, in `GET /memory/{id}` and in chat injection.

| Field | Meaning |
| --- | --- |
| `jobs.learning.done`, `created` | Terminal learns and memories actually committed by this process. A create that rolls back never counts, so `created` always equals the created rows in the store. |
| `jobs.learning.empty`, `invalid`, `duplicate`, `unsupported` | Candidates dropped as empty, unparseable output, duplicate-guard hits (decide-time checks and commit-time revalidation alike), and out-of-milestone operations, all counted apart |
| `jobs.learning.no_model`, `no_assistant`, `empty_final` | Terminal skips that never enter a retry loop |
| `jobs.learning.embedding_degraded`, `episodic_skips`, `lost_claims` | Vectorless-but-usable creates, including creates whose embedding response was rejected as malformed (the same rejection on a foreground query is counted in the top-level `embedding_failures` and reads back as `unavailable` in the `x-infinitum-embedding` header), deterministic episodic duplicate skips counted once whether the twin was a persisted row or a sibling in the same answer (counted in `duplicate`, listed apart as a diagnostic, never added twice), and commits refused by claim takeover |
| `jobs.learning.retries`, `failures` | Transport-style learn retries and terminal learn failures. A payload whose evidence does not match the recorded events is rejected before any model or embedding call, ending failed immediately with its own fixed reason rather than a retry loop. |
| `jobs.learn_recovered` | This runtime's own interrupted claims requeued at startup |
| `jobs.queue.pending_eligible_learn_interaction` | Pending learns owned by this runtime. SQL-derived, so it survives restarts, unlike every counter above |
| `learning_skips.*` | Mutually exclusive pre-enqueue skips per chat: `learning_off`, `subsession_suppressed`, `stream_incomplete`, `no_terminal_message` |

Queue counts persist in the store. The outcome, skip and recovery counters are per-process and read zero after every restart. No diagnostic or log line carries prompts, memory text, keys or raw provider errors, and provider-supplied strings such as returned tool names, finish reasons or usage values are reduced to counts and fixed categories before they could.

**Pause, resume and rollback.** Restart without the flag for preparation-only behavior: eligible jobs stay pending for this runtime or a later Python learner, and the same chats keep recording history. Restart with it to resume. Dropping the flag, or reverting the binary, is a complete rollback: memory rows are ordinary reference-schema rows that Python reads and retrieves normally, and the eligibility keys are inert to Python. The [parity lane](GO_PORT.md#reference-material-and-tests) rehearses that reopening, and `inspect` verifies Go-learned stores pass integrity and foreign-key checks.

## Evolve existing memories

Use `--learn-evolve` to create memories and update existing ones on a **dedicated copy**. This mode can change facts already present in the backup. Leave the live database with Python. Both learning modes require YAML `learning.enabled: true`, a positive worker count and a writable recording copy. Choose one learning flag. YAML and request headers alone cannot enable either mode.

From the checkout, build and take a fresh snapshot once. The snapshot command refuses to overwrite an existing file.

```sh
make go-build
install -d -m 700 "$HOME/infinitum-go-trial"
./build/infinitum snapshot --source "$HOME/infinitum.db" \
  --out "$HOME/infinitum-go-trial/evolution.db"
```

Stop any earlier trial on the same port. To start or resume the evolution trial, run the following command.

```sh
./build/infinitum serve --record-db "$HOME/infinitum-go-trial/evolution.db" \
  --config "$HOME/infinitum.yaml" --job-workers 1 --learn-evolve --timings
```

Point one client at `http://127.0.0.1:8789/v1`. Check `curl -fsS http://127.0.0.1:8789/status` for `learning_enabled` and `evolution_enabled` both true. Allow the configured idle grace and wait for the job to finish after each turn. Try a new test project, confirm its deployment method, add an operational detail and then state a correction. Ask a fresh session which method is current. A real model may choose different proposals. The [offline evolution check](GO_PORT.md#memory-evolution) exercises these transitions deterministically.

| Counter in `jobs.learning` | Meaning since process start |
| --- | --- |
| `created` | New active rows, including replacement rows |
| `reinforced` | Existing memories with additional evidence |
| `refined` | In-place refinements retaining the same memory ID |
| `superseded` | Prior rows linked to replacements. One successor can replace multiple rows. |
| `duplicate` | Skipped repeated evidence, redundant siblings or replayed changes |
| `episodic_skips` | Recent repeated episodes, also included in `duplicate` |
| `stale` | Changes skipped because the proposed target changed or a later turn supplied evidence before the rewrite |
| `embedding_degraded` | Embedding attempts that could not supply a usable vector |

A refinement keeps the original validity window. A correction preserves the predecessor and its sources. Inspect `GET /memory/{id}` for observations, validity and the `superseded_by` link. Active search and chat injection use current rows. Looking up a predecessor requires its ID.

Only jobs enrolled in this mode can evolve memories. Create-only jobs, preparation-only jobs and copied Python work retain their original permissions. The total pending count includes jobs from other modes. Check `jobs.queue.pending_eligible_learn_interaction` for pending work in this mode. Restart with the same flag to resume an interrupted evolution job.

To leave the trial, point the client back at Python and stop Go. Switching flags pauses pending jobs in the other mode. It does not undo committed changes. Keep the trial file separate. Nothing is synchronized back to Python. Recreate the trial from a fresh snapshot under a new filename if you need a clean baseline.

## Refresh topic summaries

This optional worker keeps topic summaries current as Go learns. It shares the evolution worker pool and the configured learning endpoint. A summary request can include information from several memories in the global corpus. Use a trusted model endpoint and a private trial copy.

Build once and create a new copy. If you already have a dedicated evolution copy, stop the earlier trial and use that path with `--record-db` instead. The snapshot command refuses to overwrite a file.

```sh
make go-build
install -d -m 700 "$HOME/infinitum-go-trial"
./build/infinitum snapshot --source "$HOME/infinitum.db" \
  --out "$HOME/infinitum-go-trial/summaries.db"
```

Start or resume the trial with both flags.

```sh
./build/infinitum serve \
  --record-db "$HOME/infinitum-go-trial/summaries.db" \
  --config "$HOME/infinitum.yaml" \
  --job-workers 1 --learn-evolve --topic-summaries --timings
```

Keep `learning.enabled` and `learning.topic_summaries` true. Both default to true. The CLI still requires explicit opt-in. Startup rejects `--topic-summaries` with `--learn-new` or without `--learn-evolve`. See [configuration and bounds](CONFIGURATION.md#go-topic-summary-settings).

### Check a refresh

1. Check `curl -fsS http://127.0.0.1:8789/status`. Expect `evolution_enabled` and `topic_summaries_enabled` to be true. Inspect [jobs.summaries](API.md#go-summary-diagnostics).
2. Using one client at `http://127.0.0.1:8789/v1`, give three distinct durable facts about the same new topic. Allow the learner to finish. Confirm it actually created three active memories under one topic. Repeating one fact usually reinforces that memory.
3. Leave the proxy idle. By default three distinct pending changes make a refresh due immediately. Smaller batches wait 60 seconds after the last change. The upstream idle grace still applies. Topics with fewer than three active memories consume the batch without calling the model. Check that `queue.dirty` drains and `written` increases for a new summary.
4. Correct one of the facts. Once the learning job commits, the obsolete summary should disappear. Once a new summary commits, a relevant follow-up in the same session can use the new text. Relevance and token budget still govern injection. A live model decides which memories to propose.

For a deterministic check, run `.venv/bin/python3 -m parity.summaries --binary build/infinitum` in the [development environment](GO_PORT.md#build-and-test). It uses temporary databases and local scripted endpoints. It needs neither your database nor a running model.

### Pause and recover

Restart without `--topic-summaries` to pause refreshes. Evolution can still clear stale summary text when a fact changes. Restart with both flags to resume owned work. The worker processes enrolled changes, including any [explicitly transferred](GO_HANDOFF.md#preview-a-specific-transfer) on a handoff copy. It leaves unenrolled Python jobs and unrelated older changes alone. Enabling the flag does not summarize every existing topic.

A model transport failure follows the learning retry budget. An empty answer uses a bounded fallback from active facts. A terminal failure leaves the changes pending for a future edit to the topic. Inspect `queue.failed` and `queue.dirty` together. A subsequent successful job can drain the dirty rows while the historical failed row remains.

For rollback, stop Go and return the client to Python on the original database. The trial never synchronizes changes back. A Python worker opened on a trial file can consume its pending jobs. Keep any reopening test on a further disposable copy.

## Run maintenance

Use a **dedicated trial copy**. This flag can change memories, vectors and the storage format of earlier events as soon as the first worker becomes idle. Confirm that `embeddings.model` matches the model you want. When embeddings are enabled, active memories missing that model go to the configured embedding endpoint. A successful response replaces a different model's vector on the copy. The original Python database stays separate.

Run the [offline checks](GO_PORT.md#memory-lifecycle-and-maintenance) first. Stop any Go trial on port 8789, then create a new copy once.

```sh
make go-build
.venv/bin/python3 -m parity.lifecycle --binary build/infinitum
install -d -m 700 "$HOME/infinitum-go-trial"
./build/infinitum snapshot --source "$HOME/infinitum.db" \
  --out "$HOME/infinitum-go-trial/lifecycle.db"
```

Start Go with the following command. Use this same command on restart to keep the copy and its checkpoints.

```sh
./build/infinitum serve \
  --record-db "$HOME/infinitum-go-trial/lifecycle.db" \
  --config "$HOME/infinitum.yaml" \
  --job-workers 1 --learn-evolve --topic-summaries --maintenance --timings
```

`--maintenance` requires `--learn-evolve`, an existing writable copy, positive worker count and `learning.enabled`. Omit `--topic-summaries` to leave changed topics dirty without scheduling refreshes. The [configuration guide](CONFIGURATION.md#go-maintenance-settings) lists the independent controls.

### Check maintenance

1. In another terminal, run `curl -fsS http://127.0.0.1:8789/status | python3 -m json.tool`. Expect `maintenance_enabled` to be true. Allow the configured idle grace. Check [jobs.maintenance](API.md#go-maintenance-diagnostics) for completed startup passes and any failures. Empty passes are normal on a current Python store.
2. Send a chat that retrieves memories in a new session. Check that `accesses` increases. Repeating the chat in the same session with `X-Infinitum-Retrieval: session` reuses the block without touching those rows again. A direct search also leaves access times alone.
3. Stop Go with Ctrl-C. Run `./build/infinitum inspect --snapshot "$HOME/infinitum-go-trial/lifecycle.db"` while the file is closed. Restart Go on that file and check that completed work stays complete. If backfill failed, check the embedding endpoint, model and dimensions before restart.
4. To pause maintenance, restart without `--maintenance`. Committed changes remain on the copy and already scheduled summaries follow their own flag. For a clean reset, create a new snapshot under a different name. Keep Python on its original database.

## Consolidate topics

**Use a new writable copy for the first trial.** The first idle sweep can send existing memory text to the configured learning model and merge rows already in the backup without waiting for a new chat. Python keeps its original store. Stop the previous Go trial before reusing its port.

Run the offline comparison first. Create the database and config copies once. Use a new directory name if these files already exist.

```sh
make go-build
.venv/bin/python3 -m parity.consolidation --binary build/infinitum
trial="$HOME/infinitum-go-consolidation"
install -d -m 700 "$trial"
./build/infinitum snapshot --source "$HOME/infinitum.db" --out "$trial/trial.db"
cp -n "$HOME/infinitum.yaml" "$trial/config.yaml"
```

In the copied YAML, edit the existing `learning` section. Preserve your endpoint, credentials and other settings. Set `model` to an ID served by the learning endpoint. This example assumes it exposes `qwen`.

```yaml
learning:
  enabled: true
  model: qwen
  consolidation: true
  consolidation_interval_seconds: 604800
  consolidation_min_changed_memories: 8
  consolidation_max_memories_per_pass: 60
  consolidation_max_tokens: 2048
```

Start or resume the trial with the same files.

```sh
trial="$HOME/infinitum-go-consolidation"
./build/infinitum serve \
  --record-db "$trial/trial.db" --config "$trial/config.yaml" \
  --job-workers 1 --learn-evolve --topic-summaries --maintenance \
  --consolidate --timings
```

`--consolidate` requires `--learn-evolve` with a writable copy, a positive worker count, memory and learning enabled, `learning.consolidation: true` and a nonblank `learning.model`. Summary refresh and maintenance are optional. Together they refresh affected topics and replace invalidated vectors when embeddings are enabled. Review [the maintenance scope](#run-maintenance) before enabling it.

### Check consolidation

1. Run `curl -fsS http://127.0.0.1:8789/status | python3 -m json.tool`. Confirm `consolidation_enabled`. Allow the idle grace, then check [jobs.consolidation](API.md#go-consolidation-diagnostics). The first worker schedules at most one eligible topic per minute. A recent Python checkpoint, a copied pending job or too few changes can leave `enqueued` at zero. A pass can complete with zero merges. See [how to explain an idle sweep](#explain-an-idle-sweep).
2. Use a fresh client session to check a changed topic. After stopping Go, inspect the copy locally. The following query shows the pass counts and conflicts without printing memory text.

```sh
sqlite3 -readonly "$HOME/infinitum-go-consolidation/trial.db" \
  "SELECT created_at, event_type, json_extract(metadata_json,'$.topic'),
          json_extract(metadata_json,'$.merged'), json_extract(metadata_json,'$.conflicts')
   FROM events WHERE session_id='consolidation'
   ORDER BY rowid DESC LIMIT 20"
```

3. Review a few survivor and predecessor pairs before trusting the model. The predecessor keeps its ID, sources and observations. Inspect `superseded_by` on the old row and `last_reinforcement` in the survivor metadata. Conflicts retain the original active rows.
4. Restart with the same flags to resume eligible Go jobs. Omit `--consolidate` to pause. A pause keeps completed merges. For rollback, return the client to the Python service on its original database. Never point both writers at the trial file.

### Explain an idle sweep

While the server is running with `--consolidate`, query it from a second terminal. The recorder holds an exclusive SQLite lock even between writes. Direct queries can fail with `SQLITE_BUSY`. Use the HTTP view while running and stop Go cleanly before any offline inspection. Never bypass the lock using an immutable view of a live database.

```sh
curl -fsS http://127.0.0.1:8789/status | python3 -c '
import json, sys
s = json.load(sys.stdin)
if not s.get("consolidation_enabled"):
    sys.exit("Consolidation is disabled")
print(json.dumps(s["jobs"]["consolidation"], indent=2))'
```

- `eligibility: null` means the worker has yet to finish a sweep. Allow the idle grace and check `jobs.store_errors` in the full status if the timestamp stops advancing.
- When `eligible_now` is zero, use the [six reason counts](API.md#eligibility-snapshot). Compare `singleton_topics` with `topics` for the overall distribution. Check `eligible_at_min_changed` before editing the configuration. These projections leave the running settings unchanged.
- If every topic outside the interval has at most six changed memories and `min_changed` is eight, no new topic can be scheduled. A smaller threshold could add work. It cannot combine topics, guarantee a merge or make a singleton eligible. The [roadmap](ROADMAP.md#topic-fragmentation-and-consolidation) gives the test procedure.
- A positive `eligible_now` can coexist with an empty queue. The snapshot describes selection before enqueue, while a worker may have already finished. Check `as_of`, `passes` and `failures`.

## Check the connection

In a second terminal, check the snapshot first and then the model gateway.

```sh
base=http://127.0.0.1:8789
curl -fsS "$base/status"
curl -fsS "$base/v1/models"
```

Expect `runtime` to be `go`. Only `--learn-new` or `--learn-evolve` sets `learning_enabled` to true. Only `--record-db` reports `read_only=false` and `recording_enabled=true`. The status check is local. A successful model listing tests the upstream connection. If your gateway requires client credentials, include your usual authorization header on model and chat requests. With `upstream.passthrough_authorization` enabled, a client bearer token takes precedence over `upstream.api_key`. Embedding calls use only `embeddings.api_key`.

For semantic retrieval, check `embeddings.enabled`, `embeddings.base_url` and the exact stored `embeddings.model` identifier. When enabled, `active_vectors_by_dimension` counts vectors for that model among active memories. For example, `{"1024":1939}` means 1,939 active memories have matching 1,024-dimensional vectors. An empty map means no stored model match.

## Test recall and streaming

Use one short question whose answer you know is in memory. Replace the sample model ID with one from the model list and edit the prompt in both requests.

```sh
curl -sS -i "$base/memory/search" \
  -H 'Content-Type: application/json' -H 'X-Infinitum-Debug: true' \
  -d '{"query":"Which database do reports use?","limit":3}'

curl -sS -iN "$base/v1/chat/completions" \
  -H 'Content-Type: application/json' -H 'X-Infinitum-Debug: true' \
  -d '{"model":"YOUR_MODEL_ID","messages":[{"role":"user","content":"Which database do reports use?"}],"stream":true}'
```

1. Check the top hits locally. `GET /memory/{id}` returns memory details and associated evidence. Keep these responses private.
2. Check `X-Infinitum-Memories-Injected` and `X-Infinitum-Memory-Tokens`. Expect a single final `[DONE]` in a complete stream. Retry with `"stream":false` for a JSON response. Repeat with `-H 'X-Infinitum-Memory: off'` as a control.
3. Try your usual project, user and session headers in one client. Session pinning stays in memory for up to 64 sessions and resets on restart. Test a follow-up question, a client tool and cancellation. Private memory tool calls are handled inside Go. With the guard enabled, use a single completion per request. Go permits four tool rounds before requesting a final answer.
4. Check `/status` again for full scans, fallbacks and embedding failures. Compare cold and repeated requests. An embedding status of `ok` means a usable vector with matching dimensions was returned. It does not guarantee a semantic hit. `unavailable`, `no-model-match` or `dimension-mismatch` can still yield lexical matches. A provider response that is not one complete JSON document of float32-representable numbers is rejected whole by the same shared decoder the learner uses — nothing partially decoded is stored or scored — so the search stays a usable lexical answer counted in `embedding_failures`, and no response is ever served as an empty success.

## Measure independent retrieval

To compare the first search with five further searches per prompt, start the proxy and run this optional Python 3 helper from the repository root or the extracted Linux archive.

```sh
python3 parity/scan_bench.py 'Which database do reports use?' 'Report storage'
```

The helper calls the local read-only `/memory/search` endpoint on port 8789. Use `--port` for a different port or `--rounds` to change the repeat count. Queries may go to the configured embedding provider. No chat completions are sent. The report prints timings, result counts and whether ordered IDs stayed consistent for each prompt. A stable list can still be empty. Test answer quality separately.

The first full scan prepares the snapshot's memory records, sources and text for reuse. Read `X-Infinitum-Scan-Cache` on debug requests or `scan_cache` in timing logs.

| Value | Meaning |
| --- | --- |
| `built` | This request paid the one-time cost of preparing the scan. |
| `hit` | This search reused the snapshot records and scored the current query. |
| `bypass` | A selective search fetched its own candidates directly from SQLite. |

A warm full scan still reports `full` and its original fallback reason. The cache retains records, source associations and up to 2 MiB of input text expanded into search indexes. Process memory includes the records and derived data structures, so it can exceed that input budget. Additional text is analyzed on demand. Query embeddings, topic scores, freshness and project or user matches remain specific to each independent search. A chat turn in `session` mode can skip retrieval altogether.

Only embeddings for active memories with the configured model participate in candidate selection. A full scan scores up to 50,000 active rows. When there are more, the proxy skips building the selective lookup indexes. Later selective searches go directly to SQLite and can still find rows beyond the scan window. Restart the proxy to discard the cache.

From a development checkout, run `.venv/bin/python3 -m parity.scan_scale` after `make go-build` to measure cold retrieval and five warm searches at 10,000, 25,000 and 50,000 rows. Each size gets a new local Go process and a disposable database. The fixture uses repeated text without embeddings, forces a full scan and checks that the last row remains the top hit. Use the live benchmark above for your own data.

## Interpret timings and stop

`--timings` logs request IDs, milliseconds and retrieval diagnostics without logging prompts or memory text. `embedding_ms` measures the embedding call, `retrieval_ms` measures local search and `compile_ms` measures the remaining context preparation work. `upstream_headers_ms` measures the first upstream response headers. `upstream_ms` includes reading responses and forwarding to the client, which can include backpressure. Use the final log line for aggregate times across tool rounds. Debug headers describe the state when headers are sent. Streaming tool counters can follow the final sentinel as SSE comments.

A full scan can be intentional for small stores. When a candidate limit forces a scan, inspect `X-Infinitum-Fallback` or the logged `fallback` value. For example, `saturated-content-length` means too many memories matched the content-length filter. For a debug search, `X-Infinitum-Scan-Cap-Reached: true` means active rows went unread. Exactly 50,000 rows is a complete scan. Go reports the same condition as `scan_cap_reached` in timing logs. Python logs a warning when the scan fills its window and includes `truncated=True` only if rows remain. Request bodies, buffered responses and guarded streaming rounds each have a 64 MiB limit.

Restore the client's previous base URL and press Ctrl+C. Normal shutdown removes the temporary backup created by `--source`. A forced kill can leave a private `infinitum-serve-*` directory in the temporary directory. Restart with `--source` for a fresh snapshot. Keep Python as the only writer on the original database.

# Infinitum Go port • chat recording and offline comparisons

Python owns the live database and learning. The optional [Go recorder](GO_HTTP.md#record-chat-history) appends foreground history to a dedicated copy. Its [opt-in job workers](GO_HTTP.md#prepare-learning-jobs) prepare Python-compatible learning inputs without changing the memory corpus. A further [flag](GO_HTTP.md#learn-new-memories), `serve --learn-new`, lets the same worker extract and create genuinely new memories from chats enrolled while it was active, still without reinforcement, refinement, supersession, topic summaries or consolidation. The Docker release path is unchanged. The Go binary can copy a live SQLite database, inspect the resulting standalone backup, retrieve evidence and memories, compile a context block, and prepare the first chat request. The [side-by-side trial](GO_HTTP.md) uses `serve` to forward live requests from a test client and retrieve from a private snapshot. Only `serve` contacts model endpoints. Use a separate filename for the comparison binary if the Python CLI is on your PATH.

## Build and test

From the repository root with Go 1.26 or later, Python 3.12, uv and Make installed, run the following commands.

```sh
make go-build
build/infinitum --help
uv sync --frozen --extra dev --extra tokenizer
.venv/bin/python3 -m pytest -q
make go-check PYTHON=.venv/bin/python3
```

`make go-linux` cross-compiles single-file binaries for `build/linux-amd64/infinitum` and `build/linux-arm64/infinitum` with CGO disabled. The binaries include SQLite, XZ and the optional cl100k_base vocabulary. No Python installation is needed to run them. Dependency installation and the Python tokenizer's first vocabulary load may need network access. All model traffic in the test suite is scripted locally.

## Try a store safely

Use an owner-only directory outside the repository. Set `source_db` to a database already on the Python reference schema. The snapshot command opens its source with SQLite `mode=ro` and uses the [online backup API](https://www.sqlite.org/backup.html), including committed WAL data. SQLite can use normal WAL coordination files at the source. The command writes a private temporary file on the destination filesystem, verifies it can be opened, and publishes it with a hard link that cannot overwrite an existing path. Use a local filesystem with hard-link support.

```sh
source_db=/path/to/infinitum.db
work=$(mktemp -d)
build/infinitum snapshot --source "$source_db" --out "$work/check.db"
build/infinitum inspect --snapshot "$work/check.db"
cat > "$work/input.jsonl" <<'JSON'
{"op":"search","query":"Which database do reports use?","limit":10,"temporal_view":"current"}
{"op":"compile","messages":[{"role":"user","content":"Which database do reports use?"}],"session_id":"trial"}
JSON
build/infinitum replay --snapshot "$work/check.db" --config config.example.yaml \
  --now 2026-12-24T18:00:00Z < "$work/input.jsonl"
.venv/bin/python3 -m parity.compare --binary build/infinitum --snapshot "$work/check.db" \
  --input "$work/input.jsonl" --config config.example.yaml --now 2026-12-24T18:00:00Z
```

Only use `inspect` and `replay` on a stationary, complete backup. They explicitly reject WAL, SHM and rollback-journal sidecars. A bare copy of a live main file can already be missing data, which sidecar checks cannot detect. Never replace a live database with a comparison copy. Store snapshots, inputs and replay output privately. They may contain the full interaction history, source IDs, embeddings and provider fields.

`inspect` streams each event through the decoder, validates vector lengths and finite float32 values, checks foreign keys, probes the FTS index when present and reports counts, job states and aggregate content hashes. It leaves job locks, last-access times, topics and schema alone. The presence of a running job demonstrates read preservation only. Recovery of interrupted jobs stays each runtime's own: a `serve --learn-new` process requeues only its own enrolled learn claims, and Python-owned jobs remain Python's to recover.

## Replay interface

One JSON object per input line produces one JSON result. Any bad operation, missing row, empty batch, invalid input, or undecodable record fails the process. Treat the entire run as failed even if earlier lines were printed. A run fixes the clock at startup unless `--now` supplies an explicit RFC3339 instant.

| Operation | Input fields | Output |
| --- | --- | --- |
| `event` | `id` | One decoded event, including its exact text and metadata |
| `memory` | `id` | Detail including source event IDs, observations and any supersession link |
| `search` | `query`, optional `limit` (1–200), `temporal_view` (current, all or as_of), `as_of` | Active memory rows, ordered scores and scan diagnostics |
| `compile` | `messages`, optional `session_id` | Original compiler block, ordered IDs, token accounting and injected messages |
| `prepare` | `body` with messages, optional `session_id` and `memory_off` | First-round upstream body, including eligible tool definitions and the request-specific hint |

`search`, `compile` and `prepare` accept an already resolved `context` object with optional `user_id`, `project_id` and `cwd`. These influence ranking only. Client header resolution and authorization stay outside this offline tool. The session LRU belongs to one immutable snapshot and process, with a 64-entry limit. A fresh process starts a cold comparison.

`replay` reads the retrieval-related subset of the existing YAML from `--config` or `INFINITUM_CONFIG`. An explicit `--snapshot` is always required. No connection is made to endpoints in the YAML. With `embeddings.enabled` set, supply the recorded query embedding as `vector` on each search or compile that needs retrieval. Use `[]` to model an unavailable embedding. Use the same model, input truncation and vector as the Python request. Choose `--tokenizer fallback` (default) or `--tokenizer cl100k_base` to match the installation.

`parity.compare` covers the first four operations. Run `.venv/bin/python3 -m parity.http_contract --binary build/infinitum` to compare `prepare` and both HTTP servers. The harness launches Python on loopback, seeds a disposable database and takes a backup for Go. It checks responses, reasoning, mixed-tool filtering and exact upstream request JSON against scripted endpoints. Python must retain its learning behavior for complete and incomplete streams. Go must leave the backup unchanged and create no sidecars.

## Reference material and tests

The [manifest](../parity/python-reference.json) pins [the Python comparison baseline at 0fc2b9c](https://github.com/aspotton/infinitum/commit/0fc2b9c8fb1888cd81e209e19eda9b021c17f69f). It fingerprints the runtime, configuration, test suite, scenario corpus, dependency lock and research bibliography. A mismatch stops comparison so a reference update can be reviewed independently. The optional [benchmark callback](../benchmarks/runner.py) copies state after seeding, after drained turns and after consolidation.

| Behavior to retain | Reference | Go implementation |
| --- | --- | --- |
| WAL, evidence ledger, XZ marker, vectors, FTS5 unicode61 | [database.py](../src/infinitum/database.py) | [store](../internal/store) |
| Defaults, interpolation and weights | [config.py](../src/infinitum/config.py) | [config](../internal/config/config.go) |
| Candidate union, evidence and temporal views | [retrieval.py](../src/infinitum/retrieval.py), [text.py](../src/infinitum/text.py) | [retrieval](../internal/recall/search.go), [lexical scoring](../internal/recall/text.go) |
| Session pinning, injection and token budget | [compiler.py](../src/infinitum/compiler.py), [tokenizer.py](../src/infinitum/tokenizer.py) | [compiler](../internal/recall/compile.go), [tokens](../internal/recall/tokens.go) |
| Tool names, collision handling and hint | [memory_tools.py](../src/infinitum/memory_tools.py), [OpenAI route](../src/infinitum/routes/openai.py) | [request preparation](../internal/chat/prepare.go) |
| HTTP forwarding, streaming and private tool calls | [OpenAI route](../src/infinitum/routes/openai.py), [tool tests](../tests/test_memory_tools.py) | [proxy](../internal/proxy), [HTTP comparisons](../parity/http_contract.py) |

- [Corpus checks](../parity/corpus.py) replay the [16 scenarios](../benchmarks/scenarios) on separate Python stores. Both languages then read each checkpoint under one clock. Search order, evidence fields, injected IDs, text bytes, message structure and token counts must match. Each numeric score has an absolute tolerance of 0.000001. A ranking reversal always fails.
- [Boundary checks](../parity/edges.py) exercise 500, 501, 5,001, 50,000 and 50,001 active memories with request context. They compare scan truncation and results in both languages, including a selective lookup after a truncated scan. Other checks cover semantic overflow, 3,072-dimensional vectors, ties, a shared session across two projects, compressed events, interrupted jobs and invalid data.
- [Database checks](../parity/db_diff.py) replay five scripted turns on disposable Python stores. Each checkpoint waits for learning and startup compression. The comparison verifies stored observation fingerprints against their evidence before normalizing IDs, compares decoded event text, and checks compression separately. A seeded change to one memory must be the first divergence.
- Run `.venv/bin/python3 -m parity.db_diff --binary build/infinitum` to include the Go request ID check. This runs in `make go-check`. It compares Go chat response headers against the recorded Python request IDs with search probes interleaved. Omit `--binary` for the Python checks alone. The learning scenario compares two Python runs. The [HTTP checks](../parity/http_contract.py) compare both live proxies.
- [Foreground recording checks](../parity/record.py) run with `.venv/bin/python3 -m parity.record --both-tokenizers` after `make go-build`. This is part of `make go-check`. Eight scripted turns compare requests, decoded events and ranked memory links across both languages. The harness checks that all other tracked Go tables stayed unchanged, restarts Go on the same file, runs offline inspection and reopens the copy through Python.
- [Learning checks](../parity/learning.py) run in `make go-check` or separately with `.venv/bin/python3 -m parity.learning --binary build/infinitum`. One scripted create-only scenario replays through the pinned Python runtime and through the Go binary with `serve --learn-new`, and the two stores then compare row by row across memory, source, observation, temporal, FTS and embedding data after integrity and foreign-key checks and two restarts that must preserve one memory and one observation each. The Go binary alone then walks the isolation, fault, cache and repair matrices: header precedence with seeded foreign rows that must stay byte-identical, held-learner, malformed, fenced, schema-shaped, timing-out, retry-exhausting, embedding-outage and competing-worker cases, full-scan versus shortlist ranking equality, scan-index reuse, pin invalidation on commit, zero-to-first-vector loading, and seeded-mutation negative controls that must make the probes fail rather than pass vacuously. The repair matrices regress the PR #69 findings at the layer they were reproduced: a true-overlap twin whose two extraction calls are provably in flight together and must still create exactly one memory with zero loser rows, crafted-payload rejection shapes that end failed with zero outbound calls, forced commit rollbacks where `/status` created must equal the stored row count at every checkpoint, a synthetic provider marker that must appear in no log line, status field or persisted reason, and SIGTERM over a held embedding at both the search-time and final interrupt points, each exiting inside the shutdown grace and converging exactly once after restart. A topic-summary call reaching the loopback fails the run, because both lanes stay create-only. Intentional differences are printed, not tolerated silently.
- [Job checks](../parity/jobs.py) run in `make go-check` or separately with `.venv/bin/python3 -m parity.jobs --binary build/infinitum`. Twelve chats exercise eligibility and streaming. The harness restarts Go with staged work, simulates two interrupted claims, verifies every field of seven learning jobs and uses Python to claim them. It also runs concurrent chats with three workers and checks retry exhaustion. [Store tests](../internal/store/jobs_test.go) cover rollback, contention and stale claims. [Worker tests](../internal/jobs/worker_test.go) exercise foreground deferral, backoff and graceful shutdown on a virtual clock.
- [Architecture](ARCHITECTURE.md), [configuration](CONFIGURATION.md), [API](API.md), [roadmap](ROADMAP.md), [research influences](REFERENCES.md) and [Docker deployment](DOCKER.md) remain authoritative for the current release. The port follows the earlier [Praector comparison approach](https://github.com/aspotton/praector/blob/c8f5325986fb879934a235e8839b09c2bb51da88/scripts/parity_check.py) and its [separate retirement commit](https://github.com/aspotton/praector/commit/ef2b0430a310faf540dea8d8c99dfc49600ed048).
- Storage dependencies include [modernc SQLite](https://pkg.go.dev/modernc.org/sqlite) and [XZ for Go](https://pkg.go.dev/github.com/ulikunitz/xz). The event format follows [Python lzma](https://docs.python.org/3/library/lzma.html). Logical event contents must match exactly, though compressors may produce different bytes.

## Memory extraction with `--learn-new`

The recording path keeps the [store](../internal/store/snapshot.go) non-goals: no migrations, no touching memories, no claiming Python jobs, no FTS rebuild. The learning phase narrows exactly two of them, deliberately and in writing: it creates memory rows with their sources, one observation and FTS entries where the index exists, and it claims `learn_interaction` jobs. It never writes schema, never heals or re-embeds existing rows, never merges, refines, supersedes or retires, and never claims a job it did not enrol.

**Ownership lifecycle.** A chat completed while `--learn-new` was active stores its job id in the existing `meta` table under a `go_learn_eligible|` key, inside the same transaction that stages the prepared reference, so eligibility survives interruption before or after publication. The claim predicate joins that record. Publication rewrites the staged row into a schema-identical `learn_interaction`, so ownership must never be inferred from an ID prefix, timestamp, status or payload shape, and a copied backlog stays untouched. Every consumed job ends terminal, done or failed with a fixed reason, so a Python process opened later never re-extracts it; a retry that fails returns to the queue with the usual capped backoff, and interrupted claims are requeued at startup with eligibility intact. A late worker cannot double-apply: the whole accepted write set commits with the terminal transition in one transaction fenced on the live claim.

**Duplicate exclusion across jobs.** The per-job commit fence protects one claim from takeover, not two jobs from racing into the same insert, and the reference has no cross-job guarantee either. Go adds one deliberately: each learn records the corpus generation its duplicate decisions were made against, and if that generation advanced by commit time, the fenced transaction re-runs exactly the same content rules as the decide-time guards (compatible-match plus the episodic retention arm, over the rows it just loaded) before inserting, skipping rows that now conflict. Because the revalidation reads only what the transaction can already see, no model or embedding call ever happens inside a transaction. The known residue, stated rather than tolerated: the commit-time arm is lexical by construction, so a pure-paraphrase semantic duplicate whose two jobs commit within the same narrow window remains the reference's probabilistic behaviour. The learning lane proves the overlap end to end, and a store-boundary test with a deterministic post-decide barrier proves the commit arm directly.

**Payload integrity.** A durable learn payload from a copied, restored or crafted store is untrusted data. Before any model or embedding call, on every path including after a restart requeue, Go checks it against the recorded events and requests rows: distinct source ids containing exactly one user event and the request's terminal assistant, one shared request and session across them, and payload texts byte-equal to the recorded sanitized content. A mismatch is rejected fail-closed — never reconstructed — ending the job failed with a fixed content-free reason and zero rows written anywhere. Ownership continues to come only from the namespaced eligibility keys. At startup for this mode, the full read-only schema validation completes before any recovery mutation, so a refused store is left byte-identical.

**Shutdown and cancellation.** The learner threads its job context through every model and embedding call, including the search-time query embedding reached through the retrieval engine's unchanged callback surface. A cancellation or shutdown deadline interrupts a held embedding HTTP call instead of waiting out its own timeout, and the interrupted claim stays running for the existing startup requeue, so the work converges exactly once after restart. A cancellation is never counted as an embedding degradation; ordinary outages still degrade to a usable lexical memory.

**Diagnostics divergence.** The empty-answer warning classifies an extraction response with counts, strictly typed numeric usage and a finish-reason category from a fixed allowlist only, mapping anything else to a constant. Python's `_response_diagnostics` ([learning.py](../src/infinitum/learning.py)) interpolates returned tool names and raw finish reasons; Go deliberately does not, because that data is provider-supplied. This is an intentional Go-stricter difference from the reference, kept out of logs and persisted reasons entirely, not a parity gap.

**Rollback and reopening.** Dropping the flag returns to preparation-only, and reverting the binary also works: the created rows are ordinary reference-schema rows and the eligibility keys are inert to Python. The learning lane checks `PRAGMA integrity_check` and `foreign_key_check` on Go-written files before Python opens them and then proves Python retrieves what Go learned. That gate is the compatibility statement; the Go and Python SQLite libraries are not assumed to be the same version.

### Disposable trial

To reproduce the whole loop end to end without real model endpoints or credentials, from a repository checkout:

```sh
uv sync --frozen --extra dev --extra tokenizer
make go-build
.venv/bin/python3 -m parity.learning --binary build/infinitum --keep
```

Everything runs against synthetic databases and scripted loopback endpoints; nothing is pushed, published or released, and no live database or credential is contacted. The lane first replays the scenario through Python as a create-only reference, then through the Go binary. Watch for the PASS lines in order: the reference lane, then the Go lane where session B already injects the fact learned in session A on the same running process, then store equality, integrity and Python reopening, then two restarts reporting one memory and one observation, then the matrices. `/status` deltas during the run: `learning_enabled` true only under the flag; `jobs.enqueued` and `published` move with each eligible chat; `jobs.learning.done` and `created` move when extraction finishes; `jobs.queue.pending_eligible_learn_interaction` returns to zero; the `learning_skips` counters absorb skipped chats; failure cases move only `retries`, `failures` or the named skip counters, never silently. Pause is a restart without the flag; resume puts it back; rollback is either of those plus restoring the client URL, since no memory write is destructive. A `--keep` run prints the directory holding the lane databases for `build/infinitum inspect` and offline inspection afterwards. For a real-gateway walkthrough of the same mode with your own model, follow the [learn-new trial](GO_HTTP.md#learn-new-memories) on a disposable copy instead.

## Before switching the live writer

1. Compare a representative private backup and recorded query vectors locally. Measure warm and cold latency separately from embedding and model time. The synthetic suite does not establish production speed or complete compatibility.
2. Exercise HTTP controls, streaming, cancellation and the private tool loop with real clients and models. Retain the [memory-tool tests](../tests/test_memory_tools.py) and independent HTTP checks. Preserve client fields, hide internal calls, and skip learning on incomplete streams.
3. Port the remaining [learner](../src/infinitum/learning.py) behaviors, reinforcement, refinement, supersession and archival first, then [consolidation](../src/infinitum/consolidation.py), maintenance and [recovery of active learning jobs](../tests/test_job_recovery.py) using separate writable test copies. The create-only extract branch already shipped behind `--learn-new`. Keep events immutable, preserve identifiers and deduplicate replayed evidence. Compare database changes after each turn and rehearse Python reopening a Go-written copy.
4. Only after these checks, stop the Python writer for one trial instance, take a fresh backup and run a single Go writer. Keep the Python implementation available through the rollback trial. Retire the old runtime separately.

Known limits on this branch include the 50,000-row full-scan cap, the direction-insensitive high score on the reversed call-routing example, and float rounding differences across hardware. The tool surfaces scan-cap and fallback diagnostics. Replay input is bounded at 16 MiB per line and decompressed event text at 64 MiB. The tool expects current-schema databases, common ISO dates and timestamps, and ordinary JSON chat payloads. It performs no migration or historical data repair.

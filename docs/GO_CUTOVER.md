# Running Infinitum Go and switching writers

The Linux binary includes SQLite, FTS5, event compression and tokenizers. It needs no Python environment. Keep the service on a trusted interface. Anyone who can reach it can read the global history, and enabling administrative writes allows them to change memory. Project, user and CWD headers supply retrieval hints only.

## Install

From a checkout, use Go 1.26 or newer and run `make go-build`. The executable is `./build/infinitum`. For a release, download the archive for your machine and `SHA256SUMS` from the same release. Linux x86-64 uses amd64. DGX Spark and other Linux aarch64 systems use arm64. For example, from a directory containing just the downloads for that version, run the following.

```sh
set -e
sha256sum --ignore-missing -c SHA256SUMS
tar -xzf infinitum-go-v*-linux-arm64.tar.gz
cd infinitum-go-v*-linux-arm64
./infinitum version
```

The archive contains the binary, this guide, [startup instructions](GO_STARTUP.md) and both example YAML files. The commands below assume `bin=./build/infinitum` in a checkout or `bin=./infinitum` in the unpacked directory. Set `cfg` to your trusted YAML. Preview the effective listener and SQLite selection with `serve --check` using the same settings as the real run. Export variables used by the YAML and ensure the model endpoints point directly at the intended providers. A proxy loop can duplicate requests and writes.

## Start with a separate database

```sh
bin=./build/infinitum
cfg="$HOME/infinitum.yaml"
trial="$HOME/infinitum-go-trial"
mkdir -p -m 700 "$trial"
"$bin" init --out "$trial/empty.db"
"$bin" serve --record-db "$trial/empty.db" --config "$cfg" --timings
```

Run `init` once. For existing history use a new SQLite snapshot or a migrated copy instead. The server requires an existing file. Keep the original and each copy separate. Only one writer may use each store. An online snapshot captures committed WAL data at a point in time. Later changes never synchronize automatically.

## Rehearse on a stopped copy

Run this from a checkout using the trial you want to verify. Stop the Go recorder and wait for it to exit. The Go recorder holds an exclusive lock. Never discard SQLite sidecars. The comparison uses Python 3.12, the pinned reference and a local scripted upstream. It runs both servers on temporary loopback ports with learning and embeddings disabled. Use a trusted machine with room for **three database copies plus WAL and temporary space**. The chosen work directory must support hard links.

```sh
set -e
make go-build
uv sync --frozen --extra dev --extra tokenizer
bin=./build/infinitum
trial="$HOME/infinitum-go-trial"
src="$trial/lifecycle.db"
"$bin" handoff --source "$src" --check
.venv/bin/python3 -m parity.cutover --source "$src" --work-dir "$trial"
```

Only the first SQLite backup reads the source in the rehearsal. SQLite may create coordination files. All server writes go to private copies that the helper removes on exit. Each offline command has a one-hour timeout, adjustable with `--timeout SECONDS`. Decoding large compressed histories can take several minutes. To rehearse with synthetic data only, run `.venv/bin/python3 -m parity.admin`.

- **Drained queue.** Review `by_type`, `go_interactions`, `running`, `pending_future`, `unresolved_jobs` and `dirty_updates`. The drill stops if any active or dirty work remains. Drain it with its owner. A plain check with zero active work requires no transfer. Historical failed rows remain visible and do not trigger a replay.
- **Expected result.** Go records a chat and a manually sourced fact. A second backup goes through full Python startup and an additional write. The helper compares decoded event and vector digests, counts, provenance, active and failed jobs, integrity and foreign keys. A restarted Go writer must read the Python write. Success ends with `PASS Go → Python → Go`.
- **Unexpected evidence count.** A legacy store may have memories without observations. Python can backfill those at startup. Run `"$bin" migrate --source "$src" --check` and review `missing_observations` and `run_session_backfill`. Use `"$bin" migrate --source "$src" --out "$trial/repaired.db"` with a new path, inspect the report and repeat the drill using the repaired copy. Investigate any remaining discrepancy before switching.
- **Unexpected job or digest change.** Keep the source stopped. Check for Python recovery, dirty topics or an inconsistent backup. Compare two new standalone snapshots with `inspect --snapshot FILE`. An inspection checks foreign keys and reads decoded content. It does not validate model quality.

## Exercise the actual clients

Use a disposable copy with approved model endpoints. Some maintenance and consolidation tasks can send existing memory text to the model and merge rows during idle periods. For a full trial, enable learning, topic summaries and consolidation in YAML with an explicit learning model. The [full profile](GO_STARTUP.md#how-settings-combine) enables the corresponding jobs. Use `--consolidate=false` to pause merges or `--maintenance=false` to pause maintenance. Add `--mcp` only for a trusted client that needs direct memory tools.

```sh
bin=./build/infinitum
trial="$HOME/infinitum-go-trial"
"$bin" serve --record-db "$trial/lifecycle.db" --config "$HOME/infinitum.yaml" \
  --profile full --timings
```

Adding `--admin-writes` allows manual create and archive independently of learning. Leave it off if your clients only need chat, search and diagnostics. From a second terminal, use the following checks.

```sh
./build/infinitum healthcheck
curl -fsS http://127.0.0.1:8789/status
curl -fsS http://127.0.0.1:8789/v1/models
curl -fsS -i 'http://127.0.0.1:8789/events?limit=1'
```

Point one client at `http://127.0.0.1:8789/v1`. Test a normal chat, two turns with one session ID, a new session, streamed cancellation, a private memory tool call and a client tool call. Verify that no private tool output escapes, canceled turns do not learn and a correction replaces the old fact on the next turn. Compare cold and warm retrieval against the previous build. Check `recording_failures`, `jobs.store_errors`, worker failures and queue counts before and after restart. Review real model decisions, summarization and consolidation on the copy. Investigate any new failures.

## Switch and roll back

1. Choose the single authoritative history. If Python and Go received different real traffic, resolve the divergence first. No command merges independent histories.
2. Pause new traffic, let in-flight chats finish and drain the original workers. Stop the writer. Run `handoff --check` and inspect all outstanding work. Keep the stopped source, matching executable, config and exact flags.
3. Take a fresh `snapshot --source FILE --out NEW_FILE`. Record the output of `inspect --snapshot NEW_FILE`. Keep this rollback point untouched. Create a separate working copy from it. Use `migrate` to a new file when upgrading an older schema. Check any expected repair differences before proceeding.
4. Start one Go writer on the working copy. Verify the model list, a known query, a recorded exchange, a clean restart and the durable job inventory. Route clients gradually and watch the error counters. Retain Python and the pre-switch backup during the observation period.
5. **Rollback after Go has accepted writes** requires preserving the newest history. Pause traffic, drain Go-owned work, stop Go, run `handoff --check` and snapshot the latest Go store. Inspect and rehearse that backup. Start Python on a fresh copy of it using `memory.database_path` in its YAML or the corresponding container mount. Verify a recent event and memory before restoring traffic. Never start Python with unresolved Go-specific work. Returning directly to an older backup discards later writes.
6. Keep a tested Python fallback through the observation period. Retire it only after operational sign-off, including real clients, restart, rollback and a release upgrade. Preserve the pinned reference for regression comparisons.

For details in a checkout, see `docs/GO_HANDOFF.md`, `docs/GO_MIGRATION.md`, `docs/GO_HTTP.md` and `docs/DOCKER.md`.

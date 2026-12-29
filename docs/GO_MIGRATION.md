# Upgrade an existing Infinitum database with Go

Use `migrate` to test an upgrade on a **new, private file**. It also accepts current stores, so you can rehearse recovery without finding an old database. Keep the original file and its writer configuration for rollback. Server startup never upgrades a store. These commands need no YAML, model, Python or running server.

| Task | Command |
| --- | --- |
| Create an empty trial | `init --out NEW_FILE` |
| Make a SQLite backup of a current store | `snapshot --source FILE --out NEW_FILE` |
| Check an existing store and count queued work | `migrate --source FILE --check` |
| Copy a supported store to the current schema | `migrate --source FILE --out NEW_FILE` |
| Decode the events and check the vectors of a standalone copy | `inspect --snapshot FILE` |

## Rehearse on a stopped trial

Stop the **Go recorder** with Ctrl+C and wait for it to exit. It holds an exclusive lock. Python can continue serving its own separate database. Use local storage that supports hard links. Allow space for a complete copy, its temporary WAL and any extra backups. Protect the directory like the original.

From the checkout, run the following in one shell. Substitute your existing trial path if different. If the source is missing, find the correct host path before continuing.

```sh
make go-build
bin=./build/infinitum
trial="$HOME/infinitum-go-trial"
src="$trial/lifecycle.db"
"$bin" migrate --source "$src" --check
```

Check the counts against the stopped trial. Review pending, running, staged and failed jobs before enabling any workers. If the layout is supported, create an independent destination.

```sh
work=$(mktemp -d "$trial/migration.XXXXXXXX") &&
out="$work/upgraded.db" &&
"$bin" migrate --source "$src" --out "$out" &&
"$bin" inspect --snapshot "$out"
```

Run `inspect` before opening the output with another SQLite client. It requires a closed file without sidecars. Decoding a long compressed history can take minutes. An interrupted inspection does not undo an already completed migration. If a current store has sidecars, use `snapshot` to produce a separate standalone copy for inspection. Leave SQLite sidecars in place.

For an older schema, use a consistent private backup made with the original writer's SQLite backup facilities. The Go `snapshot` command checks for current columns when publishing. Copying the main file alone while a WAL is active can lose committed rows.

## Read the report

- `--check` reports the source layout and counts. `--out` repeats the check within its own transaction and includes that result under `plan`. A moving source can change between commands. SQLite reads committed WAL frames at the start of each snapshot. Later commits stay on the source. Its read-only connection can create SQLite coordination files.
- `add_columns`, `create_tables` and `create_indexes` name gaps in the application schema. `source_fts5` tells you if the old index existed. The new store always rebuilds FTS5 from active memories. `fts5_rows` should equal `plan.active_memories`.
- `verified_source_rows` should equal the sum of `plan.source_rows` over the application tables. It excludes FTS shadow data and new backfill rows. Check `observations_added` against `plan.missing_observations`. `observation_links_added` counts restored links. `sessions_attributed` counts newly filled sessions. A second migration of the upgraded copy should report zero for all three.
- `jobs.pending_or_running_with_go_marker` counts rows with a Go enrollment key for that job type. Presence of a key alone does not establish a valid claim. The companion `pending_or_running_without_go_marker` includes legacy work. Their sum equals `pending + running`. The importer preserves leases, payloads, attempts, errors and markers. It never starts a worker, transfers ownership, retries or drops a job.
- Preflight runs SQLite quick and foreign key checks plus vector storage, dimension and event header checks. `inspect` additionally decodes event bodies and vectors. On a current source you can run `snapshot` and `inspect` on a separate baseline backup of the same stopped source. Compare `events_sha256`, `vectors_sha256`, jobs and counts with the upgraded output. Account for new observations, links and the session marker. A baseline from an earlier day may legitimately differ.

## Review surviving work

After `inspect`, check [job ownership](GO_HANDOFF.md) on the stopped copy. `migrate` preserves all queue records. `handoff --check` distinguishes existing Go modes, unassigned changes, failed jobs and work left with the original owner. Only the separate confirmed handoff command can transfer eligible topic jobs, and it always writes another new file.

## Exercise and roll back

After checking the output, try retrieval first. Use this just for the test client.

```sh
"$bin" serve --snapshot "$out" --config "$HOME/infinitum.yaml" --timings
```

In another shell, check status and a known query.

```sh
curl -fsS http://127.0.0.1:8789/status | python3 -m json.tool
curl -fsS http://127.0.0.1:8789/memory/search \
  -H 'Content-Type: application/json' -d '{"query":"Praector","limit":5}'
```

Check the active count, embedding groups, FTS and search results. The service may contact the configured embedding endpoint. Stop it with Ctrl+C. To exercise recording on a further copy, keep the validated output and start with workers off.

```sh
"$bin" snapshot --source "$out" --out "$work/record.db" &&
"$bin" serve --record-db "$work/record.db" --config "$HOME/infinitum.yaml" --timings
```

To roll back this trial, stop the test writer and resume the original command with its original file and client URL. Retain the trial for comparison. Writes made after the split stay on their own copy. Never run both writers on one database or assume that a Python restart will preserve queued work unchanged. A real cutover needs a separate plan for jobs and any writes made during the rollback window.

## Failure handling

A locked database usually means the recorder is still running. Unknown tables, indexes, triggers, views, altered constraints, incomplete ledgers, unsupported version markers and broken references stop migration. Preserve the input, identify its creating version and reproduce the layout on a synthetic fixture. Extend [the supported schema checks](../internal/store/migration_schema.go) and compare against Python before accepting another layout. Do not remove evidence or change version markers to force acceptance.

The destination directory must exist. The output and its sidecars must be absent. Choose a different filename if one already exists. Names ending in `-journal`, `-shm` or `-wal` are reserved. The final link publishes only a closed and reopened file. A failure before that link leaves the destination absent. After an interruption, check whether publication already happened before retrying. A forced kill can leave a private `.infinitum-db-*` directory beside the destination. Treat it as sensitive and incomplete. Confirm the owning process has stopped and identify its directory before discarding it. Never promote scratch files.

## Repeatable tests

Run from a [prepared checkout](GO_PORT.md#build-and-test). The standard [migration comparison](../parity/migration.py) is included in `make go-check`. Add `--interrupt` on Linux for the larger process test. It uses synthetic data, temporary files and two disposable child processes.

```sh
make go-build
.venv/bin/python3 -m parity.migration --binary build/infinitum --interrupt
```

The default comparison upgrades two fixtures independently through Python and Go, compares every application table and the active FTS rows, repeats the upgrade, tests retrieval and locking, makes a SQLite backup, then reopens it with Python's database and session backfill code. It leaves full Python runtime recovery disabled so workers cannot consume the jobs being checked. The extra drill interrupts two imports after writes reach the private WAL, checks that the source digest is unchanged and retries against the same destination. See also the [implementation notes](GO_PORT.md#existing-databases).

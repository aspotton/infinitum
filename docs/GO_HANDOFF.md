# Review queued work before switching writers

Use `handoff --check` to see which jobs still need attention. **Let the current owner finish its work whenever possible.** A copied Python consolidation can block a Go sweep for the same topic indefinitely. A pending chat may already have produced evidence before an interruption. Starting both writers risks processing that interaction twice.

Go can take over a narrow set of untouched topic jobs on a **new trial copy** after explicit review. No handoff flag starts workers or contacts a model. Ordinary `snapshot`, `migrate` and `serve` commands never grant this permission to copied Python work.

## Drain the original queue

1. Stop sending new chats to the instance. Keep its original worker settings and model endpoint available. Allow the idle grace, debounce and any retry delays to elapse. Watch `GET /status` until the active request count settles at zero.
2. On Python, watch `jobs.pending` and `jobs.running`. On Go, watch [preparation](GO_HTTP.md#prepare-learning-jobs), eligible learning, [summary](API.md#go-summary-diagnostics) and [consolidation](API.md#go-consolidation-diagnostics) counters. Match the original learning mode. An evolution worker cannot claim create-only work. A preparation-only worker can publish a pending chat that has no Go learner.
3. Stop the owner cleanly and wait for it to exit. The Go recorder holds an exclusive lock. Use a private current-schema database on the host. For a historical schema, [migrate a backup first](GO_MIGRATION.md). Keep the original and its configuration for rollback.

From a built checkout, run the following on the stopped trial.

```sh
bin=./build/infinitum
trial="$HOME/infinitum-go-trial"
src="$trial/lifecycle.db"
"$bin" handoff --source "$src" --check
```

Check output is aggregate JSON. No YAML, endpoint or credentials are needed. The source is opened read-only with committed WAL data visible. SQLite can create coordination files beside the source. Leave those files in place.

Run the [copy-only writer drill](GO_CUTOVER.md#rehearse-on-a-stopped-copy) after draining the queue. Its helper checks the private copy again before starting either server.

## Read the inventory

| Field | Interpretation |
| --- | --- |
| `by_type.*.go_owned` | Go preparation or work with matching enrollment. Workers still enforce the normal mode, payload and lease checks. |
| `go_interactions` | Breakdown of Go interaction work by `prepare_only`, `learn_new` and `learn_evolve`. Resume the original modes one at a time. |
| `by_type.*.drain_with_owner` | Unenrolled chats, attempted or locked jobs, model mismatches and consolidations with too few active memories. |
| `by_type.*.eligible` | Untouched topic jobs that passed the checks for this preview. |
| `by_type.*.selected` | Subset of eligible jobs explicitly requested by the flags. The default is zero. |
| `by_type.*.review` and `reasons` | Ambiguous ownership, inconsistent dirty data, unsupported formats or unknown active jobs. Preserve them and investigate with the original runtime. |
| `by_type.*.failed` | Historical failures, including failed preparations. They are never retried by handoff. Completed jobs are omitted. |
| `running` and `pending_future` | Overlapping counts for active leases and pending jobs scheduled after the check time. An old lease alone never grants permission. |
| `unresolved_jobs` | Active jobs left outside Go ownership after the proposed selection. Includes eligible jobs left unselected. |
| `dirty_updates`, `selected_updates`, `unassigned_updates` | Persistent summary changes, those selected, and those still lacking an unambiguous Go assignment after the proposed handoff. |

If `unresolved_jobs` and `unassigned_updates` are both zero on a plain check, **skip the transfer**. Review failures and resume any existing Go work in its matching mode. A zero backlog says nothing about request parity, model quality or the safety of switching production traffic.

For remaining work, prefer a drain on the original writer, then repeat the stopped check. Investigate stuck work on a disposable backup. Python recovery can requeue running jobs without consulting Go's markers. Never point it at an active Go trial or assume it will selectively process only Python jobs. Avoid deleting jobs, resetting attempts or adding enrollment keys by hand.

## Preview a specific transfer

Select only the required types. This example uses a configured learning model named `qwen`. Substitute your exact model ID. Selection covers **all eligible jobs** of each requested type matching that ID.

```sh
"$bin" handoff --source "$src" --check \
  --adopt-summaries --adopt-consolidation --model qwen
```

A job must be pending with zero attempts, no lock or previous error, canonical UTC timestamps and exactly the initial Python `topic` and `model` payload fields. The type and topic need a unique active owner. An unreadable target can block transfers of that type. Go leaves running jobs, retries, continuation pages, failed rows, unknown types and chat learning permissions untouched.

- `--adopt-summaries` requires existing dirty updates for the topic. Memory IDs, topics and update stamps must agree without competing ownership. Go adds a revision to that job's payload and binds the existing dirty rows to their current timestamps.
- `--adopt-consolidation` requires two or more active memories. Go binds the original payload without changing the job. The worker checks the configured model and rechecks the page and change count before applying decisions.

Check `selected_jobs`, `selected_updates`, `unresolved_jobs` and `unassigned_updates`. If nothing is selected, no output is needed. A partial transfer is suitable for an isolated rehearsal. Resolve remaining work before a real writer switch.

## Create and verify a trial

Keep the source stopped. Copy the `plan_id` from the reviewed preview into the shell variable. Pass the same flags and model. Choose a private local filesystem with room for a full SQLite backup, WAL and hard links.

```sh
plan='PASTE_REVIEWED_PLAN_ID'
work=$(mktemp -d "$trial/handoff.XXXXXXXX") &&
out="$work/queue.db" &&
"$bin" handoff --source "$src" --out "$out" --confirm "$plan" \
  --adopt-summaries --adopt-consolidation --model qwen &&
"$bin" inspect --snapshot "$out" &&
"$bin" handoff --source "$out" --check
```

The plan ID binds the selected flags and model, migration inventory, active queue fields and enrollment markers, dirty updates and relevant topic counts and checkpoints. It detects changes to the reviewed queue. It is neither a backup checksum nor an access token. Run `--check` again if the source or options change. The output must be new. An empty selection or mismatched plan fails before publication.

Expect `adopted_jobs` and `adopted_updates` to match the preview. The subsequent check should show the transferred jobs under `go_owned`. Compare unresolved work with the preview. `inspect` may take minutes on long compressed histories. Run it first, before a regular SQLite connection can create sidecars.

After reviewing the copy, start one trial writer using [the documented YAML settings](GO_HTTP.md#consolidate-topics). Include the worker flags for the work you intend to run. This example enables both types and can schedule additional eligible work on the copy.

```sh
"$bin" serve --record-db "$out" --config "$HOME/infinitum.yaml" \
  --job-workers 1 --learn-evolve --topic-summaries --consolidate --timings
```

The YAML `learning.model` should match the reviewed ID. `--model` belongs to the offline handoff command. The summary worker uses its normal model override and consolidation rejects a different configured model. Watch the appropriate `/status` counters and check the stopped file again after the jobs settle.

## Audit and rollback

Each transferred job retains its ID, due time, attempt count and status until claimed. A `go_handoff_job|<id>` entry in `meta` records the plan, time, job type, original payload digest and number of transferred updates. This record survives normal completed-job cleanup. The original payload remains in the source. Never use the audit entry as a worker enrollment key.

Stop the trial to roll back. The original still contains its original queue. Resume only one lineage and account for any work since the split. A new copy of the same original contains the same jobs. A stale-plan guard cannot prevent two independent copies from executing them. Follow the [interruption and recovery guidance](GO_MIGRATION.md#failure-handling) if the copy was interrupted. Never promote a temporary file.

## Test without a real database

From [a prepared checkout](GO_PORT.md#build-and-test), run the following. Omit `--interrupt` outside Linux.

```sh
make go-build
.venv/bin/python3 -m parity.handoff --binary build/infinitum --interrupt
```

The standard test creates jobs with Python, verifies the before and after rows, runs Go with loopback models and restarts it. The extra drill sends SIGTERM and SIGKILL to disposable imports and retries the approved plan. The [store tests](../internal/store/handoff_test.go) exercise a concurrent completion, rolled-back enrollment, expired worker leases and repeated attempts. No real database or model is needed.

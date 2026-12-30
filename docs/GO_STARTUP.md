# Go startup and MCP

From the [unpacked release](GO_CUTOVER.md#install), use `./infinitum serve --help` to see the options in your binary. The two listeners share one database. The OpenAI API defaults to `http://127.0.0.1:8789/v1`. The optional read-only MCP server defaults to `http://127.0.0.1:8790/mcp`. A client that only needs chat and automatic memory injection can keep its existing OpenAI URL.

## Start a full trial

Use your existing YAML and a **dedicated, current-schema** Go copy. Stop any process that already owns that copy before serving. Examples use the executable in the unpacked directory. On Windows use `.\infinitum.exe` and PowerShell paths.

```sh
bin=./infinitum
set -- --config "$HOME/infinitum.yaml" \
  --record-db "$HOME/infinitum-go-trial/lifecycle.db" \
  --profile full --timings --mcp
"$bin" serve "$@" --check
# After reviewing the plan
"$bin" serve "$@"
```

`--check` reads settings and any configured MCP token file and prints JSON. It includes paths, addresses and enabled features. It omits secrets, model URLs and request payloads. It does not open SQLite, bind either port, contact providers or start jobs. Only a real start checks file access, schema, locking and port availability.

For a new empty deployment, run `./infinitum init --out ./infinitum-go.db` once in a private directory and use `./infinitum serve --config config.go.example.yaml`. Edit the upstream URL first. For an existing database follow the [writer guide](GO_CUTOVER.md). Never reinitialize a trial or give two writers the same file.

## Save the startup options

Merge these sections into your existing YAML. Keep your own upstream, embedding, learning, memory and retrieval settings. Check that the providers are approved for the contents of this store.

```yaml
runtime:
  profile: full
  record_db: ${HOME}/infinitum-go-trial/lifecycle.db
  timings: true
mcp:
  enabled: true
  listen: 127.0.0.1:8790
  tools: [search, get]
  max_results: 10
```

```sh
export INFINITUM_CONFIG="$HOME/infinitum.yaml"
./infinitum serve --check
./infinitum serve
```

For a one-off change, `serve --mcp=false` disables the MCP listener. To offer search alone, use `serve --mcp-tools search --mcp-max-results 5`. Restart for changes, including key rotation.

If you prefer environment variables, use this with the existing provider YAML instead of adding the sections above.

```sh
export INFINITUM_CONFIG="$HOME/infinitum.yaml"
export INFINITUM_PROFILE=full
export INFINITUM_RECORD_DB="$HOME/infinitum-go-trial/lifecycle.db"
export INFINITUM_TIMINGS=true
export INFINITUM_MCP_ENABLED=true
export INFINITUM_MCP_TOOLS=search,get
./infinitum serve --check
```

## How settings combine

1. Explicit flags win, including `--flag=false`. Use `=false` with a boolean. A separate `false` is a positional argument.
2. Environment variables override YAML. Use `true` or `false`. An empty variable is still set.
3. Go reads `runtime` and `mcp` from the file selected by `--config` or `INFINITUM_CONFIG`. Unknown keys in these two sections fail startup. YAML string values support `${VAR}` and `${VAR:-fallback}`. The fallback applies when the variable is absent. Use absolute paths or `${HOME}`. Relative paths use the working directory and YAML does not expand `~`.
4. The selected profile supplies missing defaults. Existing provider settings and feature prerequisites still apply.

Use exactly one database input. A higher-priority database selection replaces the entire lower-priority selection. For example `--source live.db` clears an inherited `record_db`. It never opens the configured writer. Writer-only features remaining in the plan cause a validation error. To test read-only mode with the example above, run `serve --profile manual --source /path/to/live.db --check`. Turn off any explicitly configured workers, learning, maintenance, topic jobs and admin writes too.

The learning mode flags form a second group. A higher-priority choice of `--learn-new` or `--learn-evolve` replaces the lower-priority mode. Both cannot be true. An explicit false on the only selected mode disables the profile's learning default. Explicit worker settings still apply. Neither profile changes job ownership.

| Profile | Defaults when the corresponding options are absent |
| --- | --- |
| `manual` (default) | Serve a snapshot or record chats. Workers, evolution, maintenance and topic jobs stay off. Use the individual switches below for finer control. |
| `full` | On a recorder, start one worker with evolution, maintenance and topic summaries when `learning.topic_summaries` permits them. Consolidate only with `learning.consolidation: true` and an explicit learning model. Learning requires `learning.enabled`. Selecting create-only learning skips the evolution features. |

Both profiles leave administrative writes and MCP off unless explicitly enabled. Use `runtime.listen` and a `runtime` database input. Legacy `server` and `memory.database_path` keys do not select the port or store. `--check`, `--test-ids` and `--now` are CLI-only. The last two are for scripted comparisons.

## Option reference

For each `runtime` key below, prefix the uppercase key with `INFINITUM_` for the environment variable, for example `INFINITUM_JOB_WORKERS` or `INFINITUM_ADMIN_WRITES`.

| CLI | YAML under `runtime` | Meaning |
| --- | --- | --- |
| `--profile` | `profile` | `manual` or `full` |
| `--record-db` | `record_db` | Existing dedicated writable store, exclusive for the process lifetime |
| `--source` | `source` | Copy a live source once to a temporary read-only snapshot |
| `--snapshot` | `snapshot` | Open an existing standalone snapshot read-only |
| `--listen` | `listen` | HTTP API address, default `127.0.0.1:8789` |
| `--timings` | `timings` | Request timing diagnostics, off by default |
| `--tokenizer` | `tokenizer` | `fallback` (default) or `cl100k_base` |
| `--admin-writes` | `admin_writes` | Allow HTTP create and archive on a recorder. Only use on a trusted interface. |
| `--job-workers` | `job_workers` | 1–16 workers on a recorder. Zero disables workers and is incompatible with enabled learning. |
| `--learn-new` | `learn_new` | Create memories without changing existing ones |
| `--learn-evolve` | `learn_evolve` | Create, reinforce, refine and supersede |
| `--topic-selection` | `topic_selection` | `relevance` (default) or `frequency` for [extraction suggestions](#compare-topic-suggestions) |
| `--topic-summaries` | `topic_summaries` | Refresh changed topics during evolution |
| `--maintenance` | `maintenance` | Track access, retire episodes, compress history and backfill vectors during evolution |
| `--consolidate` | `consolidate` | Run configured topic consolidation during evolution |
| `--learning-model` | `learning_model` | Override `learning.model` |
| `--embeddings` | `embeddings` | Override `embeddings.enabled` |
| `--embeddings-model` | `embeddings_model` | Override `embeddings.model` |
| `--memory-tools` | `memory_tools` | Override `memory.tools_enabled` for private model calls during chat |

## MCP listener

Connect an agent using **Streamable HTTP**. MCP requires `memory.enabled`. If the client already supplies memory tools, use `--memory-tools=false` to disable the proxy's private tools independently. Automatic chat context and the MCP endpoint retain their own settings.

| CLI | Environment | YAML under `mcp` | Default |
| --- | --- | --- | --- |
| `--mcp` | `INFINITUM_MCP_ENABLED` | `enabled` | false |
| `--mcp-listen` | `INFINITUM_MCP_LISTEN` | `listen` | `127.0.0.1:8790`, IP or localhost and port |
| `--mcp-path` | `INFINITUM_MCP_PATH` | `path` | `/mcp`, simple absolute path |
| `--mcp-tools` | `INFINITUM_MCP_TOOLS` | `tools` | `search,get`. YAML also accepts a list. |
| `--mcp-max-results` | `INFINITUM_MCP_MAX_RESULTS` | `max_results` | 10, range 1–50 |
| `--mcp-token-file` | `INFINITUM_MCP_TOKEN_FILE` | `token_file` | Unset. One token in a regular file, 4096 bytes maximum. |
| — | `INFINITUM_MCP_TOKEN` | — | Unset. Alternative to a file. |
| `--mcp-allow-external` | `INFINITUM_MCP_ALLOW_EXTERNAL` | `allow_external` | false. A non-loopback bind also requires a token. |

**Access applies to the entire active memory store.** User, project and working directory only influence ranking. Any process able to access an unauthenticated local port can query it. On a shared machine use a long random token from a protected file with `--mcp-token-file /run/secrets/infinitum-mcp`. Configure the client to send `Authorization: Bearer <token>` on every request. Use one source only. Keep the value out of arguments and YAML. Whitespace and empty tokens are rejected. An optional final newline in a file is accepted.

For a client in a different network namespace, loopback points to that client. Prefer a private network. A non-loopback bind requires all three of `--mcp-listen 0.0.0.0:8790`, `--mcp-allow-external` and a token. The listener uses plain HTTP. Terminate TLS at a trusted proxy before crossing networks. Local requests must send a loopback Host with the correct port. Local browser origins must match exactly. External listeners reject requests with an Origin header. The MCP token protects only MCP. Keep the separate unauthenticated HTTP API private.

### Tools

- `infinitum_memory_search` takes `query` (1–512 characters) and optional `limit` (default 10 or the configured cap, whichever is lower). It searches current active memories with the existing retrieval engine. If embeddings are enabled the configured provider can receive query text. Each hit includes up to 1,024 content characters and its score.
- `infinitum_memory_get` takes `memory_id` (1–256 characters). It returns up to 8,000 content characters from one active memory. A missing or archived ID returns a tool error.

Treat returned text as untrusted data. Check `truncated` before relying on completeness. The allowlist governs both discovery and execution. Calls cannot create or archive memories, start learning or access raw events, observations or arbitrary metadata. Search and lookup produce no chat history. Chat, HTTP admin access and background work retain their own permissions.

### Try it locally

With the default loopback listener and no token, these commands initialize a client, list tools and search. The final response may include private memory text.

```sh
curl -fsS http://127.0.0.1:8789/status
mcp_post() {
  curl -fsS http://127.0.0.1:8790/mcp \
    -H 'Content-Type: application/json' \
    -H 'Accept: application/json, text/event-stream' \
    -H 'MCP-Protocol-Version: 2025-11-25' \
    --data-binary "$1"
  printf '\n'
}
mcp_post '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"local-check","version":"1"}}}'
mcp_post '{"jsonrpc":"2.0","method":"notifications/initialized"}'
mcp_post '{"jsonrpc":"2.0","id":2,"method":"tools/list"}'
mcp_post '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"infinitum_memory_search","arguments":{"query":"Praector","limit":1}}}'
```

Expect `mcp_enabled: true` in the API status and only the selected tools in `tools/list`. Successful calls return both `structuredContent` and JSON text. An empty result can be valid. A 401 means a missing or invalid credential. A 403 points to a Host or Origin check. A 405 on GET is expected.

The server implements a stateless subset of the MCP [transport](https://modelcontextprotocol.io/specification/2025-11-25/basic/transports), [lifecycle](https://modelcontextprotocol.io/specification/2025-11-25/basic/lifecycle) and [tools](https://modelcontextprotocol.io/specification/2025-11-25/server/tools) specifications. POST one JSON-RPC message per request, up to 32 KiB. It supports initialize, initialized notifications, ping, tool listing and tool calls with JSON responses. Clients can negotiate 2025-11-25, 2025-06-18 or 2025-03-26. There is no stdio, SSE stream, session ID, OAuth flow or server-initiated request.

## Audit topic reuse offline

Use `infinitum topic-audit` to count single-memory topics and look for similar facts filed under different names. It runs locally against a **standalone backup** with the current schema. It never starts workers, calls a provider, rewrites a topic or changes thresholds.

If you already have a stationary backup, skip the copy step. Otherwise stop the exclusive writer cleanly, set `src` to the actual recording database and make a new backup. You can restart the writer on its original file as soon as `snapshot` succeeds. Keep the backup private. It contains your full history. A filesystem copy of a live SQLite file can miss committed changes.

```sh
umask 077
src="$HOME/infinitum-go-trial/lifecycle.db"
audit_dir=$(mktemp -d)
./infinitum snapshot --source "$src" --out "$audit_dir/topics.db"
```

Run the audit on the backup. The binary prints aggregate JSON to standard output. On Windows, use `.\infinitum.exe` with the equivalent file paths.

```sh
./infinitum topic-audit --snapshot "$audit_dir/topics.db" --config "$HOME/infinitum.yaml"
```

| Flag | Effect |
| --- | --- |
| `--snapshot FILE` | Required. Refuses WAL, shared memory or rollback journal sidecars. Never delete those files to bypass a check. |
| `--config FILE` | Read topic, retrieval and embedding settings from explicit YAML. Omit for built-in defaults, regardless of `INFINITUM_CONFIG`. The database always comes from `--snapshot`. |
| `--since RFC3339` | Optional. Split named active rows by creation time before and at or after your actual cutover. Unparseable dates are counted separately. This cannot identify the writer or date of a reinforcement. |
| `--limit N` | Screen the newest 1–2,500 named rows, default 2,500. The inventory always covers every active row. |
| `--compare-prompts N` | Compare topic name visibility for up to 250 different repeated topics. Default 0 skips this extra work. |
| `--tokenizer` | Use `fallback` (default) or `cl100k_base` to estimate extraction prompt tokens for this comparison. |
| `--review N` | Include up to 50 pairs in comparison order. **Private** names and memory text appear in the JSON when N is positive. Keep this output local and out of tickets and logs. Default 0. |

Read the inventory first. `topics` counts exact nonempty names on active memories. Divide `singleton_topics` by `topics` when nonzero. `by_type` counts within each name and type, so a mixed topic can appear more than once. `topics_with_summary` counts populated summaries regardless of freshness. `changed_since_checkpoint` counts topics by how many active rows were created or updated after their last consolidation checkpoint. It ignores scheduling gates. `legacy_backfill_marker` reports the presence of a nonempty historical completion marker.

Then inspect `cross_topic`.

- Check `outside_sample` and `skipped_text`. The screen skips blank text and content over 4,096 bytes. It compares each same-type pair from different topics once. It uses stored nonzero finite vectors only if model names and dimensions match, up to 4,096 dimensions. Missing vectors leave text comparisons available.
- `candidates` is the union of byte-identical content, lexical matches and semantic matches. These counts overlap. The default floors are 0.86 for lexical and 0.90 for semantic similarity. `singleton_topics_flagged` counts distinct singleton names involved. `conflict_flags` counts candidate pairs that trip conflict checks. A flag calls for review. A clear check cannot establish agreement.
- `at_slug_floor` counts candidates whose raw name scores meet the floor. `topic_vetoes_at_floor` counts the subset blocked by the number or prefix guard. `older_name_outside_frequency_list` compares the older name against the current most frequent names, before excluding nearby hits. Neither field can recover what an earlier prompt contained or why a model chose a name.

Review examples locally before deciding whether missed reuse matters. A singleton may be exactly right. This screen can miss paraphrases, and it cannot detect two projects already assigned the same name.

## Compare topic suggestions

By default, `relevance` promotes multi-word names mentioned in the user message and names from relevant search results beyond the first 12. It fills remaining places by frequency. Both modes skip names already visible in nearby memories. The same search supplies the suggestions, so ranking adds no provider calls. Only the first 12 memories can expose text or IDs as nearby evidence. Both modes use the same edit rules and prompt budget.

**Upgrading an existing installation.** With no explicit setting, restarting the updated binary selects `relevance`. A previous starter file containing `runtime.topic_selection: frequency` still requests frequency ordering. Remove that key or set it to `relevance`. Check `INFINITUM_TOPIC_SELECTION` and `--topic-selection` for overrides. Run your usual `serve` command with `--check` before restarting and inspect `topic_selection` in `/status` afterwards. The setting only affects future suggestions when the learner runs. It does not start learning or rename existing topics.

Use your private backup from the [audit](#audit-topic-reuse-offline). Use the same tokenizer as your service.

```sh
./infinitum topic-audit --snapshot "$audit_dir/topics.db" \
  --config "$HOME/infinitum.yaml" --compare-prompts 250
```

Read `prompt_comparison`. For each sampled topic with multiple active memories, Infinitum takes the newest usable memory as a test query, excludes that row from the prompt and decreases its topic count by one. Each query uses the same search for both methods. With embeddings enabled in the supplied YAML, the comparison uses stored vectors from the configured model. No embedding or chat endpoint is contacted. Larger stores can take longer because each probe runs a search.

The following five counts add up to `probes`.

| Field | Where the existing name was visible |
| --- | --- |
| `already_nearby` | In the shared nearby memories |
| `both_lists` | In both additional lists |
| `relevance_only` | Gained with relevance |
| `frequency_only` | Lost with relevance |
| `neither` | Absent from both prompts |

Compare gains against losses. Check `vector_queries` and `scan_cap_reached` for limited coverage. `changed_prompts` includes reordering alone. The two token totals estimate extraction prompt text, excluding the chat envelope. Relevance must stay within the frequency budget for every probe.

This exercise measures name visibility. It cannot infer the original user message, project context or model choice. Singletons have no remaining example to test. A gain on repeated topics alone cannot establish that a new fact will be grouped correctly.

For an isolated trial, make a **new dedicated recording copy** from the backup. Review the startup plan first. A real learning trial can send private content to configured providers and write to the trial database.

```sh
./infinitum snapshot --source "$audit_dir/topics.db" --out "$audit_dir/selection.db"
./infinitum serve --config "$HOME/infinitum.yaml" --profile full \
  --record-db "$audit_dir/selection.db" --topic-selection relevance --check
```

After checking the plan, omit `--check` to start. For a comparison, start each run from a fresh copy of the same backup and keep model settings and inputs fixed. Use `--topic-selection frequency` to restore the previous ordering. Switching the selector leaves earlier writes intact. A rollback of trial writes needs the original backup.

# Go optimization work briefs

Pick one ID from the [roadmap backlog](ROADMAP.md#go-optimization-backlog). Keep status and links to results there. Each brief starts with an observation from the Go trials or an existing test. The commands exercise current behavior. The proposed experiments and acceptance checks describe work to add.

## Working agreement

- Run commands from the repository root with Go 1.26 or later. The optional scale comparison uses the [development environment](GO_PORT.md#build-and-test) with its virtual environment activated. Normal service uses only the Go binary.
- Start with synthetic data, a fixed clock and a scripted upstream. Add new cases alongside existing Go tests or in a separate evaluation fixture. Leave the [pinned reference](../parity/python-reference.json) unchanged.
- For a local follow-up, use a private copy made with the [snapshot procedure](GO_PORT.md#try-a-store-safely). Stop an exclusive writer before copying. Keep raw prompts, IDs, tool arguments, embeddings and databases out of commits, CI logs and PRs. Report aggregates.
- In the PR, include the ID, base commit, fixture or seed, command, sample size, baseline, proposed result, negative controls and decision. For timings, include the host, build, tokenizer, embedding setup and cold versus warm runs. Explain any intentional difference from the pinned behavior.
- For runtime changes, follow the [contributor checks](../AGENTS.md#testing), including `make go-check PYTHON=.venv/bin/python3` and `go test -race ./...`. Keep the first PR small enough to review the evidence separately from any policy change.

## OPT-1 Repeated private searches

Two chats in one session each had eight injected memories. The first recorded two `infinitum_memory_search` events and the second recorded three. Those counts alone cannot tell us whether the requests were redundant. A model can issue several distinct calls in a single response.

**Start here.** Trace `turn.follow` and `execute` in [tools.go](../internal/proxy/tools.go), the [JSON](../internal/proxy/chat.go) and [streaming](../internal/proxy/stream.go) paths, [toolEvents](../internal/proxy/record.go) and [timings](../internal/proxy/service.go). The four-round limit applies to private follow-ups. Standalone MCP calls use a separate listener.

```sh
go test -count=1 ./internal/proxy -run '^Test(PrivateToolsAndRejection|StreamPrivateThenMixed|ClientOwnedAndDisabled|ToolLoopCap|RecordPrivateToolAndRejection|RecordStreamToolEvidence)$'
```

**First PR.** Extend the [scripted tool tests](../internal/proxy/tools_test.go) for both JSON and SSE. Return two identical searches with distinct call IDs in one message, repeat one in a second round, then return an answer. Count three calls, two private rounds and three upstream requests including the initial one. Compare changed queries, changed limits, search followed by get, failed searches, a write between calls and separate requests in one session.

**Decision.** Measure repeated effective arguments, actual search executions, time in local search and upstream requests separately. If duplicates cost enough, test reusing successful results within one turn only, keyed by effective arguments, view, request context and store generation. Preserve one ordered result per call ID and all recording, rejection, cancellation, mixed-tool filtering and loop-limit behavior. Reuse alone cannot eliminate a model round. Evaluate prompt changes separately against answer quality and useful drill-downs.

## OPT-2 Topic reuse

A trial found 1,334 singletons among 1,545 nonempty topics for 1,961 active memories. Nine topics were inside the interval and 202 were below the change floor of four. Lowering it to two projected 42 eligible topics. That projection says nothing about how many duplicates exist. The earlier Python sample had a similar singleton share.

**Start here.** Follow [T1–T3 and the trial measurements](ROADMAP.md#topic-fragmentation-and-consolidation). Trace the [extraction prompt](../internal/learn/prompt.go), [parser](../internal/learn/parse.go), [canonicalTopic](../internal/learn/learn.go), [TopicSlugSimilarity](../internal/recall/text.go) and [eligibility sweep](../internal/store/consolidation_sweep.go).

```sh
go test -count=1 ./internal/learn -run '^TestTopicCanonicalization$'
go test -count=1 ./internal/recall -run '^TestTopicSlugParity$'
go test -count=1 ./internal/store -run '^TestConsolidationEligibility$'
```

### Topic reuse baseline

Use the [Go command](GO_STARTUP.md#audit-topic-reuse-offline) on a standalone copy for field diagnostics. For the synthetic replay use the [development environment](GO_PORT.md#build-and-test).

```sh
make go-build
go test -count=1 ./cmd/infinitum ./internal/recall -run '^Test(TopicAudit|CompareTopics)$'
.venv/bin/python3 -m parity.topic_reuse --binary build/infinitum
```

The [fixture](../parity/topic_reuse.py) seeds 40 frequent names plus the target, a fixed clock and an earlier session. Each case starts from independent copies. It keeps the legacy startup repair marker set, disables embeddings and submits an identical scripted proposal to each learner through loopback HTTP. It inspects the actual two prompt sections and follows the later session's observation to the active fact, including reinforcements. The fixture compares the aggregate audits after closing both writers. Add `--serve-binary /path/to/base/infinitum --expect-legacy-prefix` for a pre-fix learner while using the current binary for the audit.

The merged base `e7b5ebf` and the diagnostic build agreed with the pinned reference on all 13 cases. These are purposefully constructed conditions. The script chooses the response even if the prompt omits the target. The results cannot estimate live extraction quality.

| Measure | Base | With audit |
| --- | ---: | ---: |
| Correct existing topic shown anywhere, six reuse cases | 3/6 | 3/6 |
| Nearby topic precision on those cases | 2/2 | 2/2 |
| Nearby topic recall on those cases | 2/6 | 2/6 |
| Reused the intended topic | 3/6 | 3/6 |
| Incorrectly shared a topic on five distinct subjects | 1/5 | 1/5 |
| Opposing settings retained as separate facts | 1/1 | 1/1 |
| Undated proposal requiring review | 1 | 1 |
| Estimated extraction prompt tokens over all 13 turns | 13,856 | 13,856 |

Precision and recall count distinct nearby names per reuse case. The token estimate sums the fallback approximation over prompt text, excluding message envelopes. The additional list contributed one correct name. The screen flagged both exact repeats under different names. It missed the third split, a paraphrase without vectors. A missing flag cannot rule out missed reuse.

**Where the three splits occurred.** Two proposals drifted when the old name was absent. One drifted even though it was nearby. Conversely, the learner resolved `argocd-deployment-pipeline` to the omitted `argocd-deploy-pipeline` using the full active list. Record visibility, proposal and final attribution separately in future tests. Stored final rows alone cannot reconstruct these decisions.

**Protected subjects on the baseline.** In `project-prefix` the [legacy prefix score](../internal/recall/text.go) accepts `juniperx` as a variant of `juniper`. The rest of the name is identical, so `juniperx-deploy` resolves to `juniper-deploy` even at the maximum score. Both facts survive. This error can be invisible to a cross-topic report. Version and date siblings stayed separate. The undated bridge selected the earlier dated topic, with both dated facts preserved. The differing port values shared a subject but stayed separate facts.

### Topic selection and prefix checks

The next comparison adds `project-reverse` to the 13 original cases. Run the current [fixture](../parity/topic_reuse.py) from the repository root. The first run uses the learner from the PR #82 merge. The second tests the current learner in both modes. Both use the current audit command.

```sh
make go-build
base=$(mktemp -d)
git worktree add --detach "$base/repo" a2b4f64
make -C "$base/repo" go-build
.venv/bin/python3 -m parity.topic_reuse --binary build/infinitum \
  --serve-binary "$base/repo/build/infinitum" --expect-legacy-prefix
.venv/bin/python3 -m parity.topic_reuse --binary build/infinitum
git worktree remove "$base/repo"
go test -count=1 ./cmd/infinitum ./internal/learn ./internal/recall \
  -run 'Prefix|Topic|ComparePrompts|RelevancePrompt'
```

| Scripted result over 14 cases | Base `a2b4f64` | Go with prefix guard |
| --- | ---: | ---: |
| Distinct subjects filed together | 2/6 | 0/6 |
| Intended topic reused with fixed proposals | 3/6 | 3/6 |
| Opposing settings still separate | 1/1 | 1/1 |
| Ambiguous undated proposals | 1 | 1 |
| Estimated prompt tokens, frequency ordering | 14,908 | 14,908 |

**Why this changes behavior.** [CompareTopicSlugs](../internal/recall/text.go) retains the pinned raw score. Go separately vetoes conflicting digits or unverified prefix matches between unmatched words, even at a floor of zero. Both project directions are intentional differences from the reference. The guard permits `deploy` and `deployment` and differences consisting of trailing prose punctuation. It can decline other legitimate suffix variants. The [guard tests](../internal/learn/topic_guard_test.go) cover automatic filing, a targeted reinforcement, an implicit edit, explicit replacement, representative order and create-only duplicate detection. A model that explicitly chooses the wrong identical name can still make a mistake. Existing rows are unchanged.

**What the ranking test isolates.** In two extra scripted chats, frequency omitted `atlas-sync`. Relevance included it for “Confirm Atlas sync.” and left it out for “Confirm AtlasX sync.” Both methods used about 1,049 tokens per chat with the fallback estimator. The extractor answers are held constant. This tests visibility and budget, without measuring whether a real extractor will choose a better name.

The [selector](../internal/learn/topic_selection.go) keeps the first 12 hits as nearby evidence. It promotes at most one quarter of the baseline list, rounded up. First it checks full multi-word names in the first 4,096 bytes of user text. Then it considers names from hits beyond the first 12, in retrieval order, up to the smaller of the configured retrieval depth and 12 plus the prompt cap. These hits need lexical, semantic or topic evidence of at least the larger of 0.08 and the configured relevance minimum. Existing project affinity can affect ordering. The selector skips control characters and names over 256 bytes for promotion. It fills with the original frequency list, trims low-priority names if necessary and falls back to the original list if fewer than three quarters would fit. It checks both prompt character count and the configured token estimate.

**Measuring visibility.** Use the [operator comparison](GO_STARTUP.md#compare-topic-suggestions) to measure visibility on repeated topics. The [probe code](../internal/learn/topic_comparison.go) uses active rows in the present snapshot, recency frozen to the latest usable sample creation time and no request context. It removes the query row after retrieval and before either prompt is assembled. The underlying search indexes still include that row. The [tests](../cmd/infinitum/topic_comparison_test.go) include a loss where a promotion displaces the correct name. Treat any new false project assignment or lost contradiction as a regression.

### Relevance default and Cedar replay

Go uses `relevance` by default for create-only learning and evolution. `frequency` remains available through the [startup options](GO_STARTUP.md#compare-topic-suggestions). Neither policy changes the admission rules for an edit, rewrites existing names or adjusts consolidation thresholds.

**Private snapshot, December 2026.** The [inventory](ROADMAP.md#topic-fragmentation-and-consolidation) contained 2,032 active memories. The comparison covered all 214 repeated topics. All 214 queries used compatible stored vectors and none reached the scan cap. The first 12 memories already exposed 191 expected names. Two more appeared in both additional lists, nine only with relevance, zero only with frequency and 12 in neither. All additional lists changed, including order changes.

| Measure | Frequency | Relevance |
| --- | ---: | ---: |
| Expected name visible anywhere | 193/214 (90.2%) | 202/214 (94.4%) |
| Name supplied when absent from nearby memories | 2/23 | 11/23 |
| Expected name missing | 21 | 12 |
| Estimated extraction prompt tokens, fallback tokenizer | 823,896 | 821,333 |

The 43% reduction in missed names applies to this sample. The audit made no provider calls. It measures whether a learner can see the intended topic and cannot predict its choice or assess singleton topics.

**Live model trial, December 30, 2026.** A local Qwen model answered 16 extraction requests across eight paired synthetic cases. Each pair started with identical SQLite copies, a fixed assistant reply, 40 additional topic slots, the fallback tokenizer and embeddings off. Relevance exposed the intended name in all four cases where the old prompt omitted it. The model reused the expected topic in 5/5 cases, up from 1/5. Frequency had put two facts under unrelated names and split two others into new topics. The already-nearby case succeeded in both modes. Both modes kept the look-alike projects separate and preserved conflicting ports. The version case needed review because the original scorer expected a single observation. These trials are small and do not establish a general accuracy rate.

**Cedar follow-up.** Seed Cedar v1 on port 8412. Add Cedar v2 as a separate service on port 9643. Run three times with “Both versions remain in use.” appended and three times without it. Check the serialized request bodies for equality before replaying each model response with the opposite selector. This isolates the effect of applying the same proposal from variations in extraction.

All six replays matched the corresponding live writes and evidence. The three longer inputs produced three valid outcomes, one each. The model added v2 alone, also recorded a separate fact about coexistence, or enriched v1 in place with that detail. The shorter input always added v2 separately. The original strict check gave 2/3 on the longer input because it required unchanged v1 text. In the enriched case v1 retained its ID, original port and evidence, gained a second observation and stayed active. The v2 port stayed on a separate active memory in all six runs.

**Regression check.** Run `.venv/bin/python3 -m parity.topic_reuse --binary build/infinitum` after building. The [scripted replay](../parity/topic_reuse.py) tests each of the three proposal sets under the unconfigured Go default and an explicit frequency override. It checks the exact active facts for each fixture, the original v1 identity, observation counts and source messages. Do not accept arbitrary extra rows or an edit that changes either port. The comparison with the pinned Python learner explicitly selects frequency.

## OPT-3 Conflicting facts

### Reproduced learner decisions

[The lexical test](../internal/recall/text_test.go) gives reversed routing instructions a high similarity score. A separate probe of `Learner.decide` on `7930699` went one step further. With default settings, all three conflicting pairs produced `store.Reinforce` via `lexical_equivalence` in both directions. The default lexical floor was 0.86. This isolated decision test supplied the hit directly. It did not exercise retrieval, write a row or measure how often this happens in live traffic.

| Existing fact | Proposed fact | Lexical similarity |
| --- | --- | ---: |
| Forward Twilio calls to Mitel | Forward Mitel calls to Twilio | 0.951724 |
| The only permitted TCP port for the Cedar monitoring service in production is 7412. | The only permitted TCP port for the Cedar monitoring service in production is 9635. | 0.899153 |
| The release should use the stable configuration. | The release should not use the stable configuration. | 0.927714 |

**Reproduce.** In a new case alongside [TestEvolutionDecisionGuards](../internal/learn/evolution_test.go), use `config.Defaults()`. Give `old` ID `a`, status `active`, topic `demo` and type `fact`. Give candidate `c` the same topic and type, `Hint: "new"` and no explicit correction. Set their content from one row above. Call `l.decide(c, []recall.Hit{{Memory: old}}, nil, requestContext{}, nil, nil)`. Inspect `change.Kind` and `change.Evidence["method"]`. Swap the two texts and repeat. On the base expect `store.Reinforce`. With the guard expect `store.Create` for both orders. An identical routing instruction scores 1.0 and should still reinforce.

**Start here.** Trace [lexical similarity](../internal/recall/text.go), [search scoring](../internal/recall/search.go), [duplicate detection](../internal/learn/learn.go), [evolution decisions](../internal/learn/evolution.go), [clustering](../internal/recall/clusters.go) and [commit checks](../internal/store/evolution.go).

```sh
go test -count=1 ./internal/recall -run '^Test(Similarity|ClusterDeterminismAndGuards)$'
go test -count=1 ./internal/learn -run '^Test(DuplicateGuards|EvolutionDecisionGuards)$'
go test -count=1 ./internal/store -run '^Test(EvolutionAtomicReplacementAndLease|EvolutionConcurrentConfirmationsAndReplay)$'
```

### SQLite results and regression checks

On the merged base `e1229b3`, a scripted HTTP trial confirmed that the three decisions above reached SQLite. The first statement was the top search hit when the second arrived. Evolution added the second observation to the first fact. Create-only learning suppressed the second fact. The same issue affected the review date and server version pairs when the test provider returned identical embeddings.

Each cell counts **incorrect collapses out of ten**. The five pairs ran in both orders. The vector provider deliberately made cosine similarity 1.0 to challenge the guard. These measurements cover the synthetic set only. Live error rates remain unknown.

| Learning mode | Embeddings | Base | With OPT-3 |
| --- | --- | ---: | ---: |
| Create only | Off | 6/10 | 0/10 |
| Create only | Identical | 10/10 | 0/10 |
| Evolution | Off | 6/10 | 0/10 |
| Evolution | Identical | 10/10 | 0/10 |

Run from the repository root with the [development dependencies](GO_PORT.md#build-and-test).

```sh
go test -count=1 ./internal/learn -run '^Test(Conflict.*|TrueOverlapCommitRevalidation)$'
make go-build
.venv/bin/python3 -m parity.conflicts --binary build/infinitum
```

The [Go tests](../internal/learn/conflict_test.go) cover conflicting hints, individual and group edits, positive paraphrases, episodes and pending rows. The [HTTP trial](../parity/conflicts.py) checks retrieval, both stored statements, source attribution, real repeats, explicit replacement of the correct ID and the audit after an unsafe merge proposal. Keep [replay and recovery](../parity/evolution.py) in the full checks.

**Decision.** Apply [the veto](GO_PORT.md#conflict-checks) to automatic learning and consolidation. Preserve retrieval scoring and the original evidence. Evaluate any change to prompt deduplication separately. When extending the rules, include a matching paraphrase and a conflicting pair in both orders. Track false separations as well as missed conflicts.

## OPT-4 Retrieval candidates

On 1,954 active memories the shortlist ceiling was 500. For “Praector”, 212 authority matches plus 390 new topic-length matches gave 602 unique IDs and `union-exceeds-ceiling`. For “How do we use Praector with Rakazo?”, an uncapped diagnostic counted 828 full-text matches, explaining `saturated-fts`. Both fell back before the vector step. Separately, all 1,939 compatible active vectors cleared the 0.08 floor for the short query.

The cached scans still evaluated 1,954 candidates. Each query repeated its own ordered IDs in five of five runs, at warm medians of 11.81 and 24.84 ms respectively. Repeated results establish stability only. Use an independent exhaustive comparison to check for missing hits.

**Start here.** Trace [Engine.shortlist](../internal/recall/search.go), [Shortlist and ActiveVectors](../internal/store/search.go), [warm filters](../internal/store/filters.go) and the [search probe](../parity/scan_bench.py). The ceiling is the larger of `memory.full_scan_threshold` and three times the effective candidate limit.

```sh
go test -count=1 ./internal/store -run '^TestWarmFiltersAgreeWithSQL$'
go test -count=1 ./internal/proxy -run '^Test(ScanCacheDebug|ScanCacheConcurrentAffinity)$'
```

**First PR.** Seed more than 500 active rows with rare terms, common words, short topic names and important decisions. Include inactive and missing vectors. In a test harness, count matches and unique additions for full text, authority, content length, topic length and compatible vectors. Record the first fallback separately from later diagnostic counts. Compare cold, warm and post-write queries with and without embeddings. Force the reference run to scan every active row by setting the threshold to the fixture size, keeping the store below the row cap. Fix the clock, affinity, query vectors and other settings.

**Decision.** Try one change at a time, such as a tighter safe length bound or skipping shortlist construction when saturation is certain. Report fallback rates by reason, scored rows, retrieval p50/p95 and embedding time separately. Require the same ordered top IDs and scores within existing tolerances, including selective, saturated and empty results. Keep the exhaustive fallback for uncertainty. Reject speedups that depend on silently dropping candidates or raising relevance thresholds.

## OPT-5 Large stores

The original five-round synthetic trial without embeddings gave these retrieval times. Treat them as a baseline for that host only. All three sizes forced a full scan, with `scan_cap_reached=false`.

| Active rows | Cold ms | Warm median ms |
| ---: | ---: | ---: |
| 10,000 | 126.03 | 5.41 |
| 25,000 | 316.86 | 12.63 |
| 50,000 | 599.39 | 101.92 |

**Start here.** [maxIndexedText](../internal/recall/cache.go) budgets 2 MiB of raw text for retained features. Overflow still gets scored. Actual heap usage can be higher. Separately, [scanLimit](../internal/store/search.go) bounds a full scan to 50,000 active rows in descending update time and ID order. One extra row detects truncation. Neither observation alone explains the jump in warm latency.

```sh
go test -count=1 ./internal/recall -run '^TestStaleIndexNeverServesOrPublishes$'
go test -count=1 ./internal/proxy -run '^TestScanCapDebug$'
```

Run the [scale probe](../parity/scan_scale.py) and [boundary cases](../parity/edges.py) in the development environment.

```sh
make go-build
python3 -m parity.scan_scale --binary build/infinitum --rounds 5
python3 -m parity.edges --binary build/infinitum --both-tokenizers
```

**First PR.** Hold row count fixed and vary text length across the feature budget. Then hold text length fixed and test 49,999, 50,000, 50,001 and 100,000 rows. Put a unique hit last in scan order. Compare a broad query with a selective one before and after warming. Profile CPU, allocations, resident memory, prepared versus recomputed features, cold latency and warm p50/p95 over a longer run. Repeat with embeddings separately.

**Decision.** Under current policy the broad search reaches the last row at 50,000. At 50,001 it reports truncation and can miss that hit. Selective search must still find it after a capped scan. Test a different feature budget only if profiles justify the memory cost. Preserve ordering, the cap signal and invalidation after writes. Evaluate any change to scan coverage in its own PR with explicit recall and resource measurements.

## OPT-6 Cross-topic duplicates

The [one-topic experiment](ROADMAP.md#evidence-and-limits) merged a duplicate pair and kept two contradictory ports active. It provides no evidence about pairs split across names. Start only if [OPT-2](#opt-2-topic-reuse) finds real duplicates across stable topics. Reuse the [OPT-3 controls](#sqlite-results-and-regression-checks).

**Start here.** Read [T4](ROADMAP.md#t4-evaluate-cross-topic-consolidation--deferred), [topic page selection](../internal/store/consolidation_queue.go), [BuildClusters](../internal/recall/clusters.go), [proposal validation](../internal/learn/consolidation.go) and [CommitConsolidation](../internal/store/consolidation_commit.go).

```sh
go test -count=1 ./internal/recall -run '^TestClusterDeterminismAndGuards$'
go test -count=1 ./internal/learn -run '^TestConsolidationProposals$'
go test -count=1 ./internal/store -run '^TestConsolidation(AtomicEvidenceAndContinuation|StaleAndLostLease|NoOpConflictAndZeroCluster)$'
```

**First PR.** Produce a bounded, read-only report. Compare same-type lexical neighbors across names with nearest vectors of matching model and dimension. Include missing vectors, similar projects, conflicts and chains where A resembles B and B resembles C but A contradicts C. Score pairs independently. User and project context currently provide soft affinity only. Make no model calls, enqueue no jobs and write no rows.

**Decision.** Report reviewed pairs, precision, missed duplicates and uncertain cases against OPT-2 labels. Require zero conflict pairs classified as safe duplicates on the protected set and verify the store is unchanged. Stop if the benefit is negligible. Any future write proposal needs separate review, opt-in, revalidation of both topics, atomic evidence retention, invalidation of both summaries and caches, rollback and recovery tests.

## OPT-7 Retrieval outcomes

[Retrieval feedback](ROADMAP.md#12-retrieval-feedback) starts with exposure. A `request_memories` link tells us what was injected. It cannot establish that a memory helped, caused an error or was used at all.

**Start here.** Follow [request and tool recording](../internal/proxy/record.go), [SQLite writes](../internal/store/record.go), the [schema](../internal/store/schema.sql) and [recording comparison](../parity/record.py). For ordinary searches, the tool event records arguments and result length without returned IDs. Injected IDs can also outlive the exact wording shown to the model.

```sh
go test -count=1 ./internal/store -run '^TestRecordingTransactions$'
go test -count=1 ./internal/proxy -run '^Test(RecordPrivateToolAndRejection|RecordStreamToolEvidence|RecordDisconnect)$'
```

**First PR.** Build a deterministic offline evaluator for adjacent completed turns in the same session. Seed a correction of an injected fact, a correction of an unrelated fact, a neutral follow-up, a request for an injected ID and a request for a different ID. Include stripped, rejected and failed calls, incomplete streams, concurrent turns, session changes and an edit between turns. Use known fixture results to evaluate actual hits. Record unknown when success, ordering or the original content cannot be established. Never infer a hit from response length.

**Decision.** Report coverage, unknowns, precision and recall for each signal. Count at most one summary per turn pair, require identical results on replay and zero attribution across sessions or to the unrelated controls. Keep the first pass offline with no new production logging, schema changes, foreground work or ranking updates. If useful, propose a minimal idempotent background signal separately. Require a held-out quality comparison before using any signal in ranking.

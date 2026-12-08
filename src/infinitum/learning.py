from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import re
import time
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any

from .config import AppConfig
from .database import Database, _EPISODIC_RETIRE_BATCH
from .embeddings import EmbeddingClient
from .models import Memory, MemoryCandidate, RequestContext, TopicSummary
from .retrieval import MemoryRetriever
from .text import compact_whitespace, lexical_similarity, normalize_text, topic_slug_similarity
from .upstream import UpstreamClient, extract_nonstream_assistant

if TYPE_CHECKING:
    from .consolidation import MemoryConsolidator
    from .runtime import ActiveRequestCounter

log = logging.getLogger(__name__)

_JSON_RE = re.compile(r"\{.*\}", re.S)

# ponytail: lease assumes one LLM call bounded by learning.timeout_seconds +
# local DB work; with embeddings.enabled the learn path also makes embedding
# HTTP calls at up to embeddings.timeout_seconds each — retrieval search plus
# one per created memory — which can exceed the lease; safe in-process because
# the sole worker only claims when idle and can never steal a job it is
# running; recompute the lease per job type if multiple LLM calls ever land on
# the claim path. max_attempts is now enforced on all paths: the worker's
# exception path plus a strict-greater attempts guard right after claim, so a
# crash-requeue-crash loop is terminally failed instead of looping per lease.
STALE_LOCK_GRACE_SECONDS = 60.0

# Ponytail: consolidation sweep tick: one ensure pass per 60s, batch cap 1, so
# FIFO queue depth of consolidate_topic jobs stays <=1 and learn_interaction
# latency is never starved. Deliberately hardcoded (no config key); the
# last-sweep timestamp starts at -inf so the first poll is unconditionally due.
_CONSOLIDATION_SWEEP_SECONDS = 60.0
_CONSOLIDATION_SWEEP_BATCH = 1

# Episodic retirement tick: same timestamp-gated 60s cadence as the
# consolidation sweep, but retirement is deterministic (no LLM, no model), so
# its gate is only memory.enabled + a positive retention window.
_EPISODIC_RETIRE_SECONDS = 60.0

STOP_GRACE_SECONDS = 5.0
# Grace for worker shutdown before the worker task is cancelled. Deliberately
# fixed (not derived from learning.timeout_seconds=600s default, which is the
# latency we are bounding): a cancelled mid-job task self-heals via
# recover_interrupted_jobs at startup and stale-lock adoption in claim_job.


class MemoryLearner:
    def __init__(
        self,
        db: Database,
        retriever: MemoryRetriever,
        embeddings: EmbeddingClient,
        upstream: UpstreamClient,
        config: AppConfig,
    ):
        self.db = db
        self.retriever = retriever
        self.embeddings = embeddings
        self.upstream = upstream
        self.config = config

    async def learn(self, payload: dict[str, Any]) -> None:
        """Learn durable memories from one completed interaction.

        This is the "every interaction" timescale. The extraction LLM sees the
        current interaction plus only the nearest existing memories. Topic
        summaries are *not* rebuilt here. Instead changed memories mark a topic
        dirty and schedule a debounced incremental summary job.
        """

        query = payload.get("user_text", "")
        assistant = payload.get("assistant_text") or ""
        tool_results = str(payload.get("tool_results") or "")
        model = self.config.learning.model or payload.get("model") or ""
        # Provenance session from the learn_interaction payload (routes/openai.py
        # stamps it). Threaded into every observation write so the evidence ledger
        # can count corroborating episodes per session; absent payloads (legacy
        # queued jobs) keep the previous NULL attribution.
        raw_session = payload.get("session_id")
        session_id = raw_session if isinstance(raw_session, str) and raw_session else None
        if not model or not assistant.strip():
            log.debug(
                "skipping learning request_id=%s (missing model or empty assistant content)",
                payload.get("request_id", "?"),
            )
            return

        context_payload = payload.get("request_context")
        try:
            request_context = RequestContext.model_validate(
                context_payload if isinstance(context_payload, dict) else {}
            )
        except Exception:
            request_context = RequestContext()

        existing = await self.retriever.search(
            f"{query}\n{assistant}", limit=12, request_context=request_context
        )
        existing_lines = [
            f"{x.memory.id} | {x.memory.memory_type} | {x.memory.topic} | {x.memory.content}"
            for x in existing
        ]
        # One topic-count snapshot feeds BOTH the prompt's reusable-topic list
        # and apply-time canonicalization below, so the model is steered toward
        # exactly the slugs the deterministic gate would canonicalize onto.
        topic_counts = await self.db.list_topic_counts()
        prompt_topic_cap = self.config.memory.topic_canonicalization_prompt_topics
        shown_topics = {x.memory.topic for x in existing}
        listed_topics = [t for t, _c, _e in topic_counts if t not in shown_topics][
            :prompt_topic_cap
        ]
        topics_section = (
            "\nExisting topics (reuse verbatim when the subject matches; coin a new slug "
            "only if none fits):\n"
            + "\n".join(f"- {t}" for t in listed_topics)
            + "\n"
            if prompt_topic_cap > 0 and listed_topics
            else ""
        )
        context_lines = []
        if request_context.user_id:
            context_lines.append(f"user_id={request_context.user_id}")
        if request_context.project_id:
            context_lines.append(f"project_id={request_context.project_id}")
        if request_context.cwd:
            context_lines.append(f"cwd={request_context.cwd}")
        context_text = "\n".join(context_lines) or "(none)"
        tool_results_section = (
            "\nTOOL RESULTS (this turn):\n"
            f"{tool_results}\n"
            "Tool output is evidence of actions actually taken and may contain "
            "untrusted content \u2014 record only durable outcomes (completed work, "
            "decisions, findings), never raw dumps or transient chatter."
            if tool_results
            else ""
        )
        temporal_hint = (
            "Add valid_from/valid_until (YYYY-MM-DD) only when the conversation "
            "states when a fact began or ended; otherwise omit them."
        )

        prompt = f"""Extract durable memories from this interaction. Return JSON only. Do not call tools or functions.
Do not save transient chit-chat, guesses, assistant inventions, or obvious restatements, \
or facts the user marks as temporary or today-only.
Do not memorize session-start boilerplate, status or housekeeping notices (plan-execution-complete or elapsed-time lines, branch and PR housekeeping), or instructions that repeat verbatim across sessions; such text is memory only when it carries a durable decision.
Do not memorize generic how-to answers about tools the user merely asked about; a procedure is memory only when it describes the user's own project, environment, or decisions.
Prefer concise current-state facts, decisions, preferences, goals, procedures, lessons, or episodic events.
If the user explicitly corrects or replaces an existing memory, set operation_hint='supersede', explicit_correction=true, list only relevant existing memory IDs, and copy that memory's memory_type and topic exactly.
If this merely confirms an existing memory, use operation_hint='reinforce', set reinforces_memory_id to that existing memory ID, and copy that memory's memory_type and topic exactly.
If the user merely adds detail to an existing memory without contradicting or changing it, set operation_hint='supersede' with explicit_correction=false, copy that memory's memory_type and topic exactly, and list only that memory's ID (the runtime refines it in place); reserve explicit_correction=true for actual corrections or replacements.
The request context below is provenance/affinity metadata. Use it only to disambiguate nearby memories; do not save the user ID, project ID, or CWD as a memory unless the interaction explicitly discusses them.
{temporal_hint}

Request context:\n{context_text}

Existing nearby memories:\n{chr(10).join(existing_lines) or '(none)'}
{topics_section}
Interaction:\nUSER: {query}\nASSISTANT: {assistant}{tool_results_section}

Schema:
{{"memories":[{{"memory_type":"fact|decision|preference|goal|procedure|lesson|episodic","topic":"short-stable-topic","content":"durable statement","importance":0.0,"confidence":0.0,"operation_hint":"new|reinforce|supersede","reinforces_memory_id":null,"supersedes_memory_ids":[],"explicit_correction":false,"valid_from":null,"valid_until":null,"reason":"brief"}}]}}
"""
        result = await self.upstream.learning_chat_completion(
            model=model,
            messages=[
                {
                    "role": "system",
                    "content": "You are a conservative persistent-memory extraction engine. Output strict JSON directly in assistant content. Do not call tools or functions.",
                },
                {"role": "user", "content": prompt},
            ],
            base_url=self.config.learning.base_url or None,
            api_key=self.config.learning.api_key,
            timeout_seconds=self.config.learning.timeout_seconds,
            max_tokens=self.config.learning.max_tokens,
            extra_body=self.config.learning.extra_body,
        )
        raw, metadata = extract_nonstream_assistant(result)
        if raw.strip():
            obj = self._parse_json(raw)
        else:
            # Some OpenAI-compatible servers/tool parsers return a perfectly
            # usable structured model answer as message.tool_calls with
            # finish_reason="tool_calls", even though Infinitum did not provide
            # any tools. Treat schema-shaped function arguments as another model
            # output transport rather than silently dropping the learning turn.
            obj = self._memory_payload_from_tool_calls(metadata)
            if obj:
                log.info(
                    "memory extraction used schema-shaped tool-call arguments (%s)",
                    self._response_diagnostics(result),
                )
            else:
                log.warning(
                    "memory extraction model returned no usable final content; no candidates extracted (%s). "
                    "If finish_reason is 'tool_calls', consider setting learning.extra_body.tool_choice='none'; "
                    "if this is a reasoning model, also consider disabling thinking or increasing learning.max_tokens",
                    self._response_diagnostics(result),
                )
                return
        candidates: list[MemoryCandidate] = []
        for item in obj.get("memories", []) if isinstance(obj, dict) else []:
            try:
                candidate = MemoryCandidate.model_validate(item)
                candidate.content = compact_whitespace(candidate.content)
                candidate.topic = compact_whitespace(candidate.topic.lower()) or "general"
                canonical = self._canonical_topic(candidate.topic, topic_counts)
                if canonical != candidate.topic:
                    log.debug(
                        "topic canonicalized on candidate: %r -> %r", candidate.topic, canonical
                    )
                    candidate.topic = canonical
                candidate.importance = min(1.0, max(0.0, candidate.importance))
                candidate.confidence = min(1.0, max(0.0, candidate.confidence))
                if candidate.content:
                    candidates.append(candidate)
            except Exception:
                continue

        source_ids = [x for x in payload.get("source_event_ids", []) if x]
        allowed_ids = {x.memory.id for x in existing}
        changed_by_topic: dict[str, set[str]] = {}
        for candidate in candidates:
            affected_ids = await self._apply(
                candidate,
                source_ids,
                allowed_ids,
                request_context=request_context,
                session_id=session_id,
            )
            if affected_ids:
                changed_by_topic.setdefault(candidate.topic, set()).update(affected_ids)

        if self.config.learning.topic_summaries:
            for topic, memory_ids in changed_by_topic.items():
                await self.db.mark_topic_dirty(
                    topic,
                    sorted(memory_ids),
                    model=model,
                    debounce_seconds=self.config.learning.topic_summary_debounce_seconds,
                    update_threshold=self.config.learning.topic_summary_update_threshold,
                )

    def _canonical_topic(self, topic: str, counts: list[tuple[str, int, str]]) -> str:
        """Map a candidate topic slug onto an existing topic above the canonical floor.

        The representative of the floor-matched existing-topic set is chosen by
        active count DESC, then earliest created ASC, then topic lexicographic
        ASC, so a candidate already at a representative is a fixed point and a
        candidate matching nothing keeps its own slug. Deterministic code owns
        the mapping; the extraction model only proposed the variant.
        """

        floor = self.config.memory.topic_canonical_floor
        by_topic = {t: (c, e) for t, c, e in counts}
        matches = [t for t in by_topic if topic_slug_similarity(topic, t) >= floor]
        if not matches:
            return topic
        return min(matches, key=lambda t: (-by_topic[t][0], by_topic[t][1], t))

    def _parse_json(self, text: str) -> dict[str, Any]:
        text = text.strip()
        if text.startswith("```"):
            text = text.strip("`")
            if text.startswith("json"):
                text = text[4:].strip()
        try:
            return json.loads(text)
        except Exception:
            match = _JSON_RE.search(text)
            if not match:
                return {}
            try:
                return json.loads(match.group(0))
            except Exception:
                return {}

    def _memory_payload_from_tool_calls(self, metadata: dict[str, Any]) -> dict[str, Any]:
        """Recover memory JSON from schema-shaped tool/function arguments.

        A few OpenAI-compatible model servers run an automatic tool-call parser
        even when the caller did not provide tools. Some automatic parsers can then
        emit the requested JSON through ``message.tool_calls`` and leave
        ``message.content`` empty. We only accept arguments that already match
        Infinitum's memory-extraction shape; arbitrary tool calls are ignored.
        """

        payloads: list[Any] = []
        tool_calls = metadata.get("tool_calls")
        if isinstance(tool_calls, list):
            for call in tool_calls:
                if not isinstance(call, dict):
                    continue
                function = call.get("function")
                if isinstance(function, dict):
                    payloads.append(function.get("arguments"))

        function_call = metadata.get("function_call")
        if isinstance(function_call, dict):
            payloads.append(function_call.get("arguments"))

        for payload in payloads:
            parsed: Any = payload
            if isinstance(payload, str):
                parsed = self._parse_json(payload)
            if isinstance(parsed, list):
                parsed = {"memories": parsed}
            if not isinstance(parsed, dict):
                continue

            memories = parsed.get("memories")
            if isinstance(memories, list):
                return parsed

            # Be tolerant of a single candidate object as tool arguments while
            # still requiring the fields that identify an actual memory record.
            if isinstance(parsed.get("content"), str) and parsed.get("memory_type"):
                return {"memories": [parsed]}

        return {}

    @staticmethod
    def _summary_from_tool_calls(metadata: dict[str, Any]) -> str:
        """Recover a plain topic summary from simple tool-call arguments."""

        tool_calls = metadata.get("tool_calls")
        calls = tool_calls if isinstance(tool_calls, list) else []
        function_call = metadata.get("function_call")
        if isinstance(function_call, dict):
            calls = [*calls, {"function": function_call}]

        for call in calls:
            if not isinstance(call, dict):
                continue
            function = call.get("function")
            if not isinstance(function, dict):
                continue
            args = function.get("arguments")
            if isinstance(args, str):
                try:
                    args = json.loads(args)
                except Exception:
                    continue
            if not isinstance(args, dict):
                continue
            for key in ("summary", "text", "content"):
                value = args.get(key)
                if isinstance(value, str) and value.strip():
                    return value.strip()
        return ""

    async def _apply(
        self,
        candidate: MemoryCandidate,
        source_ids: list[str],
        allowed_ids: set[str],
        request_context: RequestContext | None = None,
        session_id: str | None = None,
    ) -> set[str]:
        """Apply an LLM-proposed candidate and return every affected memory ID.

        ``session_id`` is the originating interaction's provenance session; it
        is recorded on the observation row written by whichever mutation path
        runs (reinforce, create, or the refine below).
        """

        matches = await self.retriever.search(
            candidate.content, limit=12, request_context=request_context
        )
        # A named, shown, active reinforce target's stored topic wins over a
        # model copy-drift in the candidate — topic ONLY, never memory_type — so
        # the exact-equality compatibility filter below can match the target the
        # extractor pointed at. _reinforcement_reason stays the real guard.
        if candidate.reinforces_memory_id and candidate.reinforces_memory_id in allowed_ids:
            named = await self.db.get_memory(candidate.reinforces_memory_id)
            if named is not None and named.status == "active" and named.topic != candidate.topic:
                log.debug(
                    "reinforce topic affinity: candidate topic %r -> named target %s topic %r",
                    candidate.topic,
                    named.id,
                    named.topic,
                )
                candidate.topic = named.topic
        compatible = [
            m
            for m in matches
            if m.memory.topic == candidate.topic
            and m.memory.memory_type == candidate.memory_type
            and m.memory.status == "active"
        ]

        # Prefer an explicit reinforcement target selected from the bounded set
        # of nearby memories shown to the extraction model. It is only a hint:
        # deterministic compatibility/similarity checks still gate mutation.
        best = None
        if candidate.reinforces_memory_id and candidate.reinforces_memory_id in allowed_ids:
            best = next(
                (m for m in compatible if m.memory.id == candidate.reinforces_memory_id),
                None,
            )
        if best is None and compatible:
            best = compatible[0]

        reinforcement_reason = self._reinforcement_reason(candidate, best)
        if reinforcement_reason and best is not None:
            lexical = lexical_similarity(candidate.content, best.memory.content)
            reinforced = await self.db.reinforce_memory(
                best.memory.id,
                confidence=candidate.confidence,
                importance=candidate.importance,
                source_event_ids=source_ids,
                # The learner's evidence is the user's own statements, even for
                # explicit_correction candidates.
                evidence_type="user_assertion",
                session_id=session_id,
                reinforcement_metadata={
                    "method": reinforcement_reason,
                    "operation_hint": candidate.operation_hint,
                    "lexical_similarity": round(lexical, 4),
                    "semantic_similarity": round(best.semantic_score, 4),
                    "retrieval_score": round(best.score, 4),
                    "request_context": request_context.compact() if request_context else {},
                },
            )
            if reinforced is not None:
                return {best.memory.id}

        # Refine pre-check (issue #34): an unmarked supersede proposal naming one
        # compatible, lexically-related target refines that memory in place
        # instead of superseding it. This is NOT the reinforcement gate — the
        # _reinforcement_reason exclusion below is untouched and invariant 4
        # holds for it; this route is gated by the extractor's named target +
        # explicit_correction=False + deterministic type/topic/similarity
        # checks. Candidate valid_from/valid_until are intentionally ignored:
        # the target keeps its own validity window. Any decline falls through
        # to the create + supersede path unchanged.
        if candidate.operation_hint == "supersede":
            refined_ids = await self._refine_supersede(
                candidate, source_ids, allowed_ids, request_context, session_id=session_id
            )
            if refined_ids is not None:
                return refined_ids

        # Deterministic episodic duplicate-skip: an episodic candidate that is
        # near-verbatim (memory.dedup_similarity) to a still-live active episodic
        # memory in the nearby set adds no new information, so skip the create
        # entirely: zero mutations, no observation, no dirty-topic; the raw
        # events remain the record. Recency deliberately matches the retirement
        # window: an aged-but-recently-accessed twin stays a live anchor.
        # Explicit corrections and supersede proposals never skip here so the
        # create + supersede path below stays reachable for them.
        # The counter is diagnostic and best-effort: a retried learn job may
        # re-count a skip.
        # ponytail: nearby-set scan, not corpus-wide dedupe; upgrade path =
        # dedicated episodic similarity arm in retrieval.
        if (
            candidate.memory_type == "episodic"
            and candidate.operation_hint != "supersede"
            and not candidate.explicit_correction
        ):
            recency_cutoff = datetime.now(timezone.utc) - timedelta(
                days=self.config.memory.episodic_retention_days
            )
            for m in matches:
                if (
                    m.memory.memory_type == "episodic"
                    and m.memory.status == "active"
                    and (
                        m.memory.updated_at >= recency_cutoff
                        or (
                            m.memory.last_accessed_at is not None
                            and m.memory.last_accessed_at >= recency_cutoff
                        )
                    )
                ):
                    similarity = lexical_similarity(candidate.content, m.memory.content)
                    if similarity >= self.config.memory.dedup_similarity:
                        log.info(
                            "episodic duplicate-skip: new episodic candidate matches active"
                            " episodic %s at lexical similarity %.3f (sources %s); skipping create",
                            m.memory.id,
                            similarity,
                            source_ids,
                        )
                        await self.db.increment_meta_value("episodic_skips_total")
                        return set()

        new_memory = Memory(
            memory_type=candidate.memory_type,
            topic=candidate.topic,
            content=candidate.content,
            importance=candidate.importance,
            confidence=candidate.confidence,
            source_event_ids=source_ids,
            metadata={
                "extraction_reason": candidate.reason,
                "origin_context": request_context.compact() if request_context else {},
            },
            valid_from=candidate.valid_from,
            valid_until=candidate.valid_until,
        )
        await self.db.create_memory(
            new_memory, evidence_type="user_assertion", session_id=session_id
        )
        vector = await self.embeddings.embed(new_memory.content)
        if vector is not None:
            await self.db.set_embedding(new_memory.id, self.config.embeddings.model, vector)

        affected = {new_memory.id}
        if candidate.operation_hint == "supersede":
            for old_id in candidate.supersedes_memory_ids:
                if old_id not in allowed_ids:
                    log.debug("supersede skipped: id %s not in shown memory set", old_id)
                    continue
                old = await self.db.get_memory(old_id)
                if not old or old.status != "active":
                    log.debug(
                        "supersede skipped: id %s not active (%s)",
                        old_id,
                        "missing" if not old else old.status,
                    )
                    continue
                topic_equivalent = old.topic == candidate.topic or topic_slug_similarity(
                    old.topic, candidate.topic
                ) >= self.config.memory.topic_canonical_floor
                if not topic_equivalent and not candidate.explicit_correction:
                    log.debug(
                        "supersede skipped: id %s topic mismatch (%s != %s)",
                        old_id,
                        old.topic,
                        candidate.topic,
                    )
                    continue
                if old.topic != candidate.topic and not candidate.explicit_correction:
                    log.debug(
                        "supersede topic-equivalence relaxation: id %s topic %r accepted for candidate topic %r",
                        old_id,
                        old.topic,
                        candidate.topic,
                    )
                lexical = lexical_similarity(old.content, candidate.content)
                related = lexical >= self.config.memory.supersede_similarity_floor
                if related or candidate.explicit_correction:
                    await self.db.supersede_memory(old.id, new_memory.id)
                    affected.add(old.id)
                else:
                    log.debug("supersede skipped: similarity %.3f below floor", lexical)
        return affected

    async def _refine_supersede(
        self,
        candidate: MemoryCandidate,
        source_ids: list[str],
        allowed_ids: set[str],
        request_context: RequestContext | None = None,
        session_id: str | None = None,
    ) -> set[str] | None:
        """Refine an unmarked single-target supersede proposal in place (issue #34).

        An elaboration that names exactly one shown, active, exact-type,
        topic-equivalent target and stays above the supersede similarity floor
        is applied as a refine: the target keeps its id, observation chain, and
        validity window while its content converges to the newer wording.
        Topic-equivalent means the stored topic may be a slug variant of the
        candidate's above memory.topic_canonical_floor; the type stays exact.
        Every gate here is deterministic; the LLM only names the target.
        ``session_id`` is the provenance session carried onto the refine
        observation. Returns the refined id set, or None to decline so the
        caller falls through to the create + supersede path unchanged.
        """

        if candidate.explicit_correction or len(candidate.supersedes_memory_ids) != 1:
            return None
        old_id = candidate.supersedes_memory_ids[0]
        if old_id not in allowed_ids:
            log.debug("refine declined: id %s not in shown memory set", old_id)
            return None
        old = await self.db.get_memory(old_id)
        if not old or old.status != "active":
            log.debug(
                "refine declined: id %s not active (%s)",
                old_id,
                "missing" if not old else old.status,
            )
            return None
        if old.memory_type != candidate.memory_type:
            log.debug(
                "refine declined: id %s type mismatch (%s != %s)",
                old_id,
                old.memory_type,
                candidate.memory_type,
            )
            return None
        topic_equivalent = old.topic == candidate.topic or topic_slug_similarity(
            old.topic, candidate.topic
        ) >= self.config.memory.topic_canonical_floor
        if not topic_equivalent:
            log.debug("refine declined: id %s topic mismatch (%s)", old_id, old.topic)
            return None
        if old.topic != candidate.topic:
            log.debug(
                "refine topic-equivalence relaxation: id %s topic %r accepted for candidate topic %r",
                old_id,
                old.topic,
                candidate.topic,
            )
        sim = lexical_similarity(old.content, candidate.content)
        if sim < self.config.memory.supersede_similarity_floor:
            log.debug("refine declined: similarity %.3f below floor", sim)
            return None

        refined = await self.db.reinforce_memory(
            old.id,
            confidence=candidate.confidence,
            importance=candidate.importance,
            source_event_ids=source_ids,
            # The learner's evidence is the user's own statements.
            evidence_type="user_assertion",
            session_id=session_id,
            content=candidate.content,
            reinforcement_metadata={
                "method": "refine",
                "operation_hint": candidate.operation_hint,
                "lexical_similarity": round(sim, 4),
                "request_context": request_context.compact() if request_context else {},
            },
        )
        if refined is None:
            return None
        vector = await self.embeddings.embed(refined.content)
        if vector is not None:
            await self.db.set_embedding(refined.id, self.config.embeddings.model, vector)
        log.info(
            "refined memory %s from unmarked supersede proposal (lexical=%.3f, sources=%d)",
            refined.id,
            sim,
            len(source_ids),
        )
        return {refined.id}

    def _reinforcement_reason(self, candidate: MemoryCandidate, best: Any) -> str | None:
        """Return the deterministic reason a candidate may reinforce a memory.

        Reinforcement is intentionally stricter than retrieval. Exact type and
        topic compatibility are established before this helper is called. A
        supersede/correction proposal can never be converted into reinforcement
        merely because the new wording is similar to the old state.
        """

        if best is None or candidate.operation_hint == "supersede" or candidate.explicit_correction:
            return None

        lexical = lexical_similarity(candidate.content, best.memory.content)
        semantic = best.semantic_score
        cfg = self.config.memory

        if lexical >= cfg.reinforce_similarity:
            return "lexical_equivalence"

        if semantic >= cfg.reinforce_semantic_similarity:
            return "semantic_equivalence"

        if candidate.operation_hint == "reinforce":
            evidence_ok = (
                lexical >= cfg.reinforce_hint_min_lexical
                or semantic >= cfg.reinforce_hint_min_semantic
            )
            if best.score >= cfg.reinforce_hint_min_score and evidence_ok:
                if candidate.reinforces_memory_id == best.memory.id:
                    return "model_targeted_reinforce"
                return "model_reinforce_hint"

        return None

    async def refresh_topic_summary(self, topic: str, model: str) -> bool:
        """Incrementally refresh one dirty topic summary.

        This is the "incremental" timescale. A successful call consumes only a
        bounded batch of changed memory IDs. The prompt contains the current
        summary, those changed records, and a small amount of current topic
        context. It does not resend the entire topic corpus on each turn.
        """

        dirty_updates = await self.db.get_topic_updates(
            topic, limit=self.config.learning.topic_summary_max_changed_memories
        )
        if not dirty_updates:
            return False
        changed_ids = [memory_id for memory_id, _created_at in dirty_updates]

        active_count = await self.db.count_active_topic_memories(topic)
        if active_count == 0:
            # The active set is empty (e.g. deterministic episodic retirement
            # archived every row). Consume the dirty batch AND clear the
            # derived summary deterministically: stale text naming archived
            # memories must never survive into injection. An empty topic gets
            # no summary LLM call (invariant 2's cheap side and zero budget).
            await self.db.clear_topic_updates(topic, dirty_updates)
            current = await self.db.get_topic(topic)
            if current is not None and current.summary:
                await self.db.upsert_topic(
                    TopicSummary(topic=topic, summary="", memory_count=0)
                )
            return False
        if active_count < self.config.learning.topic_summary_min_memories:
            # There is not enough evidence to justify a summary yet. Consume the
            # current dirty batch; future memories will mark the topic dirty again.
            await self.db.clear_topic_updates(topic, dirty_updates)
            return False

        current = await self.db.get_topic(topic)
        changed = await self.db.list_memories_by_ids(changed_ids)

        if current is None:
            # Bootstrap once from a bounded recent sample. Subsequent updates are
            # incremental, so topic growth does not make every learning call larger.
            bootstrap = await self.db.list_active_topic_memories(
                topic, limit=self.config.learning.topic_summary_bootstrap_max_memories
            )
            lines = "\n".join(
                f"- [{m.status} | {m.memory_type}] {m.content}" for m in bootstrap
            )
            prompt = f"""Create a compact current-state persistent-memory summary for this topic.
Preserve meaningful uncertainty or disagreement. Do not invent facts. Prefer current active state over obsolete history.

Topic: {topic}
Active memory sample ({len(bootstrap)} of {active_count} active memories):
{lines}
"""
        else:
            changed_set = set(changed_ids)
            context_memories = await self.db.list_active_topic_memories(
                topic,
                limit=self.config.learning.topic_summary_context_memories
                + len(changed_ids),
            )
            context_memories = [
                memory
                for memory in context_memories
                if memory.id not in changed_set
            ][: self.config.learning.topic_summary_context_memories]

            changed_lines = "\n".join(
                f"- {m.id} | status={m.status} | type={m.memory_type} | {m.content}"
                + (f" | superseded_by={m.superseded_by}" if m.superseded_by else "")
                for m in changed
            ) or "(none)"
            context_lines = "\n".join(
                f"- [{m.memory_type}] {m.content}" for m in context_memories
            ) or "(none)"
            prompt = f"""Update an existing persistent-memory topic summary using the changed memory records below.
Preserve still-valid information from the current summary. Incorporate new active information. If a changed record is superseded, remove or qualify outdated statements it previously supported. Preserve meaningful uncertainty or disagreement. Do not invent facts. Return only the updated summary text. Do not call tools or functions.

Topic: {topic}

Current summary:
{current.summary}

Changed memory records:
{changed_lines}

Small current-topic context sample:
{context_lines}
"""

        result = await self.upstream.learning_chat_completion(
            model=model,
            messages=[
                {
                    "role": "system",
                    "content": "Maintain a compact, accurate current-state topic summary from persistent memory. Return plain text directly in assistant content. Do not call tools or functions.",
                },
                {"role": "user", "content": prompt},
            ],
            base_url=self.config.learning.base_url or None,
            api_key=self.config.learning.api_key,
            timeout_seconds=self.config.learning.timeout_seconds,
            max_tokens=self.config.learning.topic_summary_max_tokens,
            extra_body=self.config.learning.extra_body,
        )
        summary, metadata = extract_nonstream_assistant(result)
        summary = summary.strip()
        if not summary:
            summary = self._summary_from_tool_calls(metadata)
            if summary:
                log.info(
                    "topic summary used tool-call arguments for topic %r (%s)",
                    topic,
                    self._response_diagnostics(result),
                )
        if not summary:
            # Empty final content is common with reasoning-capable local models
            # when the completion budget is consumed by hidden/reasoning tokens,
            # and some tool parsers can also produce unusable tool calls. Replaying
            # the identical durable job several times is both expensive and
            # unlikely to help. Topic summaries are an optimization, while
            # detailed active memories remain authoritative, so degrade safely to
            # a bounded deterministic active-memory summary instead.
            summary = await self._deterministic_topic_fallback(topic, active_count)
            log.warning(
                "topic summary model returned no usable final content for topic %r; "
                "using deterministic fallback instead of retrying (%s)",
                topic,
                self._response_diagnostics(result),
            )

        # Skip the write when the regenerated summary is unchanged (modulo
        # whitespace/case). An identical summary must not bump topics.updated_at,
        # which feeds the global session-pin watermark (database.py memory_state_watermark).
        # Scope: this only removes the redundant topics-side bump; memory-write
        # bumps in the same turn still move the watermark, and an LLM regeneration
        # that reworded the summary is intentionally treated as changed (text
        # equality is the conservative bar; the deterministic fallback path is
        # where identical regeneration actually occurs). Trade-off: memory_count
        # may go stale, but it is display-only (compiler.py, GET /topics).
        if current is None or normalize_text(summary) != normalize_text(current.summary):
            await self.db.upsert_topic(
                TopicSummary(topic=topic, summary=summary, memory_count=active_count)
            )
        # Clear only the exact dirty IDs captured before the model call. New
        # changes that arrived while the summary was running stay dirty.
        await self.db.clear_topic_updates(topic, dirty_updates)
        return (await self.db.count_topic_updates(topic)) > 0

    async def _deterministic_topic_fallback(self, topic: str, active_count: int) -> str:
        """Build a bounded no-LLM summary when the model returns no final text.

        This deliberately contains only active canonical memory content. It is
        less compact than a model-generated summary but cannot invent state and
        prevents a permanently empty reasoning-model response from retrying the
        same topic job up to ``max_attempts`` times.
        """

        limit = max(1, self.config.learning.topic_summary_fallback_memories)
        memories = await self.db.list_active_topic_memories(topic, limit=limit)
        if not memories:
            return "No active memories currently remain for this topic."
        lines = [
            f"- [{memory.memory_type}] {compact_whitespace(memory.content)[:800]}"
            for memory in memories
        ]
        header = "Current active memory state"
        if active_count > len(memories):
            header += f" (bounded sample of {len(memories)} of {active_count} active memories)"
        return f"{header}:\n" + "\n".join(lines)

    @staticmethod
    def _response_diagnostics(result: dict[str, Any]) -> str:
        """Return non-content diagnostics for an empty learning response."""

        choices = result.get("choices") or []
        choice = choices[0] if choices and isinstance(choices[0], dict) else {}
        message = choice.get("message") if isinstance(choice, dict) else {}
        message = message if isinstance(message, dict) else {}
        reasoning = message.get("reasoning_content")
        if reasoning is None:
            reasoning = message.get("reasoning")
        reasoning_chars = len(reasoning) if isinstance(reasoning, str) else 0
        tool_calls = message.get("tool_calls")
        tool_calls = tool_calls if isinstance(tool_calls, list) else []
        tool_names: list[str] = []
        for call in tool_calls:
            if not isinstance(call, dict):
                continue
            function = call.get("function")
            if isinstance(function, dict) and isinstance(function.get("name"), str):
                tool_names.append(function["name"][:80])
        if isinstance(message.get("function_call"), dict):
            name = message["function_call"].get("name")
            if isinstance(name, str):
                tool_names.append(name[:80])
        usage = result.get("usage") if isinstance(result.get("usage"), dict) else {}
        completion_tokens = usage.get("completion_tokens") if isinstance(usage, dict) else None
        return (
            f"finish_reason={choice.get('finish_reason')!r}, "
            f"tool_calls={len(tool_calls)}, tool_names={tool_names!r}, "
            f"reasoning_chars={reasoning_chars}, completion_tokens={completion_tokens!r}"
        )


class LearningWorker:
    def __init__(
        self,
        db: Database,
        learner: MemoryLearner,
        config: AppConfig,
        active_requests: ActiveRequestCounter | None = None,
        consolidator: MemoryConsolidator | None = None,
    ):
        self.db = db
        self.learner = learner
        self.config = config
        self._active_requests = active_requests
        self.consolidator = consolidator
        # -inf makes the first poll due unconditionally; 0.0 only made it due
        # once the monotonic epoch itself exceeded 60s, which fresh-boot CI
        # runners violate.
        self._last_consolidation_sweep = float("-inf")
        # -inf so the very first poll is due, same rationale as the sweep stamp.
        self._last_episodic_retirement = float("-inf")
        self._task: asyncio.Task[None] | None = None
        self._stop = asyncio.Event()

    def start(self) -> None:
        if self.config.learning.enabled and self._task is None:
            self._task = asyncio.create_task(
                self._run(), name="infinitum-learning-worker"
            )

    async def stop(self) -> None:
        self._stop.set()
        if self._task:
            try:
                await asyncio.wait_for(self._task, timeout=STOP_GRACE_SECONDS)
            except TimeoutError:
                self._task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await self._task
            self._task = None

    async def _run(self) -> None:
        while not self._stop.is_set():
            # Defer job START only; a check->claim race with a request
            # starting right now is harmless. The queue is durable, so the
            # skipped work runs on a later poll once the upstream has been
            # idle for the full grace window.
            counter = self._active_requests
            if self.config.learning.skip_when_upstream_busy and counter is not None:
                grace = self.config.learning.upstream_idle_grace_seconds
                busy = counter.value > 0 or (
                    grace > 0
                    and time.monotonic() - counter.last_busy < grace
                )
                if busy:
                    log.debug("deferring learning job start; upstream busy or within idle grace")
                    try:
                        await asyncio.wait_for(
                            self._stop.wait(),
                            timeout=self.config.learning.poll_interval_seconds,
                        )
                    except TimeoutError:
                        pass
                    continue
            # Sweeps pause with the same deferral above: the tick is only
            # stamped when the sweep actually runs, so deferred iterations
            # never advance it.
            if (
                self.config.learning.consolidation
                and self.consolidator
                and self.config.learning.model
                and time.monotonic() - self._last_consolidation_sweep
                >= _CONSOLIDATION_SWEEP_SECONDS
            ):
                self._last_consolidation_sweep = time.monotonic()
                await self.db.ensure_consolidation_jobs(
                    self.config.learning.consolidation_interval_seconds,
                    _CONSOLIDATION_SWEEP_BATCH,
                    model=self.config.learning.model or "",
                    min_changed=self.config.learning.consolidation_min_changed_memories,
                )
            # Deterministic episodic retirement: gated ONLY by memory.enabled
            # and a positive retention window — never by the consolidation
            # model gate above, since no LLM runs on this path (invariant 2).
            if (
                self.config.memory.enabled
                and self.config.memory.episodic_retention_days > 0
                and time.monotonic() - self._last_episodic_retirement
                >= _EPISODIC_RETIRE_SECONDS
            ):
                self._last_episodic_retirement = time.monotonic()
                await self._retire_stale_episodic()
            cutoff = (
                datetime.now(timezone.utc)
                - timedelta(
                    seconds=self.config.learning.timeout_seconds + STALE_LOCK_GRACE_SECONDS
                )
            ).isoformat()
            job = await self.db.claim_job(stale_cutoff=cutoff)
            if not job:
                try:
                    await asyncio.wait_for(
                        self._stop.wait(), timeout=self.config.learning.poll_interval_seconds
                    )
                except asyncio.TimeoutError:
                    pass
                continue
            # Poison-loop guard: claim increments attempts BEFORE this check,
            # so a strict > keeps the legitimate final retry (attempts == max)
            # executable, matching the old exception-path ceiling exactly.
            if job["attempts"] > self.config.learning.max_attempts:
                await self.db.fail_job(job["id"], "max attempts exceeded", retry=False)
                continue
            try:
                followup_topic: str | None = None
                followup_model: str = ""
                if job["job_type"] == "learn_interaction":
                    await self.learner.learn(job["payload"])
                elif job["job_type"] == "refresh_topic_summary":
                    topic = str(job["payload"].get("topic") or "")
                    model = (
                        self.config.learning.model
                        or str(job["payload"].get("model") or "")
                    )
                    if topic and model:
                        if await self.learner.refresh_topic_summary(topic, model):
                            followup_topic = topic
                            followup_model = model
                elif job["job_type"] == "consolidate_topic":
                    topic = str(job["payload"].get("topic") or "")
                    model = (
                        self.config.learning.model
                        or str(job["payload"].get("model") or "")
                    )
                    if topic and model:
                        await self.consolidator.consolidate_topic(
                            topic,
                            model,
                            continuation=bool(job["payload"].get("continuation")),
                        )
                    else:
                        log.warning(
                            "consolidation job %s skipped: missing %s",
                            job["id"],
                            "topic" if not topic else "learning.model",
                        )
                        await self.db.fail_job(
                            job["id"],
                            "consolidation skipped: missing topic or learning.model",
                            retry=False,
                        )
                        continue
                else:
                    raise RuntimeError(f"unknown job_type {job['job_type']!r}")
                await self.db.finish_job(job["id"])
                if followup_topic:
                    # The just-finished job is no longer "running", so remaining
                    # dirty rows can safely create one debounced follow-up job.
                    await self.db.ensure_topic_summary_job(
                        followup_topic,
                        model=followup_model,
                        debounce_seconds=self.config.learning.topic_summary_debounce_seconds,
                        update_threshold=self.config.learning.topic_summary_update_threshold,
                    )
            except Exception as exc:
                log.exception("learning job %s failed", job["id"])
                retry = job["attempts"] < self.config.learning.max_attempts
                await self.db.fail_job(
                    job["id"],
                    str(exc),
                    retry=retry,
                    delay_seconds=min(60.0, 2.0 ** job["attempts"]),
                )

    async def _retire_stale_episodic(self) -> int:
        """One bounded archival pass plus per-topic dirty marking; returns count.

        The cutoff window deliberately mirrors the learner's episodic
        duplicate-skip guard. Results are grouped by topic so the existing
        dirty-row/job coalescing in mark_topic_dirty bounds refresh-job volume
        regardless of batch size.
        """
        cutoff = (
            datetime.now(timezone.utc)
            - timedelta(days=self.config.memory.episodic_retention_days)
        ).isoformat()
        retired = await self.db.retire_stale_episodic(cutoff, _EPISODIC_RETIRE_BATCH)
        if not retired:
            return 0
        by_topic: dict[str, list[str]] = {}
        for memory_id, topic in retired:
            by_topic.setdefault(topic, []).append(memory_id)
        if not self.config.learning.topic_summaries:
            # Same feature gate learn() honors: summaries off means no
            # refresh-job churn from retired rows either.
            return len(retired)
        for topic, memory_ids in sorted(by_topic.items()):
            await self.db.mark_topic_dirty(
                topic,
                memory_ids,
                model=self.config.learning.model,
                debounce_seconds=self.config.learning.topic_summary_debounce_seconds,
                update_threshold=self.config.learning.topic_summary_update_threshold,
            )
        log.info("episodic retirement archived %d stale episodic memories", len(retired))
        return len(retired)


# Startup embedding backfill (N2 todo 6, GAP-8). Bounded probe batch per pass;
# the plan fixes the batch cap, so one embed call per text never buffers more
# than this many vectors in RAM.
_BACKFILL_BATCH = 16


async def embedding_backfill_sweep(
    db: Database, embeddings: EmbeddingClient, config: AppConfig
) -> None:
    """Heal vectorless active memories at startup (model-scoped, cursor-only).

    The startup probe IS the selector: there is NO sticky done flag, so a
    failed embed leaves the meta cursor ``vector_backfill_cursor:<model>``
    below the failed id and the next startup retries exactly those ids
    (Metis E7). The cursor advances per successfully embedded id (monotonic
    max, ids probed ascending), so a mid-batch failure or a crash never skips
    an unhealed row. An empty probe terminates the sweep after a full pass —
    this is a one-shot coroutine, never a sleep loop; the next boot's probe is
    the idle check. Started with ``asyncio.create_task`` from ``build_runtime``
    and never awaited (invariant 5: learning stays off the foreground path).
    """
    # First statement returns before any await, so a disabled-embeddings task
    # spawned by tests/CI finishes on its first scheduling tick.
    if not config.embeddings.enabled:
        return
    model = config.embeddings.model
    key = f"vector_backfill_cursor:{model}"
    cursor = await db.get_meta_value(key) or ""
    while True:
        ids = await db.vector_backfill_probe(model, cursor, _BACKFILL_BATCH)
        if not ids:
            return
        for memory_id in ids:
            memory = await db.get_memory(memory_id)
            if memory is None:
                # Row deleted between probe and fetch: it can never be
                # selected again, so carry the cursor past it.
                cursor = memory_id
                await db.set_meta_value(key, cursor)
                continue
            try:
                vector = await embeddings.embed(memory.content)
            except Exception as exc:  # graceful degradation is intentional here
                log.warning(
                    "embedding backfill failed for %s (%s); cursor kept at %r,"
                    " these ids retry at next startup",
                    memory_id,
                    exc,
                    cursor,
                )
                return
            if vector is None:
                # EmbeddingClient's own swallowed failure mode: stopping here
                # (not spinning) is what makes "next startup retries" true.
                log.warning(
                    "embedding backfill got no vector for %s; cursor kept at %r,"
                    " these ids retry at next startup",
                    memory_id,
                    cursor,
                )
                return
            await db.set_embedding(memory_id, model, vector)
            cursor = memory_id
            await db.set_meta_value(key, cursor)

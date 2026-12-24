"""Create isolated snapshots through the existing scripted HTTP benchmark runner."""

import argparse
import asyncio
import json
import sqlite3
from collections import Counter
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from benchmarks.corpus import load_scenarios
from benchmarks.runner import run_scenario

from .compare import compare, require
from .reference import ROOT, verify


def capture(scenario, tmp):
    paths = []

    def checkpoint(conn):
        file = tmp / f"turn-{len(paths)}.db"
        with closing(sqlite3.connect(file)) as backup:
            conn.backup(backup)
        paths.append(file)

    result = run_scenario(scenario, checkpoint=checkpoint)
    require(result.ok, f"{scenario.name}: Python scenario expectations failed")
    expected = 1 + len(scenario.turns) + int(scenario.consolidation)
    require(len(paths) == expected, f"{scenario.name}: missing checkpoint")
    return paths


def cases(scenario, index, last, path):
    ctx = scenario.context.model_dump()
    requests = []

    def add(text, view="current", as_of=None):
        search = dict(op="search", context=ctx, query=text, temporal_view=view)
        if as_of:
            search["as_of"] = as_of
        requests.append(search)
        requests.append(dict(op="compile", context=ctx, messages=[dict(role="user", content=text)]))

    # Current turn before Python learning, then probes after the relevant jobs drain.
    if index < len(scenario.turns):
        add(scenario.turns[index].user)
    probes = []
    if 0 < index <= len(scenario.turns):
        probes.append(scenario.turns[index - 1].probe)
    if last:
        probes.append(scenario.final_probe)
    for probe in probes:
        if probe is not None:
            add(probe.query, probe.temporal_view, probe.as_of)
            if probe.must_demote:
                add(probe.query, "all")
    if last:
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
            for table, op in (("events", "event"), ("memories", "memory")):
                requests.extend(
                    dict(op=op, id=row[0])
                    for row in db.execute(f"SELECT id FROM {table} ORDER BY id")
                )
    return requests


async def run(binary, scenario, tmp, counters):
    paths = capture(scenario, tmp)
    candidates = tmp / "candidate.yaml"
    candidates.write_text("memory:\n  full_scan_threshold: 0\n")
    for i, path in enumerate(paths):
        batch = cases(scenario, i, i == len(paths) - 1, path)
        if not batch:
            continue
        for tokenizer in counters:
            for config in (None, candidates):
                settings = "default" if config is None else "candidate"
                label = f"{scenario.name}/{i}/{settings}/{tokenizer}"
                stats, _ = await compare(binary, path, batch, config, tokenizer, label=label)
                yield stats


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("build/infinitum"))
    parser.add_argument("--both-tokenizers", action="store_true")
    args = parser.parse_args()
    commit = verify()
    scenarios = load_scenarios(ROOT / "benchmarks/scenarios")
    require(len(scenarios) == 16, "incomplete Python corpus")
    counters = ["fallback", "cl100k_base"] if args.both_tokenizers else ["fallback"]
    totals = Counter()

    async def run_all():
        for scenario in scenarios:
            with TemporaryDirectory() as directory:
                async for stats in run(args.binary, scenario, Path(directory), counters):
                    totals.update(stats)
            print(f"PASS {scenario.name}", flush=True)

    asyncio.run(run_all())
    for key in ("ranked_hits", "nonempty_blocks", "full", "candidates", "event", "memory"):
        require(totals[key] > 0, f"no coverage for {key}")
    print(
        json.dumps(
            {"reference": commit, "scenarios": len(scenarios), "passed": totals}, sort_keys=True
        )
    )


if __name__ == "__main__":
    main()

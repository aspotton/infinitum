"""Measure cold and warm Go retrieval against disposable lexical stores."""

import argparse
import asyncio
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory

from infinitum.database import Database

from .compare import require
from .edges import seed_scale
from .http_contract import service
from .scan_bench import probe


async def run(binary: Path, rounds: int) -> None:
    with TemporaryDirectory() as directory:
        tmp = Path(directory)
        path = tmp / "scale.db"
        db = Database(str(path))
        await db.connect()
        await db.close()
        for size in (10_000, 25_000, 50_000):
            seed_scale(path, size)
            with service([binary], tmp, path) as (port, _):
                # The length window forces a full scan. Only the last row matches.
                query = "needle " + "y" * 20
                cold, ids, state, detail = probe(port, query)
                require(state == "built" and ids == ("m00000",), f"{size}: {state} {detail}")
                warm = []
                for _ in range(rounds):
                    times, repeated, cache, info = probe(port, query)
                    require(cache == "hit" and repeated == ids, f"{size}: {cache} {info}")
                    warm.append(times["retrieval"])
                print(
                    f"active={size} cold_ms={cold['retrieval']:.2f} "
                    f"warm_median_ms={median(warm):.2f} rounds={rounds} {detail}",
                    flush=True,
                )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("build/infinitum"))
    parser.add_argument("--rounds", type=int, default=5)
    args = parser.parse_args()
    if not 1 <= args.rounds <= 100:
        parser.error("Use 1 to 100 warm rounds.")
    asyncio.run(run(args.binary.resolve(), args.rounds))

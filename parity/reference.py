"""Refuse to compare a changed Python reference or a reduced scenario set."""

import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = Path(__file__).with_name("python-reference.json")


def digest(pattern: str) -> str:
    paths = sorted(p for p in ROOT.glob(pattern) if p.is_file())
    if not paths:
        raise ValueError(f"missing Python reference files matching {pattern}")
    sha = hashlib.sha256()
    for path in paths:
        sha.update(path.relative_to(ROOT).as_posix().encode() + b"\0")
        sha.update(hashlib.sha256(path.read_bytes()).digest())
    return sha.hexdigest()


def verify() -> str:
    reference = json.loads(MANIFEST.read_text())
    for pattern, expected in reference["sha256"].items():
        if digest(pattern) != expected:
            raise ValueError(f"{pattern} differs from Python reference {reference['commit']}")
    return reference["commit"]


if __name__ == "__main__":
    print(verify())

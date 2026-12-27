"""Full-scan cap behavior: truncation is reported, and a bigger store is read.

Regression pins for raising the 5,000-row full-scan cap: a whole-corpus scan now
reaches rows that used to fall outside the capped window, and a scan that really
does run out of budget publishes the same debug signal the Go runtime does
instead of truncating silently.

Seeding recipe (same as the pagination route tests): create the schema with
Database(path)+connect()+close(), then bulk-insert raw rows with sqlite3. Rows
share one updated_at so the scan window is decided by the id tie-break, exactly
like the parity scale fixture: the last row a complete scan reads is m00000.
"""

import sqlite3
import tempfile
from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient

import infinitum.retrieval as retrieval
from infinitum.app import create_app
from infinitum.config import AppConfig
from infinitum.database import Database
from infinitum.models import RequestContext

_OLD_CAP = 5000
_TIME = datetime(2026, 1, 1, tzinfo=UTC).isoformat()
_INSERT = (
    "INSERT INTO memories(id, memory_type, topic, content, status, importance,"
    " confidence, observation_count, created_at, updated_at, metadata_json)"
    " VALUES (?,?,?,?,?,?,?,?,?,?,?)"
)


def _rows(start: int, count: int) -> list[tuple]:
    """Filler rows whose rare short row is the scan's last read (m00000)."""
    return [
        (
            f"m{i:05d}",
            "fact",
            "z" * 60,
            "needle" if not i else "x" * 70,
            "active",
            0.5,
            0.7,
            1,
            _TIME,
            _TIME,
            "{}",
        )
        for i in range(start, start + count)
    ]


def _insert(path: str, rows: list[tuple]) -> None:
    conn = sqlite3.connect(path)
    conn.executemany(_INSERT, rows)
    conn.commit()
    conn.close()


def _cfg(path: str, threshold: int) -> AppConfig:
    cfg = AppConfig()
    cfg.memory.database_path = path
    # A threshold above the store pins the dispatch to the whole-corpus scan,
    # which is the path the cap governs.
    cfg.memory.full_scan_threshold = threshold
    cfg.embeddings.enabled = False
    return cfg


async def _seed(path: str, count: int) -> None:
    schema = Database(path)
    await schema.connect()
    await schema.close()
    _insert(path, _rows(0, count))


def _cap_flag(response) -> bool:
    return response.headers.get("x-infinitum-scan-cap-reached", "false").lower() == "true"


async def test_full_scan_reaches_the_row_beyond_the_old_cap():
    with tempfile.TemporaryDirectory() as tmp:
        path = f"{tmp}/runtime.db"
        await _seed(path, _OLD_CAP + 1)
        app = create_app(_cfg(path, threshold=_OLD_CAP + 999))
        with TestClient(app) as client:
            response = client.post(
                "/memory/search",
                json={"query": "needle", "limit": 8},
                headers={"X-Infinitum-Debug": "true"},
            )
        assert response.status_code == 200, response.text
        ids = [hit["memory"]["id"] for hit in response.json()]
        assert "m00000" in ids, "the whole-corpus scan still stops at the old cap"
        assert not _cap_flag(response), "a scan that read everything must not report the cap"


async def test_cap_pinned_at_the_old_limit_loses_the_row_and_says_so(
    monkeypatch: pytest.MonkeyPatch,
):
    # Negative control: the fixture straddles the retired cap, so this is what
    # the same request used to do — drop the last row and report nothing.
    with tempfile.TemporaryDirectory() as tmp:
        path = f"{tmp}/runtime.db"
        await _seed(path, _OLD_CAP + 1)
        monkeypatch.setattr(retrieval, "ACTIVE_SCAN_LIMIT", _OLD_CAP)
        app = create_app(_cfg(path, threshold=_OLD_CAP + 999))
        with TestClient(app) as client:
            response = client.post(
                "/memory/search",
                json={"query": "needle", "limit": 8},
                headers={"X-Infinitum-Debug": "true"},
            )
        assert response.status_code == 200, response.text
        ids = [hit["memory"]["id"] for hit in response.json()]
        assert "m00000" not in ids, "the old cap no longer truncates"
        assert _cap_flag(response), "a truncated scan must report the cap"


async def test_truncated_scan_reports_the_go_debug_signal(monkeypatch: pytest.MonkeyPatch):
    with tempfile.TemporaryDirectory() as tmp:
        path = f"{tmp}/runtime.db"
        await _seed(path, 5)
        monkeypatch.setattr(retrieval, "ACTIVE_SCAN_LIMIT", 3)
        app = create_app(_cfg(path, threshold=999))
        with TestClient(app) as client:
            capped = client.post(
                "/memory/search",
                json={"query": "needle", "limit": 8},
                headers={"X-Infinitum-Debug": "true"},
            )
            plain = client.post("/memory/search", json={"query": "needle", "limit": 8})
        assert capped.status_code == 200, capped.text
        assert _cap_flag(capped), "a scan that left rows unread must say so"
        assert not _cap_flag(plain), "the signal stays gated on X-Infinitum-Debug"


async def test_scan_active_memories_flags_only_rows_past_the_cap():
    with tempfile.TemporaryDirectory() as tmp:
        path = f"{tmp}/runtime.db"
        await _seed(path, 3)
        db = Database(path)
        await db.connect()
        rows, truncated = await db.scan_active_memories(limit=3)
        assert len(rows) == 3 and not truncated, "an exactly-full store is not truncated"
        _insert(path, _rows(3, 1))
        rows, truncated = await db.scan_active_memories(limit=3)
        assert len(rows) == 3 and truncated, "a row past the cap must flag truncation"
        listed = await db.list_active_memories(limit=3)
        assert len(listed) == 3, "the list form keeps returning a plain list"
        await db.close()


async def test_context_affinity_across_the_full_scan_window(tmp_path):
    path = str(tmp_path / "runtime.db")
    await _seed(path, 3)
    db = Database(path)
    await db.connect()
    try:
        # Keep the regression reproducible on hosts with a higher SQLite limit.
        db._conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 999)
        await db.executescript("""
            INSERT INTO events(id, session_id, event_type, user_id, project_id, cwd, created_at)
            VALUES ('a', 's', 'message', 'u', NULL, '/repo', '2026-01-01'),
                   ('b', 's', 'message', NULL, 'p', NULL, '2026-01-01');
            INSERT INTO memory_sources(memory_id, event_id)
            VALUES ('m00000', 'a'), ('m00001', 'b'), ('m00002', 'a'), ('m00002', 'b');
        """)
        ids = [f"other{i}" for i in range(50_000)]
        ids[0], ids[32_763], ids[-1] = "m00000", "m00001", "m00002"
        context = RequestContext(user_id="u", project_id="p", cwd="/repo")
        assert await db.memory_context_affinity(ids, context) == {
            "m00000": (1.0, 0.0, 1.0),
            "m00001": (0.0, 1.0, 0.0),
            "m00002": (1.0, 1.0, 1.0),
        }
    finally:
        await db.close()


async def test_search_with_project_context_respects_sqlite_variable_limit(tmp_path):
    path = str(tmp_path / "runtime.db")
    await _seed(path, 1_001)
    app = create_app(_cfg(path, threshold=2_000))
    with TestClient(app) as client:
        app.state.runtime.db._conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 999)
        response = client.post(
            "/memory/search",
            json={"query": "needle", "limit": 8},
            headers={"X-Infinitum-Project-ID": "p"},
        )
    assert response.status_code == 200, response.text
    assert "m00000" in [hit["memory"]["id"] for hit in response.json()]

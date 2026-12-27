"""Mutation controls for the decoded database comparison."""

import pytest

from infinitum import database
from infinitum.models import Event, Memory
from parity import db_diff

MEMORY = "mem_0001_00001"
SHORT = "evt_0001_00001"
LONG = "evt_0001_00002"
CONTENT = SHORT + "é" * (2049 - len(SHORT))


@pytest.fixture
async def lane(tmp_path):
    path = tmp_path / "lane.db"
    db = database.Database(str(path))
    await db.connect()
    try:
        for event_id, text in ((SHORT, CONTENT[:-1]), (LONG, CONTENT)):
            await db.add_event(
                Event(id=event_id, session_id="s", event_type="message", content=text)
            )
        await db.create_memory(
            Memory(id=MEMORY, content="test", source_event_ids=[LONG, SHORT])
        )
        yield db, path
    finally:
        await db.close()


@pytest.mark.parametrize("legacy", [False, True])
async def test_diff_checks_raw_fingerprint_before_remapping(lane, legacy):
    db, path = lane
    if legacy:
        await db.execute(
            "UPDATE memory_observations SET evidence_type='legacy', fingerprint=?",
            (database._legacy_fingerprint(MEMORY),),
        )
    original = db_diff.dump(path)
    assert db_diff.diff([original], [original]) == []
    await db.execute("UPDATE memory_observations SET fingerprint=?", ("d" * 64,))
    broken = db_diff.dump(path)
    for other in (original, broken):
        (change,) = db_diff.diff([other], [broken])
        assert (change.table, change.column) == ("memory_observations", "fingerprint")
        assert change.right.stored == "d" * 64


async def test_diff_checks_the_linked_evidence_set(lane):
    db, path = lane
    original = db_diff.dump(path)
    await db.execute("DELETE FROM memory_observation_sources WHERE event_id=?", (SHORT,))
    changes = db_diff.diff([original], [db_diff.dump(path)])
    assert [(c.table, c.column) for c in changes] == [
        ("memory_observations", "fingerprint"),
        ("memory_observation_sources", "<row>"),
    ]


async def test_diff_decodes_before_remapping_and_checks_storage_separately(lane):
    db, path = lane
    assert db_diff.validate_event_storage(path) == 1
    original = db_diff.dump(path)
    await db.execute("UPDATE events SET content=?, content_blob=NULL WHERE id=?", (CONTENT, LONG))
    assert db_diff.diff([original], [db_diff.dump(path)]) == []
    with pytest.raises(ValueError, match=f"{LONG}.*incorrect event storage"):
        db_diff.validate_event_storage(path)
    await db.execute("UPDATE events SET content=content || '!' WHERE id=?", (LONG,))
    (change,) = db_diff.diff([original], [db_diff.dump(path)])
    assert (change.table, change.column) == ("events", "content")


@pytest.mark.parametrize("blob", [b"\xff", b"\x01broken"])
async def test_diff_rejects_unknown_or_damaged_event_codec(lane, blob):
    db, path = lane
    await db.execute("UPDATE events SET content_blob=? WHERE id=?", (blob, LONG))
    with pytest.raises(ValueError, match=f"{LONG}.*invalid content_blob"):
        db_diff.dump(path)


async def test_diff_detects_dropped_empty_table_and_missing_checkpoint(lane):
    db, path = lane
    original = db_diff.dump(path)
    assert original.tables["topic_updates"] == {}
    await db.execute("DROP TABLE topic_updates")
    (change,) = db_diff.diff([original], [db_diff.dump(path)])
    assert (change.table, change.column) == ("topic_updates", "<table>")
    assert db_diff.diff([original], [])[0].table == "<checkpoint>"

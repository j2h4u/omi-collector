from __future__ import annotations

import sqlite3
from contextlib import closing
from hashlib import sha256

import pytest

from omi_collector.capture.adapters import salvage_projection
from omi_collector.capture.adapters.collector_state_db import StateDBError
from omi_collector.capture.adapters.physical_receipts import PhysicalHead, PhysicalPart


def test_salvage_leg_freezes_bytes_and_packet_projection(monkeypatch: pytest.MonkeyPatch) -> None:
    first = (10).to_bytes(4, "big") + b"\x03\xf8\xff\xfe" + bytes(436)
    tail = (11).to_bytes(4, "big") + b"\x03\xf8\xff\xfe"
    head = PhysicalHead("a" * 32, 1, 0, 10, 2, 10, 12, len(first + tail), 2)
    parts = [
        PhysicalPart(0, len(first), first, False, "canonical"),
        PhysicalPart(len(first), head.size, tail, False, "canonical"),
    ]
    monkeypatch.setattr(salvage_projection, "physical_read_head", lambda *_: head)

    def read(_connection: sqlite3.Connection, _source: str, _generation: int, after: int, _limit: int):
        return head.size, tuple(item for item in parts if item.start >= after)

    monkeypatch.setattr(salvage_projection, "read_physical_receipts", read)
    with closing(sqlite3.connect(":memory:")) as connection:
        connection.execute("BEGIN")
        frozen = salvage_projection.freeze_salvage_leg(connection, head)
        assert frozen.packet_count == 2
        assert [record.packets for record in salvage_projection.salvage_records(connection, frozen)] == [
            (b"\xf8\xff\xfe",),
            (b"\xf8\xff\xfe",),
        ]
        parts[1] = PhysicalPart(len(first), head.size, tail[:-1] + b"\xfd", False, "canonical")
        with pytest.raises(StateDBError, match="projection changed"):
            tuple(salvage_projection.salvage_records(connection, frozen))


def test_complete_replay_requires_done_and_exact_whole_observed_prefix(monkeypatch: pytest.MonkeyPatch) -> None:
    prefix = (10).to_bytes(4, "big") + b"\x03\xf8\xff\xfe"
    complete = prefix + bytes(444 - len(prefix))
    first = PhysicalHead("a" * 32, 1, 0, 10, 2, 10, 12, len(prefix), 1)
    later = PhysicalHead("b" * 32, 1, 1, 10, 1, 10, 11, len(complete), 1)
    frozen = salvage_projection.FrozenSalvageLeg(first, sha256(prefix).hexdigest(), "0" * 64, 1)
    payloads = {first.source_id: prefix, later.source_id: complete}
    monkeypatch.setattr(salvage_projection, "_leg_bytes", lambda _connection, head: iter((payloads[head.source_id],)))
    with closing(sqlite3.connect(":memory:")) as connection:
        connection.execute("CREATE TABLE capture_framing_incident (incident_id TEXT)")
        connection.execute(
            "CREATE TABLE capture_recovery_candidate (incident_id TEXT, source_id TEXT, leg_generation INTEGER)"
        )
        connection.execute(
            "CREATE TABLE capture_observation (incident_id TEXT, source_id TEXT, leg_generation INTEGER)"
        )
        connection.execute("INSERT INTO capture_framing_incident VALUES (?)", (first.source_id,))
        connection.execute(
            "INSERT INTO capture_recovery_candidate VALUES (?, ?, 1)", (first.source_id, later.source_id)
        )
        connection.execute(
            "CREATE TABLE capture_read_leg (source_id TEXT, leg_generation INTEGER, verified_count INTEGER, "
            "done_next BLOB, received_bytes INTEGER)"
        )
        connection.execute("INSERT INTO capture_read_leg VALUES (?, 1, NULL, NULL, NULL)", (later.source_id,))
        assert not salvage_projection.proven_complete_replay(connection, frozen, later)
        connection.execute(
            "UPDATE capture_read_leg SET verified_count=1,done_next=?,received_bytes=444 WHERE source_id=?",
            ((11).to_bytes(8, "big"), later.source_id),
        )
        assert salvage_projection.proven_complete_replay(connection, frozen, later)
        payloads[later.source_id] = complete[:7] + b"\xfd" + complete[8:]
        assert not salvage_projection.proven_complete_replay(connection, frozen, later)

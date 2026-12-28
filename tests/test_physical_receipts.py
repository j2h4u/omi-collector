"""Physical provenance across interrupted and repeated READs."""

from __future__ import annotations

from contextlib import closing
from pathlib import Path

import pytest

from omi_collector.capture.adapters.collector_state_db import StateDB, StateDBError, StateKind, StateTransaction
from omi_collector.capture.adapters.internal_audio_store import (
    CaptureTail,
    DrainCheckpoint,
    InternalAudioStore,
    InternalAudioStoreError,
)
from omi_collector.capture.adapters.physical_receipts import physical_read_head, read_physical_receipts


def _record(number: int) -> bytes:
    return number.to_bytes(4, "big") + bytes((2, 8, number)) + bytes(437)


def _tail(generation: int, ordinal: int, data: bytes) -> CaptureTail:
    return CaptureTail(generation, ordinal, ordinal * 444 + len(data), ordinal * 444, data)


def _read(db: StateDB, source: str, generation: int) -> tuple[bytes, tuple[bool, ...]]:
    with closing(db.open_connection(read_only=True)) as connection:
        offset = 0
        result = bytearray()
        replays: list[bool] = []
        while True:
            size, parts = read_physical_receipts(connection, source, generation, offset, 1)
            for part in parts:
                assert part.start == offset
                result.extend(part.data)
                offset = part.end
                replays.append(part.replay)
            if offset == size:
                return bytes(result), tuple(replays)


def test_restart_tail_completion_and_exact_replay(tmp_path: Path) -> None:
    db = StateDB(tmp_path / "state.sqlite3")
    source = "a" * 32
    first, second = _record(1), _record(2)
    with InternalAudioStore(db) as store:
        store.create_source(source, "attempt", 100, 103)
        store.prepare_leg(source, 100, 3)
        store.record_read_begin(source, 100, 3)
        store.commit_checked_drain(source, 0, (first,), DrainCheckpoint(1, _tail(1, 1, second[:7])))
        store.commit_tail(source, 1, DrainCheckpoint(1, _tail(1, 1, second[:30])))
        store.commit_checked_drain(source, 1, (second,), DrainCheckpoint(1))
        store.interrupt(source)
    assert _read(db, source, 1)[0] == first + second
    with InternalAudioStore(db) as store:
        store.prepare_leg(source, 100, 3)
        store.record_read_begin(source, 100, 3)
        store.commit_checked_drain(source, 0, (first, second), DrainCheckpoint(2))
        store.commit_checked_drain(source, 0, (first, second), DrainCheckpoint(2))
    assert _read(db, source, 2) == (first + second, (True,))
    with closing(db.open_connection(read_only=True)) as connection:
        head = physical_read_head(connection, source, 2)
        assert (head.order, head.read_start, head.read_count, head.size, head.receipt_count) == (1, 100, 3, 888, 1)


def test_conflicting_replay_uses_observation_and_detects_mutation(tmp_path: Path) -> None:
    db = StateDB(tmp_path / "state.sqlite3")
    source = "b" * 32
    first, second, divergent = _record(1), _record(2), _record(3)
    with InternalAudioStore(db) as store:
        store.create_source(source, "attempt", 100, 102)
        store.prepare_leg(source, 100, 2)
        store.record_read_begin(source, 100, 2)
        store.commit_checked_drain(source, 0, (first, second), DrainCheckpoint(1))
        store.interrupt(source)
        store.prepare_leg(source, 100, 2)
        store.record_read_begin(source, 100, 2)
        store.commit_checked_drain(source, 0, (first, divergent), DrainCheckpoint(2))
    assert _read(db, source, 2) == (first + divergent, (True, False))
    with closing(db.open_connection()) as connection:
        connection.execute("UPDATE capture_observation_chunk SET bytes=? WHERE source_id=?", (bytes(444), source))
        connection.commit()
    with pytest.raises(StateDBError, match="no longer matches"):
        _read(db, source, 2)


def test_tail_only_and_receipt_failure_rolls_back(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db = StateDB(tmp_path / "state.sqlite3")
    source = "c" * 32
    original = StateTransaction.put

    def fail(self: StateTransaction, kind: StateKind, item_id: str, payload: dict[str, object]) -> None:
        if kind == StateKind.CAPTURE_PHYSICAL_RECEIPT and item_id.startswith("part:"):
            raise StateDBError("injected")
        original(self, kind, item_id, payload)

    with InternalAudioStore(db) as store:
        store.create_source(source, "attempt", 100, 101)
        store.prepare_leg(source, 100, 1)
        store.record_read_begin(source, 100, 1)
        with monkeypatch.context() as patch:
            patch.setattr(StateTransaction, "put", fail)
            with pytest.raises(InternalAudioStoreError):
                store.commit_tail(source, 0, DrainCheckpoint(1, _tail(1, 0, _record(1)[:20])))
        assert _read(db, source, 1)[0] == b""
        store.commit_tail(source, 0, DrainCheckpoint(1, _tail(1, 0, _record(1)[:20])))
    assert _read(db, source, 1)[0] == _record(1)[:20]


@pytest.mark.parametrize("committed", [False, True])
def test_ambiguous_replay_checks_receipt_after_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, committed: bool
) -> None:
    import sqlite3

    db = StateDB(tmp_path / "state.sqlite3")
    source = "d" * 32
    record = _record(1)
    original = InternalAudioStore._commit
    with InternalAudioStore(db) as store:
        store.create_source(source, "attempt", 100, 101)
        store.prepare_leg(source, 100, 1)
        store.record_read_begin(source, 100, 1)
        store.commit_checked_drain(source, 0, (record,), DrainCheckpoint(1))
        store.interrupt(source)
        store.prepare_leg(source, 100, 1)
        store.record_read_begin(source, 100, 1)

        def fail(target: InternalAudioStore) -> None:
            if committed:
                original(target)
            raise sqlite3.OperationalError("injected ambiguous commit")

        with monkeypatch.context() as patch:
            patch.setattr(InternalAudioStore, "_commit", fail)
            if committed:
                store.commit_checked_drain(source, 0, (record,), DrainCheckpoint(2))
            else:
                with pytest.raises(InternalAudioStoreError, match="physical READ commit was not confirmed"):
                    store.commit_checked_drain(source, 0, (record,), DrainCheckpoint(2))
        if not committed:
            assert _read(db, source, 2)[0] == b""
            store.commit_checked_drain(source, 0, (record,), DrainCheckpoint(2))
    assert _read(db, source, 2) == (record, (True,))


def test_missing_receipts_and_changed_identity_are_refused(tmp_path: Path) -> None:
    db = StateDB(tmp_path / "state.sqlite3")
    source = "e" * 32
    with InternalAudioStore(db) as store:
        store.create_source(source, "attempt", 100, 101)
        store.prepare_leg(source, 100, 1)
        store.record_read_begin(source, 100, 1)
        store.commit_tail(source, 0, DrainCheckpoint(1, _tail(1, 0, _record(1)[:20])))
    with closing(db.open_connection()) as connection:
        connection.execute(
            "UPDATE capture_read_leg SET read_start=? WHERE source_id=?", ((99).to_bytes(8, "big"), source)
        )
        connection.commit()
        with pytest.raises(StateDBError, match="identity changed"):
            physical_read_head(connection, source, 1)
        connection.execute(
            "UPDATE capture_read_leg SET read_start=? WHERE source_id=?", ((100).to_bytes(8, "big"), source)
        )
        connection.execute(
            "DELETE FROM state WHERE kind=? AND id=?", (StateKind.CAPTURE_PHYSICAL_RECEIPT, f"head:{source}:1")
        )
        connection.commit()
    with pytest.raises(StateDBError, match="provenance is unavailable"):
        _read(db, source, 1)


@pytest.mark.parametrize("split", [False, True])
def test_replay_and_new_records_are_recorded_across_restart(tmp_path: Path, split: bool) -> None:
    db = StateDB(tmp_path / "state.sqlite3")
    source = "f" * 32
    first, second = _record(1), _record(2)
    with InternalAudioStore(db) as store:
        store.create_source(source, "attempt", 100, 102)
        store.prepare_leg(source, 100, 2)
        store.record_read_begin(source, 100, 2)
        store.commit_drain(source, 0, (first,), DrainCheckpoint(1))
        store.interrupt(source)
        store.prepare_leg(source, 100, 2)
        store.record_read_begin(source, 100, 2)
        if split:
            with pytest.raises(InternalAudioStoreError, match="physical READ receipt could not be recorded"):
                store.commit_drain(source, 1, (second,), DrainCheckpoint(2))
            assert _read(db, source, 2)[0] == b""
            store.commit_drain(source, 0, (first,), DrainCheckpoint(2))
            store.commit_drain(source, 1, (second,), DrainCheckpoint(2))
        else:
            store.commit_drain(source, 0, (first, second), DrainCheckpoint(2))
    assert _read(db, source, 2) == (first + second, (True, False))
    with InternalAudioStore(db) as store:
        store.commit_drain(source, 0, (first, second), DrainCheckpoint(2))
    assert _read(db, source, 2) == (first + second, (True, False))


def test_replay_and_suffix_receipts_rollback_together(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db = StateDB(tmp_path / "state.sqlite3")
    source = "a" * 32
    first, second = _record(1), _record(2)
    original = StateTransaction.put

    def fail(self: StateTransaction, kind: StateKind, item_id: str, payload: dict[str, object]) -> None:
        if kind == StateKind.CAPTURE_PHYSICAL_RECEIPT and item_id.endswith(f":{444:020d}"):
            raise StateDBError("injected suffix receipt failure")
        original(self, kind, item_id, payload)

    with InternalAudioStore(db) as store:
        store.create_source(source, "attempt", 100, 102)
        store.prepare_leg(source, 100, 2)
        store.record_read_begin(source, 100, 2)
        store.commit_drain(source, 0, (first,), DrainCheckpoint(1))
        store.interrupt(source)
        store.prepare_leg(source, 100, 2)
        store.record_read_begin(source, 100, 2)
        with monkeypatch.context() as patch:
            patch.setattr(StateTransaction, "put", fail)
            with pytest.raises(InternalAudioStoreError):
                store.commit_drain(source, 0, (first, second), DrainCheckpoint(2))
        stored = store.get_source(source)
        assert stored is not None and stored.committed_count == 1
        assert tuple(record.raw_bytes for record in store.read_record_page(source, -1, 2)) == (first,)
        assert _read(db, source, 2)[0] == b""
        store.commit_drain(source, 0, (first, second), DrainCheckpoint(2))
    assert _read(db, source, 2) == (first + second, (True, False))

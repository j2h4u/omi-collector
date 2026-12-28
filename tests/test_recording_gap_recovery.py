"""Regression coverage for audio retained after interrupted device reads."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import closing
from json import dumps, loads
from pathlib import Path
from typing import TypedDict, cast

import pytest

from omi_collector.capture.adapters import ready_closures, ready_v2_stage
from omi_collector.capture.adapters.collector_state_db import StateDB, StateDBError, StateKind, StateTransaction
from omi_collector.capture.adapters.framing_incidents import settle_recovered, settle_unavailable
from omi_collector.capture.adapters.internal_audio_store import (
    DrainCheckpoint,
    InternalAudioStore,
    InternalAudioStoreError,
)
from omi_collector.capture.adapters.physical_receipts import physical_read_head
from omi_collector.capture.adapters.quarantine_expiry import sweep_terminal_quarantine
from omi_collector.capture.adapters.ready_bundles import (
    PublicAudioV2Options,
    ReadyBundleError,
    ReadyDurabilityFatalError,
    ReadyOutcome,
    SqlitePublicationSource,
    finalize_public_audio_v2,
    retire_acknowledged_public_audio_v2,
)
from omi_collector.capture.adapters.ready_custody import ReadyBundleResult
from omi_collector.capture.adapters.salvage_admission import pending_salvage_legs
from omi_collector.capture.adapters.salvage_projection import freeze_salvage_leg, salvage_records
from omi_collector.capture.adapters.staging_contract import StagingError
from omi_collector.capture.domain.clock_state import ClockState
from omi_collector.capture.domain.ring_protocol import RECORD_SIZE, DoneNotification, ReadBeginNotification, RingInfo
from omi_collector.config import ReadyConfig
from staging_test_factory import StagingStore
from test_ogg_opus import _packets


class Boundary(TypedDict):
    facts: list[str]


class Manifest(TypedDict):
    id: str
    audio_sha256: str
    packet_count: int
    boundaries: list[Boundary]


def _manifest(path: Path) -> Manifest:
    return cast(Manifest, loads(path.read_bytes()))


def _packet(timestamp: int) -> bytes:
    padding = timestamp % 30 + 1
    return bytes((0xFB, 0x41, padding, 0xFF, 0xFE)) + bytes(padding)


def _record(timestamp: int) -> bytes:
    packet = _packet(timestamp)
    return timestamp.to_bytes(4, "big") + bytes((len(packet),)) + packet + bytes(RECORD_SIZE - 5 - len(packet))


def _complete(store: StagingStore, start: int, timestamp: int) -> str:
    attempt = store.prepare_streaming_attempt(start, 1)
    attempt.prepare_leg(start, 1)
    attempt.record_read_begin(ReadBeginNotification(start, 1))
    attempt.accept_chunk(start, _record(timestamp))
    assert attempt.finish_read(DoneNotification(0, start + 1), RECORD_SIZE)
    attempt.seal(DoneNotification(0, start + 1))
    source_id = attempt.attempt_id
    attempt.close()
    return source_id


def _multi_leg_complete(store: StagingStore) -> str:
    source_id = "a" * 32
    with InternalAudioStore(store.state_db) as audio:
        audio.create_source(source_id, "attempt", 96, 100)
        audio.prepare_leg(source_id, 96, 4)
        audio.record_read_begin(source_id, 96, 4)
        audio.interrupt(source_id)
        audio.prepare_leg(source_id, 96, 1)
        audio.record_read_begin(source_id, 96, 1)
        audio.commit_checked_drain(source_id, 0, (_record(9),), DrainCheckpoint(2))
        assert audio.finish_read(source_id, 97, RECORD_SIZE)
        audio.interrupt(source_id)
        audio.prepare_leg(source_id, 97, 3)
        audio.record_read_begin(source_id, 97, 3)
        audio.commit_checked_drain(source_id, 1, tuple(_record(item) for item in (10, 11, 12)), DrainCheckpoint(3))
        assert audio.finish_read(source_id, 100, 3 * RECORD_SIZE)
        source = audio.get_source(source_id)
        assert source is not None
        audio.seal_source(source_id, leg_generation=3, expected_count=4, expected_sha256=source.committed_sha256)
    return source_id


def test_read_order_survives_restart_and_duplicate_notice(tmp_path: Path) -> None:
    database = StateDB(tmp_path / "state.sqlite3")
    source_id = "a" * 32
    with InternalAudioStore(database) as store:
        store.create_source(source_id, "attempt", 100, 102)
        store.prepare_leg(source_id, 100, 2)
        store.record_read_begin(source_id, 100, 2)
    with InternalAudioStore(database) as store:
        store.record_read_begin(source_id, 100, 2)
        assert database.get(StateKind.CAPTURE_READ_ORDER, "next") == {"value": 1}
        store.interrupt(source_id)
        store.prepare_leg(source_id, 100, 2)
        store.record_read_begin(source_id, 100, 2)
    assert database.get(StateKind.CAPTURE_READ_ORDER, f"{source_id}:1") == {"value": 0}
    assert database.get(StateKind.CAPTURE_READ_ORDER, f"{source_id}:2") == {"value": 1}
    assert database.get(StateKind.CAPTURE_READ_ORDER, "next") == {"value": 2}


def test_read_order_failure_rolls_back_read_begin(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    database = StateDB(tmp_path / "state.sqlite3")
    source_id = "b" * 32
    original = StateTransaction.put

    def fail_counter(self: StateTransaction, kind: StateKind, item_id: str, payload: dict[str, object]) -> None:
        if kind == StateKind.CAPTURE_READ_ORDER and item_id == "next":
            raise StateDBError("injected order failure")
        original(self, kind, item_id, payload)

    with InternalAudioStore(database) as store:
        store.create_source(source_id, "attempt", 100, 102)
        store.prepare_leg(source_id, 100, 2)
        with monkeypatch.context() as patch:
            patch.setattr(StateTransaction, "put", fail_counter)
            with pytest.raises(InternalAudioStoreError, match="READ_BEGIN was not confirmed"):
                store.record_read_begin(source_id, 100, 2)
        assert database.get(StateKind.CAPTURE_READ_ORDER, f"{source_id}:1") is None
        source = store.get_source(source_id)
        assert source is not None and source.lifecycle == "leg_prepared"
        store.record_read_begin(source_id, 100, 2)
    assert database.get(StateKind.CAPTURE_READ_ORDER, f"{source_id}:1") == {"value": 0}


def test_salvage_drain_permit_fences_later_reads_and_survives_restart(tmp_path: Path) -> None:
    spool, capture = tmp_path / "spool", tmp_path / "captures"
    store = StagingStore(spool, capture)
    first = store.prepare_streaming_attempt(100, 1)
    first.prepare_leg(100, 1)
    first.record_read_begin(ReadBeginNotification(100, 1))
    first.close()
    with pytest.raises(StagingError, match="matching empty INFO"):
        store.record_salvage_drain(RingInfo(101, 102, 100, 0, RECORD_SIZE), 101)
    assert store.state_db.get(StateKind.SALVAGE_DRAIN_PERMIT, "current") is None

    store.record_salvage_drain(RingInfo(101, 101, 100, 0, RECORD_SIZE), 101)
    expected = {"version": 1, "observed_head": 101, "read_order_limit": 1}
    restarted = StagingStore(spool, capture)
    assert restarted.state_db.get(StateKind.SALVAGE_DRAIN_PERMIT, "current") == expected
    restarted.begin_ready_visit()
    later = restarted.prepare_streaming_attempt(102, 1)
    later.prepare_leg(102, 1)
    later.record_read_begin(ReadBeginNotification(102, 1))
    later.close()
    assert restarted.state_db.get(StateKind.SALVAGE_DRAIN_PERMIT, "current") == expected
    restarted.record_salvage_drain(RingInfo(103, 103, 100, 0, RECORD_SIZE), 103)
    assert restarted.state_db.get(StateKind.SALVAGE_DRAIN_PERMIT, "current") == {
        "version": 1,
        "observed_head": 103,
        "read_order_limit": 2,
    }


def test_real_interrupted_checkpoint_projects_full_and_tail_packets(tmp_path: Path) -> None:
    store = StagingStore(tmp_path / "spool", tmp_path / "captures")
    packet = b"\xf8\xff\xfe"
    record = (100).to_bytes(4, "big") + bytes((len(packet),)) + packet + bytes(436)
    tail = (101).to_bytes(4, "big") + bytes((len(packet),)) + packet
    attempt = store.prepare_streaming_attempt(100, 4)
    attempt.prepare_leg(100, 4)
    attempt.record_read_begin(ReadBeginNotification(100, 4))
    attempt.accept_chunk(100, record, tail)
    source_id = attempt.attempt_id
    attempt.close()
    store.quarantine_pending("interrupted")
    with closing(store.state_db.open_connection(read_only=True)) as connection, store.state_db.access(connection):
        connection.execute("BEGIN")
        head = physical_read_head(connection, source_id, 1)
        frozen = freeze_salvage_leg(connection, head)
        projected = tuple(salvage_records(connection, frozen))
    assert frozen.packet_count == 2
    assert [item.packets for item in projected] == [(packet,), (packet,)]
    assert projected[1].incomplete


def test_later_done_exact_replay_suppresses_interrupted_prefix_once(tmp_path: Path) -> None:
    store = StagingStore(tmp_path / "spool", tmp_path / "captures")
    attempt = store.prepare_streaming_attempt(100, 4)
    attempt.prepare_leg(100, 4)
    attempt.record_read_begin(ReadBeginNotification(100, 4))
    attempt.accept_chunk(100, _record(1) + _record(2), _record(3)[: 5 + len(_packet(3))])
    interrupted = attempt.attempt_id
    attempt.close()
    store.quarantine_pending("interrupted")

    retry = store.prepare_streaming_attempt(100, 4)
    retry.prepare_leg(100, 4)
    retry.record_read_begin(ReadBeginNotification(100, 4))
    retry.accept_chunk(100, b"".join(_record(item) for item in (1, 2, 3, 4)))
    assert retry.finish_read(DoneNotification(0, 104), 4 * RECORD_SIZE)
    retry.seal(DoneNotification(0, 104))
    retry_id = retry.attempt_id
    retry.close()
    assert settle_recovered(store.state_db, retry_id) == (interrupted,)
    store.record_salvage_drain(RingInfo(104, 104, 100, 0, RECORD_SIZE), 104)
    ready = tmp_path / "ready"
    ready.mkdir(mode=0o2750)
    ready.chmod(0o2750)
    with InternalAudioStore(store.state_db) as audio:
        outcome = finalize_public_audio_v2(
            audio,
            (SqlitePublicationSource(audio, retry_id),),
            ready,
            PublicAudioV2Options(ReadyConfig(target_audio_seconds=0.02), ClockState(), 104, True, 128),
        )
    assert len(outcome.published) == 1
    assert _packets((outcome.published[0].path / "audio.ogg").read_bytes())[2:] == tuple(
        _packet(item) for item in (1, 2, 3, 4)
    )
    receipt = store.state_db.get(StateKind.SALVAGE_PUBLICATION_RECEIPT, f"{interrupted}:1")
    assert receipt is not None and receipt["disposition"] == "exact_replay"


@pytest.mark.parametrize("related", [False, True])
@pytest.mark.parametrize("longer", [False, True])
def test_repeated_read_without_progress_emits_only_proven_replay_once(
    tmp_path: Path, related: bool, longer: bool
) -> None:
    store = StagingStore(tmp_path / "spool", tmp_path / "captures")
    source_ids = []
    for index in range(2):
        attempt = store.prepare_streaming_attempt(100, 4)
        attempt.prepare_leg(100, 4)
        attempt.record_read_begin(ReadBeginNotification(100, 4))
        if index and not related:
            with closing(store.state_db.open_connection()) as connection:
                connection.execute("DELETE FROM capture_recovery_candidate WHERE source_id=?", (attempt.attempt_id,))
                connection.commit()
        extra = index and longer
        records = (1, 2, 3) if extra else (1, 2)
        tail = 4 if extra else 3
        attempt.accept_chunk(100, b"".join(_record(item) for item in records), _record(tail)[: 5 + len(_packet(tail))])
        source_ids.append(attempt.attempt_id)
        attempt.close()
        store.quarantine_pending("interrupted")
    settle_unavailable(store.state_db, 104, 104)
    store.record_salvage_drain(RingInfo(104, 104, 100, 0, RECORD_SIZE), 104)
    ready = tmp_path / "ready"
    ready.mkdir(mode=0o2750)
    ready.chmod(0o2750)
    with InternalAudioStore(store.state_db) as audio:
        outcome = finalize_public_audio_v2(
            audio,
            (),
            ready,
            PublicAudioV2Options(ReadyConfig(target_audio_seconds=0.02), ClockState(), None, False, 128),
        )
    assert len(outcome.published) == 1
    latter = (1, 2, 3, 4) if longer else (1, 2, 3)
    expected = latter if related else (1, 2, 3, *latter)
    assert _packets((outcome.published[0].path / "audio.ogg").read_bytes())[2:] == tuple(_packet(i) for i in expected)
    first = store.state_db.get(StateKind.SALVAGE_PUBLICATION_RECEIPT, f"{source_ids[0]}:1")
    repeated = store.state_db.get(StateKind.SALVAGE_PUBLICATION_RECEIPT, f"{source_ids[1]}:1")
    assert first is not None and first["disposition"] == ("exact_replay" if related and longer else "emitted")
    assert repeated is not None and repeated["disposition"] == ("exact_replay" if related and not longer else "emitted")


def _interrupt(*_args: object, **_kwargs: object) -> object:
    raise ReadyBundleError("injected restart")


def _old_ready_and_staging(
    store: StagingStore,
    ready: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[tuple[ReadyBundleResult, ...], dict[str, object] | None]:
    first_id = _complete(store, 96, 9)
    old_options = PublicAudioV2Options(ReadyConfig(target_audio_seconds=0.02), ClockState(), 97, True, 128)
    with InternalAudioStore(store.state_db) as audio:
        old_ready = finalize_public_audio_v2(audio, (SqlitePublicationSource(audio, first_id),), ready, old_options)
    second_id = _complete(store, 97, 10)
    old_options = PublicAudioV2Options(ReadyConfig(target_audio_seconds=0.02), ClockState(), 98, True, 128)

    with monkeypatch.context() as patch, InternalAudioStore(store.state_db) as audio:
        patch.setattr(ready_v2_stage, "materialize_v2_stage_with_failure_latch", _interrupt)
        with pytest.raises(ReadyBundleError, match="injected restart"):
            finalize_public_audio_v2(audio, (SqlitePublicationSource(audio, second_id),), ready, old_options)
    with closing(store.state_db.open_connection(read_only=True)) as connection:
        old_descriptor = cast(
            dict[str, object],
            loads(cast(bytes, connection.execute("SELECT descriptor FROM ready_v2_output_stage").fetchone()[0])),
        )
    assert old_descriptor["format"] == "omi-audio-v2-private-descriptor-v1"
    with InternalAudioStore(store.state_db) as audio:
        resumed_old = finalize_public_audio_v2(audio, (SqlitePublicationSource(audio, second_id),), ready, old_options)
    old_frontier = store.state_db.get(StateKind.PUBLICATION_V2_FRONTIER, "current")

    return (*old_ready.published, *resumed_old.published), old_frontier


def _resume_with_corrupt_tail(
    store: StagingStore,
    source_id: str,
    ready: Path,
    options: PublicAudioV2Options,
) -> ReadyBundleResult:
    with closing(store.state_db.open_connection()) as connection:
        original_tail = cast(
            bytes, connection.execute("SELECT bytes FROM capture_tail WHERE source_id=?", (source_id,)).fetchone()[0]
        )
        connection.execute(
            "UPDATE capture_tail SET bytes=? WHERE source_id=?", (original_tail[:-1] + b"\xff", source_id)
        )
        connection.commit()
    with InternalAudioStore(store.state_db) as audio, pytest.raises(StateDBError):
        finalize_public_audio_v2(audio, (), ready, options)
    with closing(store.state_db.open_connection()) as connection:
        connection.execute("UPDATE capture_tail SET bytes=? WHERE source_id=?", (original_tail, source_id))
        connection.commit()
    with InternalAudioStore(store.state_db) as audio:
        outcome = finalize_public_audio_v2(audio, (), ready, options)
    assert len(outcome.published) == 1
    return outcome.published[0]


def _reject_corrupt_physical_proof(
    store: StagingStore,
    ready: Path,
    options: PublicAudioV2Options,
    artifact: ReadyBundleResult,
) -> None:
    with closing(store.state_db.open_connection()) as connection:
        old_root = cast(
            bytes,
            connection.execute(
                "SELECT page_index FROM ready_replay_proof WHERE bundle_id=?", (artifact.bundle_id,)
            ).fetchone()[0],
        )
        connection.execute(
            "UPDATE ready_replay_proof SET page_index=? WHERE bundle_id=?", (bytes(len(old_root)), artifact.bundle_id)
        )
        connection.commit()
    with InternalAudioStore(store.state_db) as audio, pytest.raises(ReadyDurabilityFatalError):
        finalize_public_audio_v2(audio, (), ready, options)
    with closing(store.state_db.open_connection()) as connection:
        connection.execute(
            "UPDATE ready_replay_proof SET page_index=? WHERE bundle_id=?", (old_root, artifact.bundle_id)
        )
        connection.commit()


@pytest.mark.parametrize("after_rename", [False, True])
def test_tail_only_without_done_publishes_without_numbered_frontier(
    tmp_path: Path, after_rename: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = StagingStore(tmp_path / "spool", tmp_path / "captures")
    ready = tmp_path / "ready"
    ready.mkdir(mode=0o2750)
    ready.chmod(0o2750)
    previous_artifacts, old_frontier = _old_ready_and_staging(store, ready, monkeypatch)

    attempt = store.prepare_streaming_attempt(100, 2)
    attempt.prepare_leg(100, 2)
    attempt.record_read_begin(ReadBeginNotification(100, 2))
    attempt.accept_chunk(100, b"", _record(1)[: 5 + len(_packet(1))])
    source_id = attempt.attempt_id
    attempt.close()
    store.quarantine_pending("interrupted")
    settle_unavailable(store.state_db, 101, 101)
    store.record_salvage_drain(RingInfo(101, 101, 100, 0, RECORD_SIZE), 101)
    options = PublicAudioV2Options(ReadyConfig(target_audio_seconds=0.02), ClockState(), None, False, 128)

    with monkeypatch.context() as patch, InternalAudioStore(store.state_db) as audio:
        patch.setattr(
            ready_v2_stage, "commit_v2_stage" if after_rename else "materialize_v2_stage_with_failure_latch", _interrupt
        )
        with pytest.raises(ReadyBundleError, match="injected restart"):
            finalize_public_audio_v2(audio, (), ready, options)
    artifact = _resume_with_corrupt_tail(store, source_id, ready, options)
    assert artifact.next_sequence is None
    assert _packets((artifact.path / "audio.ogg").read_bytes())[2:] == (_packet(1),)
    assert store.state_db.get(StateKind.PUBLICATION_V2_FRONTIER, "current") == old_frontier
    receipt = store.state_db.get(StateKind.SALVAGE_PUBLICATION_RECEIPT, f"{source_id}:1")
    assert receipt is not None and receipt["disposition"] == "emitted"
    with closing(store.state_db.open_connection(read_only=True)) as connection:
        assert (
            connection.execute(
                "SELECT record_count FROM ready_replay_proof WHERE bundle_id=?", (artifact.bundle_id,)
            ).fetchone()[0]
            == 1
        )
        assert (
            connection.execute(
                "SELECT count(*) FROM ready_replay_proof_page WHERE bundle_id=?", (artifact.bundle_id,)
            ).fetchone()[0]
            == 0
        )

    _reject_corrupt_physical_proof(store, ready, options, artifact)

    checkpoint = tmp_path / "checkpoint.json"
    artifacts = (*previous_artifacts, artifact)
    manifests = [_manifest(item.path / "manifest.json") for item in artifacts]
    checkpoint.write_text(
        dumps({"acknowledged": [{"id": item["id"], "audio_sha256": item["audio_sha256"]} for item in manifests]})
    )
    assert len(retire_acknowledged_public_audio_v2(ready, store.state_db, checkpoint)) == 3
    with InternalAudioStore(store.state_db) as audio:
        assert finalize_public_audio_v2(audio, (), ready, options).published == ()
    later_id = _complete(store, 101, 2)
    with InternalAudioStore(store.state_db) as audio:
        later = finalize_public_audio_v2(
            audio,
            (SqlitePublicationSource(audio, later_id),),
            ready,
            PublicAudioV2Options(ReadyConfig(target_audio_seconds=0.02), ClockState(), 102, True, 128),
        )
    assert len(later.published) == 1
    document = _manifest(later.published[0].path / "manifest.json")
    assert all("source_loss" not in item["facts"] for item in document["boundaries"])


def _interrupted_tail(store: StagingStore, start: int, timestamp: int) -> str:
    attempt = store.prepare_streaming_attempt(start, 2)
    attempt.prepare_leg(start, 2)
    attempt.record_read_begin(ReadBeginNotification(start, 2))
    attempt.accept_chunk(start, b"", _record(timestamp)[: 5 + len(_packet(timestamp))])
    source_id = attempt.attempt_id
    attempt.close()
    store.quarantine_pending("interrupted")
    settle_unavailable(store.state_db, start + 1, start + 1)
    store.record_salvage_drain(RingInfo(start + 1, start + 1, 100, 0, RECORD_SIZE), start + 1)
    return source_id


@pytest.mark.parametrize("stale_timestamp", [1, 3])
def test_pure_ack_restart_holds_stale_read_and_publishes_later_start(tmp_path: Path, stale_timestamp: int) -> None:
    spool, captures, ready = tmp_path / "spool", tmp_path / "captures", tmp_path / "ready"
    ready.mkdir(mode=0o2750)
    ready.chmod(0o2750)
    store = StagingStore(spool, captures)
    options = PublicAudioV2Options(ReadyConfig(target_audio_seconds=0.02), ClockState(), None, False, 128)
    _interrupted_tail(store, 100, 1)
    with InternalAudioStore(store.state_db) as audio:
        first = finalize_public_audio_v2(audio, (), ready, options)
    assert len(first.published) == 1
    manifest = _manifest(first.published[0].path / "manifest.json")
    checkpoint = tmp_path / "checkpoint.json"
    checkpoint.write_text(dumps({"acknowledged": [{"id": manifest["id"], "audio_sha256": manifest["audio_sha256"]}]}))
    assert len(retire_acknowledged_public_audio_v2(ready, store.state_db, checkpoint)) == 1
    store = StagingStore(spool, captures)
    stale = _interrupted_tail(store, 100, stale_timestamp)
    with InternalAudioStore(store.state_db) as audio:
        assert finalize_public_audio_v2(audio, (), ready, options).published == ()
    assert store.state_db.get(StateKind.SALVAGE_PUBLICATION_RECEIPT, f"{stale}:1") is None
    with closing(store.state_db.open_connection(read_only=True)) as connection:
        assert (
            connection.execute("SELECT bytes FROM capture_tail WHERE source_id=?", (stale,)).fetchone()[0]
            == (_record(stale_timestamp)[: 5 + len(_packet(stale_timestamp))])
        )
    assert store.state_db.get(StateKind.PUBLICATION_V2_FRONTIER, "current") is None
    _interrupted_tail(store, 101, 2)
    with InternalAudioStore(store.state_db) as audio:
        later = finalize_public_audio_v2(audio, (), ready, options)
    assert len(later.published) == 1
    assert _packets((later.published[0].path / "audio.ogg").read_bytes())[2:] == (_packet(2),)


def _threshold_source(store: StagingStore) -> str:
    count = 1800
    start = 104
    record = (1).to_bytes(4, "big") + bytes((3, 0xF8, 0xFF, 0xFE)) * 100 + bytes(40)
    attempt = store.prepare_streaming_attempt(start, count)
    attempt.prepare_leg(start, count)
    attempt.record_read_begin(ReadBeginNotification(start, count))
    attempt.accept_chunk(start, record * count)
    assert attempt.finish_read(DoneNotification(0, start + count), count * RECORD_SIZE)
    attempt.seal(DoneNotification(0, start + count))
    source = attempt.attempt_id
    attempt.close()
    return source


def _publish_immediately_after_closure(
    store: StagingStore,
    source: str,
    ready: Path,
    info: RingInfo,
    monkeypatch: pytest.MonkeyPatch,
) -> ReadyOutcome:
    original = ready_closures.append
    outcomes: list[ReadyOutcome] = []

    def append_then_crash(
        db: StateDB,
        next_sequence: int,
        reason: str,
        *,
        on_commit: Callable[[StateTransaction], None] | None = None,
    ) -> ready_closures.ReadyClosure:
        original(db, next_sequence, reason, on_commit=on_commit)
        with InternalAudioStore(store.state_db) as audio:
            outcomes.append(
                finalize_public_audio_v2(
                    audio,
                    (SqlitePublicationSource(audio, source),),
                    ready,
                    PublicAudioV2Options(ReadyConfig(target_audio_seconds=3600), ClockState(), 1904, True, 128),
                )
            )
        raise RuntimeError("injected crash after durable closure")

    with monkeypatch.context() as patch:
        patch.setattr(ready_closures, "append", append_then_crash)
        with pytest.raises(RuntimeError, match="injected crash after durable closure"):
            store.append_ready_closure(1904, "drained", verified_drain=(info, "2026-12-28T00:00:00Z"))
    assert len(outcomes) == 1
    return outcomes[0]


@pytest.mark.slow
def test_closure_and_salvage_permit_commit_together_across_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = StagingStore(tmp_path / "spool", tmp_path / "captures")
    ready = tmp_path / "ready"
    ready.mkdir(mode=0o2750)
    ready.chmod(0o2750)
    attempt = store.prepare_streaming_attempt(100, 2)
    attempt.prepare_leg(100, 2)
    attempt.record_read_begin(ReadBeginNotification(100, 2))
    attempt.accept_chunk(100, b"", _record(1)[: 5 + len(_packet(1))])
    attempt.close()
    store.quarantine_pending("interrupted")
    settle_unavailable(store.state_db, 104, 104)
    source = _threshold_source(store)
    info = RingInfo(1904, 1904, 2000, 0, RECORD_SIZE)
    original = StateTransaction.put

    def fail_permit(state: StateTransaction, kind: StateKind, key: str, payload: dict[str, object]) -> None:
        if kind == StateKind.SALVAGE_DRAIN_PERMIT:
            raise StateDBError("injected permit failure")
        original(state, kind, key, payload)

    with monkeypatch.context() as patch:
        patch.setattr(StateTransaction, "put", fail_permit)
        with pytest.raises(ready_closures.ReadyClosureError):
            store.append_ready_closure(1904, "drained", verified_drain=(info, "2026-12-28T00:00:00Z"))
    assert store.state_db.get(StateKind.READY_CLOSURE, "current") is None
    assert store.state_db.get(StateKind.SALVAGE_DRAIN_PERMIT, "current") is None
    outcome = _publish_immediately_after_closure(store, source, ready, info, monkeypatch)
    restarted = StagingStore(tmp_path / "spool", tmp_path / "captures")
    assert restarted.state_db.get(StateKind.SALVAGE_DRAIN_PERMIT, "current") is not None
    with InternalAudioStore(restarted.state_db) as audio:
        retry = finalize_public_audio_v2(
            audio,
            (SqlitePublicationSource(audio, source),),
            ready,
            PublicAudioV2Options(ReadyConfig(target_audio_seconds=3600), ClockState(), 1904, True, 128),
        )
    assert len(outcome.published) == 1
    assert retry.published == ()
    assert _manifest(outcome.published[0].path / "manifest.json")["packet_count"] == 180001


def test_salvage_only_waits_for_regular_packet_threshold(tmp_path: Path) -> None:
    store = StagingStore(tmp_path / "spool", tmp_path / "captures")
    ready = tmp_path / "ready"
    ready.mkdir(mode=0o2750)
    ready.chmod(0o2750)
    options = PublicAudioV2Options(ReadyConfig(target_audio_seconds=0.04), ClockState(), None, False, 128)
    for start, timestamp in ((100, 1), (101, 2)):
        attempt = store.prepare_streaming_attempt(start, 2)
        attempt.prepare_leg(start, 2)
        attempt.record_read_begin(ReadBeginNotification(start, 2))
        attempt.accept_chunk(start, b"", _record(timestamp)[: 5 + len(_packet(timestamp))])
        attempt.close()
        store.quarantine_pending("interrupted")
        settle_unavailable(store.state_db, start + 1, start + 1)
        store.record_salvage_drain(RingInfo(start + 1, start + 1, 100, 0, RECORD_SIZE), start + 1)
        with InternalAudioStore(store.state_db) as audio:
            outcome = finalize_public_audio_v2(audio, (), ready, options)
        if timestamp == 1:
            assert outcome.published == ()
            assert outcome.reason == "waiting_for_threshold"
        else:
            assert len(outcome.published) == 1
            assert _packets((outcome.published[0].path / "audio.ogg").read_bytes())[2:] == (_packet(1), _packet(2))


@pytest.mark.parametrize(
    "flags",
    [
        (deadline, rename, legacy, closure)
        for deadline in (False, True)
        for rename in (False, True)
        for legacy in (False, True)
        for closure in (False, True)
    ],
)
def test_two_interrupted_reads_keep_audio_until_durable_publication(
    tmp_path: Path, flags: tuple[bool, bool, bool, bool], monkeypatch: pytest.MonkeyPatch
) -> None:
    previous_deadline, after_rename, legacy, with_closure = flags
    store = StagingStore(tmp_path / "spool", tmp_path / "captures")
    first_id = _multi_leg_complete(store)
    if legacy:
        with closing(store.state_db.open_connection()) as connection:
            connection.execute(
                "DELETE FROM state WHERE kind=? AND id LIKE ?", (StateKind.CAPTURE_READ_ORDER.value, f"{first_id}:%")
            )
            connection.execute(
                "DELETE FROM state WHERE kind=? AND (id LIKE ? OR id LIKE ?)",
                (StateKind.CAPTURE_PHYSICAL_RECEIPT.value, f"head:{first_id}:%", f"part:{first_id}:%"),
            )
            connection.commit()
    ready = tmp_path / "ready"
    ready.mkdir(mode=0o2750)
    ready.chmod(0o2750)
    with InternalAudioStore(store.state_db) as audio:
        waiting = finalize_public_audio_v2(
            audio,
            (SqlitePublicationSource(audio, first_id),),
            ready,
            PublicAudioV2Options(ReadyConfig(target_audio_seconds=0.2), ClockState(), 100, True, 128),
        )
    assert waiting.published == ()
    sources: list[str] = []
    for start, timestamp in ((100, 1), (104, 4)):
        attempt = store.prepare_streaming_attempt(start, 8)
        attempt.prepare_leg(start, 8)
        attempt.record_read_begin(ReadBeginNotification(start, 8))
        tail_timestamp = timestamp + 2
        tail = _record(tail_timestamp)[: 5 + len(_packet(tail_timestamp))]
        attempt.accept_chunk(start, _record(timestamp) + _record(timestamp + 1), tail)
        sources.append(attempt.attempt_id)
        attempt.close()
        assert store.quarantine_pending("interrupted") == (sources[-1],)
        settle_unavailable(store.state_db, start + 4, 120)

    completed_id = _complete(store, 108, 7)
    store.record_salvage_drain(RingInfo(109, 109, 100, 0, RECORD_SIZE), 109)

    _assert_retained_before_publication(store, sources, previous_deadline)

    options = PublicAudioV2Options(
        ReadyConfig(target_audio_seconds=0.2), ClockState(), 109 if with_closure else None, with_closure, 128
    )
    with monkeypatch.context() as patch, InternalAudioStore(store.state_db) as audio:
        patch.setattr(
            ready_v2_stage, "commit_v2_stage" if after_rename else "materialize_v2_stage_with_failure_latch", _interrupt
        )
        with pytest.raises(ReadyBundleError, match="injected restart"):
            finalize_public_audio_v2(
                audio, tuple(SqlitePublicationSource(audio, item) for item in (first_id, completed_id)), ready, options
            )
    with InternalAudioStore(store.state_db) as audio:
        outcome = finalize_public_audio_v2(
            audio,
            tuple(SqlitePublicationSource(audio, item) for item in (first_id, completed_id)),
            ready,
            options,
        )
    _verify_mixed_publication(store, ready, tmp_path, options, outcome)


def _verify_mixed_publication(
    store: StagingStore,
    ready: Path,
    tmp_path: Path,
    options: PublicAudioV2Options,
    outcome: ReadyOutcome,
) -> None:
    assert len(outcome.published) == 1
    manifest = _manifest(outcome.published[0].path / "manifest.json")
    assert manifest["packet_count"] == 11
    assert _packets((outcome.published[0].path / "audio.ogg").read_bytes())[2:] == tuple(
        _packet(timestamp) for timestamp in (9, 10, 11, 12, 1, 2, 3, 4, 5, 6, 7)
    )
    assert sum("source_loss" in boundary["facts"] for boundary in manifest["boundaries"]) == 2
    repeat_ids = (_complete(store, 96, 9), _complete(store, 108, 7))
    with InternalAudioStore(store.state_db) as audio:
        repeated = finalize_public_audio_v2(
            audio, tuple(SqlitePublicationSource(audio, item) for item in repeat_ids), ready, options
        )
    assert repeated.published == ()
    checkpoint = tmp_path / "checkpoint.json"
    checkpoint.write_text(dumps({"acknowledged": [{"id": manifest["id"], "audio_sha256": manifest["audio_sha256"]}]}))
    assert len(retire_acknowledged_public_audio_v2(ready, store.state_db, checkpoint)) == 1
    following = _complete(store, 109, 8)
    with InternalAudioStore(store.state_db) as audio:
        later = finalize_public_audio_v2(
            audio,
            (SqlitePublicationSource(audio, following),),
            ready,
            PublicAudioV2Options(ReadyConfig(target_audio_seconds=0.02), ClockState(), 110, True, 128),
        )
    assert len(later.published) == 1
    later_manifest = _manifest(later.published[0].path / "manifest.json")
    assert later_manifest["packet_count"] == 1


def _assert_retained_before_publication(store: StagingStore, sources: list[str], previous_deadline: bool) -> None:
    start_ns = 1_000_000_000_000
    retention = 72 * 3600.0
    if previous_deadline:
        with closing(store.state_db.open_connection()) as connection:
            connection.executemany(
                "UPDATE capture_source SET quarantine_disposition='unprocessable', "
                "terminal_reason='settled framing quarantine', terminal_time=?, retention_deadline=? WHERE source_id=?",
                ((str(start_ns - 2), str(start_ns - 1), source_id) for source_id in sources),
            )
            connection.commit()
    sweep_terminal_quarantine(store.state_db, now_ns=start_ns, retention_seconds=retention)
    sweep_terminal_quarantine(
        store.state_db, now_ns=start_ns + int(retention * 1_000_000_000), retention_seconds=retention
    )
    with closing(store.state_db.open_connection(read_only=True)) as connection:
        for source_id, tail_timestamp in zip(sources, (3, 6), strict=True):
            assert (
                connection.execute("SELECT count(*) FROM capture_record WHERE source_id=?", (source_id,)).fetchone()[0]
                == 2
            )
            assert connection.execute(
                "SELECT length(bytes) FROM capture_tail WHERE source_id=?", (source_id,)
            ).fetchone()[0] == 5 + len(_packet(tail_timestamp))
        connection.execute("BEGIN")
        legs = pending_salvage_legs(connection, None)
        assert [leg.head.source_id for leg in legs] == sources
        assert [leg.packet_count for leg in legs] == [3, 3]

"""Checks for physical coverage by durable salvage publications."""

from contextlib import closing
from hashlib import sha256
from json import dumps, loads
from pathlib import Path
from typing import cast

import pytest

from omi_collector.capture.adapters.collector_state_db import StateDBError, StateKind, StateTransaction
from omi_collector.capture.adapters.framing_incidents import settle_unavailable
from omi_collector.capture.adapters.internal_audio_store import InternalAudioStore
from omi_collector.capture.adapters.quarantine_expiry import sweep_terminal_quarantine
from omi_collector.capture.adapters.ready_bundles import (
    PublicAudioV2Options,
    SqlitePublicationSource,
    finalize_public_audio_v2,
    retire_acknowledged_public_audio_v2,
)
from omi_collector.capture.adapters.ready_ledger import canonical_json
from omi_collector.capture.adapters.salvage_admission import pending_salvage_legs
from omi_collector.capture.adapters.salvage_retention import (
    IncompleteSalvageProofError,
    authorize_salvage_retention,
    expire_salvage_payload,
    terminal_authorization_valid,
    verify_salvage_coverage,
)
from omi_collector.capture.domain.clock_state import ClockState
from omi_collector.capture.domain.ring_protocol import RECORD_SIZE, ReadBeginNotification, RingInfo
from omi_collector.config import ReadyConfig
from staging_test_factory import StagingStore
from test_ogg_opus import _packets
from test_recording_gap_recovery import _complete, _interrupted_tail, _packet, _record


def test_proof_requires_matching_ready_receipt_for_all_bytes(tmp_path: Path) -> None:
    store = StagingStore(tmp_path / "spool", tmp_path / "captures")
    attempt = store.prepare_streaming_attempt(100, 4)
    attempt.prepare_leg(100, 4)
    attempt.record_read_begin(ReadBeginNotification(100, 4))
    attempt.accept_chunk(100, _record(1), _record(2)[: 5 + len(_packet(2))])
    source_id = attempt.attempt_id
    attempt.close()
    store.quarantine_pending("interrupted")
    settle_unavailable(store.state_db, 103, 104)
    ready_source = _complete(store, 104, 3)
    store.record_salvage_drain(RingInfo(105, 105, 100, 0, RECORD_SIZE), 105)
    with closing(store.state_db.open_connection()) as connection:
        connection.execute(
            "UPDATE capture_source SET quarantine_disposition='unprocessable',terminal_reason='settled framing quarantine',"
            "terminal_time='1',retention_deadline='2' WHERE source_id=?",
            (source_id,),
        )
        connection.commit()
    assert not sweep_terminal_quarantine(store.state_db, now_ns=3, retention_seconds=10).progressed
    with closing(store.state_db.open_connection()) as connection:
        connection.execute("BEGIN")
        with pytest.raises(IncompleteSalvageProofError, match="missing publication receipt"):
            verify_salvage_coverage(connection, source_id)
        connection.rollback()
    ready = tmp_path / "ready"
    ready.mkdir(mode=0o2750)
    ready.chmod(0o2750)
    with InternalAudioStore(store.state_db) as audio:
        result = finalize_public_audio_v2(
            audio,
            (SqlitePublicationSource(audio, ready_source),),
            ready,
            PublicAudioV2Options(ReadyConfig(target_audio_seconds=0.02), ClockState(), 105, True, 128),
        )
    assert len(result.published) == 1
    _add_matching_observation(store, source_id)
    _check_proof_and_partial_expiry(store, source_id)

    assert sweep_terminal_quarantine(store.state_db, now_ns=1000, retention_seconds=10).progressed
    manifest = cast(dict[str, object], loads((result.published[0].path / "manifest.json").read_text()))
    checkpoint = tmp_path / "checkpoint.json"
    checkpoint.write_text(dumps({"acknowledged": [{"id": manifest["id"], "audio_sha256": manifest["audio_sha256"]}]}))
    assert len(retire_acknowledged_public_audio_v2(ready, store.state_db, checkpoint)) == 1
    restarted = StagingStore(tmp_path / "spool", tmp_path / "captures")
    deadline = 1000 + 10_000_000_000
    assert not sweep_terminal_quarantine(
        restarted.state_db, now_ns=deadline - 1, retention_seconds=10, chunk_limit=1
    ).progressed
    assert sweep_terminal_quarantine(
        restarted.state_db, now_ns=deadline, retention_seconds=10, chunk_limit=1
    ).progressed
    restarted = StagingStore(tmp_path / "spool", tmp_path / "captures")
    assert sweep_terminal_quarantine(
        restarted.state_db, now_ns=deadline + 1, retention_seconds=10, chunk_limit=1
    ).progressed
    assert sweep_terminal_quarantine(
        restarted.state_db, now_ns=deadline + 2, retention_seconds=10, chunk_limit=1
    ).progressed
    assert sweep_terminal_quarantine(
        restarted.state_db, now_ns=deadline + 3, retention_seconds=10, chunk_limit=1
    ).progressed
    _finish_cleanup(restarted, source_id, deadline)


def _finish_cleanup(restarted: StagingStore, source_id: str, deadline: int) -> None:
    for step in range(10):
        if restarted.state_db.get(StateKind.SALVAGE_SOURCE_TERMINAL, f"plan:{source_id}") is None:
            break
        sweep_terminal_quarantine(restarted.state_db, now_ns=deadline + 4 + step, retention_seconds=10, chunk_limit=1)
    assert restarted.state_db.get(StateKind.SALVAGE_SOURCE_TERMINAL, f"plan:{source_id}") is None
    marker = restarted.state_db.get(StateKind.SALVAGE_SOURCE_TERMINAL, source_id)
    assert marker is not None and len(dumps(marker)) < 1024
    with closing(restarted.state_db.open_connection(read_only=True)) as connection:
        assert (
            connection.execute(
                "SELECT count(*) FROM state WHERE kind=? AND id LIKE ?",
                (StateKind.CAPTURE_PHYSICAL_RECEIPT.value, f"part:{source_id}:%"),
            ).fetchone()[0]
            == 0
        )
        assert (
            connection.execute("SELECT count(*) FROM capture_observation WHERE source_id=?", (source_id,)).fetchone()[0]
            == 0
        )
        assert (
            connection.execute("SELECT count(*) FROM capture_record WHERE source_id=?", (source_id,)).fetchone()[0] == 0
        )
        assert (
            connection.execute("SELECT count(*) FROM capture_tail WHERE source_id=?", (source_id,)).fetchone()[0] == 0
        )
        assert (
            connection.execute(
                "SELECT count(*) FROM capture_framing_incident WHERE incident_id=?", (source_id,)
            ).fetchone()[0]
            == 1
        )


def _add_matching_observation(store: StagingStore, source_id: str) -> None:
    tail = _record(2)[: 5 + len(_packet(2))]
    with closing(store.state_db.open_connection()) as connection:
        connection.execute(
            "INSERT INTO capture_observation(source_id,incident_id,leg_generation,read_start,read_count,"
            "prefix_record_count,received_bytes,tail) VALUES (?,?,1,?,4,1,?,?)",
            (source_id, source_id, (100).to_bytes(8, "big"), RECORD_SIZE + len(tail), tail),
        )
        connection.execute(
            "INSERT INTO capture_observation_chunk(source_id,leg_generation,byte_offset,bytes) VALUES (?,1,0,?)",
            (source_id, _record(1)),
        )
        connection.commit()


def _check_proof_and_partial_expiry(store: StagingStore, source_id: str) -> None:
    with closing(store.state_db.open_connection()) as connection:
        connection.execute("BEGIN")
        verify_salvage_coverage(connection, source_id)
        connection.execute("SAVEPOINT observation_mismatch")
        connection.execute(
            "UPDATE capture_observation_chunk SET bytes=? WHERE source_id=?", (bytes(RECORD_SIZE), source_id)
        )
        with pytest.raises(IncompleteSalvageProofError, match="not covered"):
            verify_salvage_coverage(connection, source_id)
        connection.execute("ROLLBACK TO observation_mismatch")
        connection.execute("RELEASE observation_mismatch")
        state = StateTransaction(connection)
        state.put(
            StateKind.ORDERED_RETIREMENT,
            source_id,
            {"artifact_id": "a" * 64, "successor_id": "b" * 64, "count": 2, "sha256": "c" * 64, "cursor": 1},
        )
        assert not authorize_salvage_retention(connection, source_id, 1000, 100)
        state.delete(StateKind.ORDERED_RETIREMENT, source_id)
        assert authorize_salvage_retention(connection, source_id, 1000, 100)
        assert terminal_authorization_valid(connection, source_id)
        state.put(
            StateKind.ORDERED_RETIREMENT,
            source_id,
            {"artifact_id": "a" * 64, "successor_id": "b" * 64, "count": 2, "sha256": "c" * 64, "cursor": 1},
        )
        assert not terminal_authorization_valid(connection, source_id)
        assert expire_salvage_payload(connection, source_id, 1100, 1) == 0
        state.delete(StateKind.ORDERED_RETIREMENT, source_id)
        connection.execute("SAVEPOINT changed_receipt")
        receipt = state.get(StateKind.SALVAGE_PUBLICATION_RECEIPT, f"{source_id}:1")
        assert receipt is not None
        receipt["descriptor_sha256"] = "f" * 64
        state.put(StateKind.SALVAGE_PUBLICATION_RECEIPT, f"{source_id}:1", receipt)
        assert not terminal_authorization_valid(connection, source_id)
        connection.execute("ROLLBACK TO changed_receipt")
        connection.execute("RELEASE changed_receipt")
        assert terminal_authorization_valid(connection, source_id)
        assert expire_salvage_payload(connection, source_id, 1099, 1) == 0
        assert expire_salvage_payload(connection, source_id, 1100, 1) == 1
        assert terminal_authorization_valid(connection, source_id)
        assert expire_salvage_payload(connection, source_id, 1100, 1) == 1
        assert terminal_authorization_valid(connection, source_id)
        connection.rollback()
        connection.execute("BEGIN")
        connection.execute(
            "DELETE FROM state WHERE kind=? AND id=?",
            (StateKind.SALVAGE_PUBLICATION_RECEIPT.value, f"{source_id}:1"),
        )
        with pytest.raises(IncompleteSalvageProofError, match="missing publication receipt"):
            verify_salvage_coverage(connection, source_id)
        connection.rollback()


def test_sweep_expires_changed_future_page_after_restart(tmp_path: Path) -> None:
    from omi_collector.capture.adapters.internal_audio_store import DrainCheckpoint, InternalAudioStoreError

    store = StagingStore(tmp_path / "spool", tmp_path / "captures")
    attempt = store.prepare_streaming_attempt(100, 132)
    attempt.prepare_leg(100, 132)
    attempt.record_read_begin(ReadBeginNotification(100, 132))
    attempt.accept_chunk(100, b"".join(_record(item) for item in range(1, 129)))
    attempt.accept_chunk(228, _record(129))
    source_id = attempt.attempt_id
    attempt.close()
    store.quarantine_pending("interrupted")
    settle_unavailable(store.state_db, 231, 232)
    completed = _complete(store, 232, 130)
    store.record_salvage_drain(RingInfo(233, 233, 100, 0, RECORD_SIZE), 233)
    ready = tmp_path / "ready"
    ready.mkdir(mode=0o2750)
    ready.chmod(0o2750)
    with InternalAudioStore(store.state_db) as audio:
        result = finalize_public_audio_v2(
            audio,
            (SqlitePublicationSource(audio, completed),),
            ready,
            PublicAudioV2Options(ReadyConfig(target_audio_seconds=0.02), ClockState(), 233, True, 128),
        )
        with pytest.raises(InternalAudioStoreError, match="receiving"):
            audio.commit_checked_drain(source_id, 129, (_record(130),), DrainCheckpoint(1))
    assert len(result.published) == 1
    with closing(store.state_db.open_connection()) as connection:
        connection.execute(
            "UPDATE capture_source SET quarantine_disposition='unprocessable',terminal_reason='settled framing quarantine',"
            "terminal_time='1',retention_deadline='2' WHERE source_id=?",
            (source_id,),
        )
        connection.commit()
    retention = 72 * 3600.0
    t0 = 1_000_000_000_000
    assert sweep_terminal_quarantine(store.state_db, now_ns=t0, retention_seconds=retention).progressed
    with closing(store.state_db.open_connection()) as connection:
        assert (
            connection.execute("SELECT COUNT(*) FROM capture_record WHERE source_id=?", (source_id,)).fetchone()[0]
            == 129
        )
        connection.execute(
            "UPDATE capture_record SET payload=?,device_timestamp=0 WHERE source_id=? AND ordinal IN (0,128)",
            (bytes(440), source_id),
        )
        connection.commit()
    deadline = t0 + int(retention * 1_000_000_000)
    restarted = StagingStore(tmp_path / "spool", tmp_path / "captures")
    assert not sweep_terminal_quarantine(
        restarted.state_db, now_ns=deadline - 1, retention_seconds=retention, chunk_limit=128
    ).progressed
    _assert_later_publication(restarted, source_id, ready, result.published[0].path)
    assert sweep_terminal_quarantine(
        restarted.state_db, now_ns=deadline, retention_seconds=retention, chunk_limit=128
    ).progressed
    _assert_record_count(restarted, source_id, 1)
    _assert_new_locator_is_preserved(restarted, source_id, deadline)
    assert sweep_terminal_quarantine(
        restarted.state_db, now_ns=deadline + 1, retention_seconds=retention, chunk_limit=128
    ).progressed
    _assert_record_count(restarted, source_id, 0)
    _finish_cleanup(restarted, source_id, deadline)
    _assert_cleanup_is_idempotent(restarted, source_id, deadline)


def _assert_record_count(store: StagingStore, source_id: str, count: int) -> None:
    with closing(store.state_db.open_connection(read_only=True)) as connection:
        assert (
            connection.execute("SELECT COUNT(*) FROM capture_record WHERE source_id=?", (source_id,)).fetchone()[0]
            == count
        )


def _assert_later_publication(store: StagingStore, source_id: str, ready: Path, original: Path) -> None:
    original_audio = sha256((original / "audio.ogg").read_bytes()).digest()
    receipt = store.state_db.get(StateKind.SALVAGE_PUBLICATION_RECEIPT, f"{source_id}:1")
    later_source = _interrupted_tail(store, 234, 200)
    with closing(store.state_db.open_connection(read_only=True)) as connection:
        connection.execute("BEGIN")
        assert [leg.head.source_id for leg in pending_salvage_legs(connection, None)] == [later_source]
    options = PublicAudioV2Options(ReadyConfig(target_audio_seconds=0.02), ClockState(), None, False, 128)
    with InternalAudioStore(store.state_db) as audio:
        later = finalize_public_audio_v2(audio, (), ready, options)
    assert len(later.published) == 1
    assert _packets((later.published[0].path / "audio.ogg").read_bytes())[2:] == (_packet(200),)
    assert sha256((original / "audio.ogg").read_bytes()).digest() == original_audio
    assert store.state_db.get(StateKind.SALVAGE_PUBLICATION_RECEIPT, f"{source_id}:1") == receipt


def _assert_cleanup_is_idempotent(restarted: StagingStore, source_id: str, deadline: int) -> None:
    with closing(restarted.state_db.open_connection()) as connection:
        connection.execute("BEGIN")
        assert expire_salvage_payload(connection, source_id, deadline + 100, 128) == 0
        with pytest.raises(ValueError, match="positive"):
            expire_salvage_payload(connection, source_id, deadline + 100, 0)
        state = StateTransaction(connection)
        state.put(StateKind.SALVAGE_SOURCE_TERMINAL, source_id, {"invalid": True})
        assert pending_salvage_legs(connection, None) == ()
        connection.rollback()


def _assert_new_locator_is_preserved(restarted: StagingStore, source_id: str, deadline: int) -> None:
    with closing(restarted.state_db.open_connection()) as connection:
        connection.execute("BEGIN")
        connection.execute(
            "INSERT INTO capture_record(source_id,ordinal,device_timestamp,payload) VALUES (?,127,0,?)",
            (source_id, bytes(440)),
        )
        assert expire_salvage_payload(connection, source_id, deadline + 1, 128) == 0
        connection.rollback()


def test_numbered_exact_replay_retains_proof_after_ack(tmp_path: Path) -> None:
    from omi_collector.capture.adapters.framing_incidents import settle_recovered
    from omi_collector.capture.domain.ring_protocol import DoneNotification

    store = StagingStore(tmp_path / "spool", tmp_path / "captures")
    attempt = store.prepare_streaming_attempt(100, 4)
    attempt.prepare_leg(100, 4)
    attempt.record_read_begin(ReadBeginNotification(100, 4))
    attempt.accept_chunk(100, _record(1) + _record(2), _record(3)[: 5 + len(_packet(3))])
    source_id = attempt.attempt_id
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
    assert settle_recovered(store.state_db, retry_id) == (source_id,)
    store.record_salvage_drain(RingInfo(104, 104, 100, 0, RECORD_SIZE), 104)
    ready = tmp_path / "ready"
    ready.mkdir(mode=0o2750)
    ready.chmod(0o2750)
    with InternalAudioStore(store.state_db) as audio:
        result = finalize_public_audio_v2(
            audio,
            (SqlitePublicationSource(audio, retry_id),),
            ready,
            PublicAudioV2Options(ReadyConfig(target_audio_seconds=0.02), ClockState(), 104, True, 128),
        )
    assert len(result.published) == 1
    manifest = cast(dict[str, object], loads((result.published[0].path / "manifest.json").read_text()))
    checkpoint = tmp_path / "checkpoint.json"
    checkpoint.write_text(dumps({"acknowledged": [{"id": manifest["id"], "audio_sha256": manifest["audio_sha256"]}]}))
    assert len(retire_acknowledged_public_audio_v2(ready, store.state_db, checkpoint)) == 1
    _assert_replay_receipt_blocks_reissue(store, source_id, ready)
    with closing(store.state_db.open_connection()) as connection:
        connection.execute("DELETE FROM capture_record WHERE source_id=?", (retry_id,))
        connection.commit()
        connection.execute("BEGIN")
        verify_salvage_coverage(connection, source_id)
        assert authorize_salvage_retention(connection, source_id, 1000, 100)
        connection.rollback()


def _assert_replay_receipt_blocks_reissue(store: StagingStore, source_id: str, ready: Path) -> None:
    key = f"{source_id}:1"
    receipt = store.state_db.get(StateKind.SALVAGE_PUBLICATION_RECEIPT, key)
    assert receipt is not None and receipt["disposition"] == "exact_replay"
    assert store.state_db.get(StateKind.SALVAGE_SOURCE_TERMINAL, source_id) is None
    options = PublicAudioV2Options(ReadyConfig(target_audio_seconds=0.02), ClockState(), None, False, 128)
    with InternalAudioStore(store.state_db) as audio:
        assert finalize_public_audio_v2(audio, (), ready, options).published == ()
    # Even an absent caller frontier must not reissue an already bound receipt.
    with closing(store.state_db.open_connection(read_only=True)) as connection:
        connection.execute("BEGIN")
        assert pending_salvage_legs(connection, None) == ()
    store.state_db.put(StateKind.SALVAGE_PUBLICATION_RECEIPT, key, {**receipt, "descriptor_sha256": "f" * 64})
    try:
        with InternalAudioStore(store.state_db) as audio, pytest.raises(StateDBError, match="receipt is invalid"):
            finalize_public_audio_v2(audio, (), ready, options)
    finally:
        store.state_db.put(StateKind.SALVAGE_PUBLICATION_RECEIPT, key, receipt)
    _assert_malformed_bound_receipts_are_rejected(store, key, receipt, ready, options)


def _assert_malformed_bound_receipts_are_rejected(
    store: StagingStore,
    key: str,
    receipt: dict[str, object],
    ready: Path,
    options: PublicAudioV2Options,
) -> None:
    artifact = cast(str, receipt["artifact_id"])
    ledger = store.state_db.get(StateKind.READY_PUBLICATION, artifact)
    assert ledger is not None
    binding = cast(dict[str, object], ledger["salvage_receipts"])
    digests = cast(dict[str, object], binding["receipts"])
    try:
        for field, value in (("version", 2), ("disposition", "emitted")):
            changed = {**receipt, field: value}
            changed_binding = {**binding, "receipts": {**digests, key: sha256(canonical_json(changed)).hexdigest()}}
            store.state_db.put(StateKind.SALVAGE_PUBLICATION_RECEIPT, key, changed)
            store.state_db.put(StateKind.READY_PUBLICATION, artifact, {**ledger, "salvage_receipts": changed_binding})
            with InternalAudioStore(store.state_db) as audio, pytest.raises(StateDBError, match="receipt is invalid"):
                finalize_public_audio_v2(audio, (), ready, options)
    finally:
        store.state_db.put(StateKind.SALVAGE_PUBLICATION_RECEIPT, key, receipt)
        store.state_db.put(StateKind.READY_PUBLICATION, artifact, ledger)


def test_two_legs_cover_different_records_and_tail(tmp_path: Path) -> None:
    from omi_collector.capture.adapters.internal_audio_store import CaptureTail, DrainCheckpoint

    store = StagingStore(tmp_path / "spool", tmp_path / "captures")
    source_id = "a" * 32
    tail = _record(3)[: 5 + len(_packet(3))]
    with InternalAudioStore(store.state_db) as audio:
        audio.create_source(source_id, "attempt", 100, 104)
        audio.prepare_leg(source_id, 100, 4)
        audio.record_read_begin(source_id, 100, 4)
        audio.commit_checked_drain(source_id, 0, (_record(1),), DrainCheckpoint(1))
        audio.interrupt(source_id)
        audio.prepare_leg(source_id, 100, 4)
        audio.record_read_begin(source_id, 100, 4)
        audio.commit_checked_drain(
            source_id,
            0,
            (_record(1), _record(2)),
            DrainCheckpoint(2, CaptureTail(2, 2, 2 * RECORD_SIZE + len(tail), 2 * RECORD_SIZE, tail)),
        )
        audio.interrupt(source_id)
    assert store.quarantine_pending("interrupted") == (source_id,)
    settle_unavailable(store.state_db, 103, 104)
    ready_source = _complete(store, 104, 4)
    store.record_salvage_drain(RingInfo(105, 105, 100, 0, RECORD_SIZE), 105)
    ready = tmp_path / "ready"
    ready.mkdir(mode=0o2750)
    ready.chmod(0o2750)
    with InternalAudioStore(store.state_db) as audio:
        result = finalize_public_audio_v2(
            audio,
            (SqlitePublicationSource(audio, ready_source),),
            ready,
            PublicAudioV2Options(ReadyConfig(target_audio_seconds=0.02), ClockState(), 105, True, 128),
        )
    assert len(result.published) == 1
    with closing(store.state_db.open_connection()) as connection:
        connection.execute("BEGIN")
        verify_salvage_coverage(connection, source_id)
        assert authorize_salvage_retention(connection, source_id, 1000, 100)
        connection.rollback()


def test_observed_replay_proof_survives_target_cleanup_and_rejects_tampering(tmp_path: Path) -> None:
    store = StagingStore(tmp_path / "spool", tmp_path / "captures")
    sources = []
    for _ in range(2):
        attempt = store.prepare_streaming_attempt(100, 4)
        attempt.prepare_leg(100, 4)
        attempt.record_read_begin(ReadBeginNotification(100, 4))
        attempt.accept_chunk(100, _record(1) + _record(2), _record(3)[: 5 + len(_packet(3))])
        sources.append(attempt.attempt_id)
        attempt.close()
        store.quarantine_pending("interrupted")
    settle_unavailable(store.state_db, 104, 104)
    store.record_salvage_drain(RingInfo(104, 104, 100, 0, RECORD_SIZE), 104)
    ready = tmp_path / "ready"
    ready.mkdir(mode=0o2750)
    ready.chmod(0o2750)
    with InternalAudioStore(store.state_db) as audio:
        result = finalize_public_audio_v2(
            audio,
            (),
            ready,
            PublicAudioV2Options(ReadyConfig(target_audio_seconds=0.02), ClockState(), None, False, 128),
        )
    assert len(result.published) == 1
    manifest = cast(dict[str, object], loads((result.published[0].path / "manifest.json").read_text()))
    checkpoint = tmp_path / "checkpoint.json"
    checkpoint.write_text(dumps({"acknowledged": [{"id": manifest["id"], "audio_sha256": manifest["audio_sha256"]}]}))
    assert len(retire_acknowledged_public_audio_v2(ready, store.state_db, checkpoint)) == 1
    target, repeated = sources
    with closing(store.state_db.open_connection()) as connection:
        connection.execute("BEGIN")
        assert authorize_salvage_retention(connection, target, 1000, 100)
        assert expire_salvage_payload(connection, target, 1100, 128) == 2
        assert expire_salvage_payload(connection, target, 1100, 128) == 1
        assert expire_salvage_payload(connection, target, 1100, 128) > 0
        assert terminal_authorization_valid(connection, target)
        assert StateTransaction(connection).get(StateKind.SALVAGE_SOURCE_TERMINAL, f"plan:{target}") is None
        verify_salvage_coverage(connection, repeated)
        state = StateTransaction(connection)
        receipt = state.get(StateKind.SALVAGE_PUBLICATION_RECEIPT, f"{repeated}:1")
        assert receipt is not None and receipt["disposition"] == "exact_replay"
        receipt["descriptor_sha256"] = "f" * 64
        state.put(StateKind.SALVAGE_PUBLICATION_RECEIPT, f"{repeated}:1", receipt)
        with pytest.raises(IncompleteSalvageProofError, match="ledger does not bind"):
            verify_salvage_coverage(connection, repeated)
        connection.rollback()

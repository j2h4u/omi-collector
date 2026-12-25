"""Adversarial typed-source, retry-deadline, and shutdown publication races."""

from __future__ import annotations

import asyncio
import errno
import logging
import os
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import sha256
from json import dumps, loads
from pathlib import Path
from threading import Event
from typing import cast

import pytest

from omi_collector.capture.adapters import staging_store as staging_store_module
from omi_collector.capture.adapters.internal_audio_store import (
    AUDIO_RECORD_SIZE,
    CaptureRecord,
    DrainCheckpoint,
    InternalAudioStore,
)
from omi_collector.capture.adapters.opportunistic_runtime import OpportunisticRuntime
from omi_collector.capture.adapters.ready_bundles import (
    ReadyBundleError,
    ReadyOutcome,
    ReadyOutcomeState,
    SqlitePublicationSource,
)
from omi_collector.capture.adapters.staging_contract import DeviceAlreadyRunningError
from omi_collector.capture.adapters.staging_filesystem import DeviceLock
from omi_collector.capture.application.quarantine_maintenance import QuarantineMaintenance
from omi_collector.capture.domain.ring_protocol import DoneNotification, ReadBeginNotification
from staging_test_factory import StagingStore
from test_publication_fsm import _store

# Publication does real file I/O in worker threads, so on a loaded host a hook can take longer
# than a few seconds to be reached. Wait for the observable fact; pytest-timeout catches a hang.
_READINESS_WAIT_SECONDS = 30.0


def _record(sequence: int) -> bytes:
    return sequence.to_bytes(4, "big") + bytes((2, 8, sequence % 256)) + bytes(AUDIO_RECORD_SIZE - 7)


def _add_source(store: StagingStore, start: int, count: int = 1) -> None:
    attempt = store.prepare_streaming_attempt(start, count)
    attempt.prepare_leg(start, count)
    attempt.record_read_begin(ReadBeginNotification(start, count))
    attempt.accept_chunk(start, b"".join(_record(sequence) for sequence in range(start, start + count)))
    assert attempt.finish_read(DoneNotification(0, start + count), count * AUDIO_RECORD_SIZE)
    attempt.seal(DoneNotification(0, start + count))
    attempt.close()


def _insert_source(audio_store: InternalAudioStore, source_id: str, start: int, raw: bytes) -> None:
    count = len(raw) // AUDIO_RECORD_SIZE
    digest = sha256(raw).hexdigest()
    audio_store.create_source(source_id, "attempt", start, start + count)
    audio_store.prepare_leg(source_id, start, count)
    audio_store.record_read_begin(source_id, start, count)
    audio_store.commit_drain(
        source_id,
        0,
        (raw[offset : offset + AUDIO_RECORD_SIZE] for offset in range(0, len(raw), AUDIO_RECORD_SIZE)),
        DrainCheckpoint(1, expected_sha256=digest),
    )
    assert audio_store.finish_read(source_id, start + count, len(raw))
    audio_store.seal_source(
        source_id,
        leg_generation=1,
        expected_count=count,
        expected_sha256=digest,
    )


def _patch_finalize_to_add_exact_source(monkeypatch: pytest.MonkeyPatch, raw: bytes) -> list[tuple[str, ...]]:
    original = cast(Callable[..., ReadyOutcome], staging_store_module.finalize_public_audio_v2)
    admitted_sources: list[tuple[str, ...]] = []

    def add_after_first_attempt(*args: object, **kwargs: object) -> ReadyOutcome:
        sources = cast(tuple[SqlitePublicationSource, ...], args[1])
        admitted_sources.append(tuple(source.source_id for source in sources))
        result = original(*args, **kwargs)
        if len(admitted_sources) == 1:
            _insert_source(cast(InternalAudioStore, args[0]), "b" * 32, 100, raw)
        return result

    monkeypatch.setattr(staging_store_module, "finalize_public_audio_v2", add_after_first_attempt)
    return admitted_sources


def _patch_finalize_to_pause(monkeypatch: pytest.MonkeyPatch, entered: Event, release: Event) -> list[int]:
    original = cast(Callable[..., ReadyOutcome], staging_store_module.finalize_public_audio_v2)
    calls = [0]

    def pause_after_real_finalization(*args: object, **kwargs: object) -> ReadyOutcome:
        outcome = original(*args, **kwargs)
        calls[0] += 1
        entered.set()
        if not release.wait(_READINESS_WAIT_SECONDS):
            raise AssertionError("test did not release the in-flight publication")
        return outcome

    monkeypatch.setattr(staging_store_module, "finalize_public_audio_v2", pause_after_real_finalization)
    return calls


def _count_source_page_reads(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    counts = [0, 0]
    original = InternalAudioStore.read_record_page

    def counted(
        store: InternalAudioStore, source_id: str, after_ordinal: int = -1, limit: int = 128
    ) -> tuple[CaptureRecord, ...]:
        records = original(store, source_id, after_ordinal, limit)
        counts[0] += 1
        counts[1] += len(records)
        return records

    monkeypatch.setattr(InternalAudioStore, "read_record_page", counted)
    return counts


def test_inflight_source_change_cannot_settle_the_old_revision(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    store = _store(tmp_path)
    _add_source(store, 100)
    raw = _record(100)
    store.append_ready_closure(101, "drained")
    counts = _count_source_page_reads(monkeypatch)
    admitted_sources = _patch_finalize_to_add_exact_source(monkeypatch, raw)

    outcome = store.recover_and_publish()
    assert not store.publication_followup_due()

    assert admitted_sources and "b" * 32 not in admitted_sources[0]
    assert any("b" * 32 in sources for sources in admitted_sources[1:])
    assert outcome.state is ReadyOutcomeState.PUBLISHED
    assert len(outcome.published) == 1
    assert outcome.published[0].record_count == 1
    assert outcome.published[0].next_sequence == 101
    assert counts[0] > 0 and counts[1] > 0
    assert len(tuple((tmp_path / "ready").iterdir())) == 1


def test_changed_blocked_revisions_use_one_publication_dispatch_loop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = _store(tmp_path)
    calls = [0]
    publications = [0]
    held_lease: list[DeviceLock] = []

    def blocked_until_inventory_exhausted() -> ReadyOutcome:
        held_lease[0].require_active()
        publications[0] += 1
        if calls[0] < 1_200:
            calls[0] += 1
            return ReadyOutcome(
                ReadyOutcomeState.BLOCKED,
                reason="controlled_custody_conflict",
                remaining_at_frontier=True,
            )
        return ReadyOutcome(ReadyOutcomeState.WAITING, reason="controlled_inventory_exhausted")

    monkeypatch.setattr(store, "_publication_revision", lambda: calls[0])
    monkeypatch.setattr(store, "_recover_and_publish_unlocked", blocked_until_inventory_exhausted)

    with store.device_lock(operation="publication_dispatch_regression") as lease:
        held_lease.append(lease)
        outcome = store.publish_ready(lease)

    assert calls[0] == 1_200
    assert publications[0] == 1_201
    assert outcome.state is ReadyOutcomeState.WAITING
    assert outcome.reason == "controlled_inventory_exhausted"


def test_repaired_checkpoint_during_blocked_effect_is_rechecked(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = _store(tmp_path)
    checkpoint = tmp_path / "work" / "omi-ready-checkpoint.json"
    checkpoint.parent.mkdir()
    checkpoint.write_text("invalid")
    original = staging_store_module.acknowledged_public_audio_v2
    calls = 0

    def repair_after_failed_read(path: Path) -> tuple[tuple[str, str], ...]:
        nonlocal calls
        calls += 1
        try:
            return original(path)
        except ReadyBundleError:
            path.write_text(
                dumps(
                    {
                        "audio_contract": "omi-audio-v2",
                        "analysis_cursor": None,
                        "vad_decisions": [],
                        "open_speech_tail": None,
                        "acknowledged": [],
                    }
                )
            )
            raise

    monkeypatch.setattr(staging_store_module, "acknowledged_public_audio_v2", repair_after_failed_read)
    outcome = store.recover_and_publish()
    assert calls >= 2
    assert outcome.state is ReadyOutcomeState.WAITING
    assert not store.publication_followup_due()


def test_published_outcome_survives_blocked_followup_ending_in_waiting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = _store(tmp_path)
    published = ReadyOutcome(ReadyOutcomeState.PUBLISHED, reason="first_publication")
    effects = iter((published, ReadyOutcome(ReadyOutcomeState.BLOCKED, reason="changed_input")))
    revisions = iter((0, 1, 1, 2, 2))
    revision_reads = [0]
    held_lease: list[DeviceLock] = []

    def changing_revision() -> int:
        revision_reads[0] += 1
        if revision_reads[0] == 5:
            store.publication_capture_begin()
        return next(revisions)

    def publication_effect() -> ReadyOutcome:
        held_lease[0].require_active()
        return next(effects)

    monkeypatch.setattr(store, "_publication_revision", changing_revision)
    monkeypatch.setattr(store, "_recover_and_publish_unlocked", publication_effect)

    with store.device_lock(operation="publication_result_regression") as lease:
        held_lease.append(lease)
        outcome = store.publish_ready(lease)

    assert revision_reads[0] == 5
    assert outcome is published


def test_published_outcome_survives_post_effect_revision_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = _store(tmp_path)
    published = ReadyOutcome(ReadyOutcomeState.PUBLISHED, reason="published")
    original = store._publication_revision
    calls = 0

    def revision() -> object:
        nonlocal calls
        calls += 1
        if calls > 1:
            raise PermissionError(errno.EACCES, "revision denied")
        return original()

    monkeypatch.setattr(store, "_publication_revision", revision)
    monkeypatch.setattr(store, "_recover_and_publish_unlocked", lambda: published)
    assert store.recover_and_publish() is published
    assert store.publication_retry_schedule() is not None


def test_repeated_retry_wakes_keep_the_absolute_deadline_and_one_effect(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    backoff = 30.0
    store = _store(tmp_path, threshold=0.04, backoff=backoff)
    _add_source(store, 100)
    store.append_ready_closure(101, "drained")
    counts = _count_source_page_reads(monkeypatch)
    original_lock = store.device_lock
    attempts = [0]

    @contextmanager
    def busy_once(*, operation: str = "unknown") -> Iterator[DeviceLock]:
        attempts[0] += 1
        if attempts[0] == 1:
            raise DeviceAlreadyRunningError
        with original_lock(operation=operation) as lease:
            yield lease

    monkeypatch.setattr(store, "device_lock", busy_once)
    clock = [0.0]
    monkeypatch.setattr(staging_store_module, "monotonic", lambda: clock[0])
    maintenance = QuarantineMaintenance(store, None, OpportunisticRuntime())

    asyncio.run(
        _exercise_retry_deadline(
            _RetryScenario(store, maintenance, counts, clock, backoff, attempts, tmp_path / "ready")
        )
    )


def test_checkpoint_access_denial_is_diagnostic_and_ack_retry_self_heals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = _store(tmp_path, backoff=0.02)
    _add_source(store, 100)
    store.append_ready_closure(101, "drained")
    published = store.recover_and_publish().published[0]
    checkpoint = tmp_path / "work" / "omi-ready-checkpoint.json"
    checkpoint.parent.mkdir()
    checkpoint.write_text(
        dumps(
            {
                "acknowledged": [
                    {
                        "id": published.bundle_id,
                        "audio_sha256": loads(published.path.joinpath("manifest.json").read_text(encoding="utf-8"))[
                            "audio_sha256"
                        ],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    deny_checkpoint = [True]
    original_lstat = Path.lstat

    def deny_checkpoint_lstat(path: Path) -> os.stat_result:
        if path == checkpoint and deny_checkpoint[0]:
            raise PermissionError(errno.EACCES, "test access denied", str(path))
        return original_lstat(path)

    diagnostics: list[dict[str, object]] = []

    def capture_diagnostic(event: str, *_args: object, **fields: object) -> None:
        if event == "ready_publication_failure":
            diagnostics.append(fields)

    outcomes: list[ReadyOutcome] = []
    retry_completed = Event()
    original_recover = store.recover_and_publish

    def observe_recovery() -> ReadyOutcome:
        outcome = original_recover()
        outcomes.append(outcome)
        if len(outcomes) > 1:
            retry_completed.set()
        return outcome

    monkeypatch.setattr(Path, "lstat", deny_checkpoint_lstat)
    monkeypatch.setattr(staging_store_module, "debug_event", capture_diagnostic)
    monkeypatch.setattr(store, "recover_and_publish", observe_recovery)
    maintenance = QuarantineMaintenance(store, None, OpportunisticRuntime())

    async def scenario() -> None:
        await maintenance.ensure_publication_ready()
        assert outcomes[0].state is ReadyOutcomeState.TRANSIENT
        assert outcomes[0].reason == "publication_access_denied"
        assert store.publication_retry_schedule() is not None
        assert store.publication_wake_admitted()
        assert published.path.exists()

        deny_checkpoint[0] = False
        assert await asyncio.to_thread(retry_completed.wait, _READINESS_WAIT_SECONDS), "retry did not complete"
        await maintenance.close()

    asyncio.run(scenario())

    assert len(diagnostics) == 1
    assert "logger" not in diagnostics[0]
    assert diagnostics[0]["phase"] == "input_revision"
    assert diagnostics[0]["error_type"] == "PermissionError"
    assert diagnostics[0]["errno"] == errno.EACCES
    assert diagnostics[0]["path"] == str(checkpoint)
    assert outcomes[1].state is ReadyOutcomeState.WAITING
    assert published.path.exists()
    assert store.retire_acknowledged_ready(should_defer=lambda: False) == 1
    assert not published.path.exists()
    assert store.publication_retry_schedule() is None


def test_publication_effect_access_denial_has_typed_retry_diagnostic(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = _store(tmp_path)
    _add_source(store, 100)
    store.append_ready_closure(101, "drained")
    failure_path = tmp_path / "protected" / "checkpoint.json"

    def fail_effect() -> ReadyOutcome:
        raise PermissionError(errno.EACCES, "test access denied", str(failure_path))

    monkeypatch.setattr(store, "_recover_and_publish_unlocked", fail_effect)
    diagnostics: list[dict[str, object]] = []

    def capture_diagnostic(event: str, *_args: object, **fields: object) -> None:
        if event == "ready_publication_failure":
            diagnostics.append(fields)

    monkeypatch.setattr(staging_store_module, "debug_event", capture_diagnostic)

    outcome = store.recover_and_publish()

    assert outcome.state is ReadyOutcomeState.TRANSIENT
    assert outcome.reason == "publication_access_denied"
    assert store.publication_retry_schedule() is not None
    assert len(diagnostics) == 1
    assert "logger" not in diagnostics[0]
    assert diagnostics[0]["phase"] == "publication_effect"
    assert diagnostics[0]["error_type"] == "PermissionError"
    assert diagnostics[0]["errno"] == errno.EACCES
    assert diagnostics[0]["path"] == str(failure_path)


def test_secondary_revision_access_denial_preserves_effect_error_context(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = _store(tmp_path)
    failure_path = tmp_path / "protected" / "checkpoint.json"
    revision_calls = [0]
    original_revision = store._publication_revision

    def fail_after_initial_revision() -> object:
        revision_calls[0] += 1
        if revision_calls[0] > 1:
            raise PermissionError(errno.EACCES, "test access denied", str(failure_path))
        return original_revision()

    def fail_effect() -> ReadyOutcome:
        raise ReadyBundleError("controlled publication failure")

    monkeypatch.setattr(store, "_publication_revision", fail_after_initial_revision)
    monkeypatch.setattr(store, "_recover_and_publish_unlocked", fail_effect)
    diagnostics: list[dict[str, object]] = []

    def capture_diagnostic(event: str, *_args: object, **fields: object) -> None:
        if event == "ready_publication_failure":
            diagnostics.append(fields)

    monkeypatch.setattr(staging_store_module, "debug_event", capture_diagnostic)

    outcome = store.recover_and_publish()

    assert outcome.state is ReadyOutcomeState.TRANSIENT
    assert outcome.reason == "publication_access_denied"
    assert store.publication_retry_schedule() is not None
    assert [diagnostic["phase"] for diagnostic in diagnostics] == [
        "publication_effect",
        "post_effect_revision",
        "input_revision",
    ]
    assert diagnostics[0]["error_type"] == "ReadyBundleError"
    assert diagnostics[0]["errno"] is None
    assert diagnostics[1]["error_type"] == "PermissionError"
    assert diagnostics[1]["errno"] == errno.EACCES
    assert diagnostics[1]["path"] == str(failure_path)


@pytest.mark.parametrize("site", ["finalize_public_audio_v2", "resume_retired_public_audio_v2"])
def test_terminal_publication_rejection_logs_redacted_stack_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, site: str
) -> None:
    store = _store(tmp_path)

    def fail(*_args: object, **_kwargs: object) -> None:
        raise ReadyBundleError("private /secret/audio")

    monkeypatch.setattr(staging_store_module, site, fail)
    caplog.set_level(logging.INFO)
    first = store.recover_and_publish()
    assert first.state is ReadyOutcomeState.BLOCKED
    assert first.reason == "private /secret/audio"
    assert store.recover_and_publish().state is ReadyOutcomeState.BLOCKED
    records = [record for record in caplog.records if "ready_publication_failure" in record.getMessage()]
    assert len(records) == 1
    assert records[0].levelno >= logging.WARNING
    assert "ReadyBundleError" in caplog.text
    assert "capture/adapters/staging_store.py:" in caplog.text
    assert "private" not in caplog.text
    assert "/secret/audio" not in caplog.text
    assert str(tmp_path) not in caplog.text


def test_finalization_rejection_with_revision_failure_preserves_both_diagnostics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    store = _store(tmp_path)
    original_revision = store._publication_revision
    calls = 0

    def revision() -> object:
        nonlocal calls
        calls += 1
        if calls > 1:
            raise PermissionError(errno.EACCES, "private", str(tmp_path / "secret"))
        return original_revision()

    def fail(*_args: object, **_kwargs: object) -> None:
        raise ReadyBundleError("private /secret/audio")

    monkeypatch.setattr(store, "_publication_revision", revision)
    monkeypatch.setattr(staging_store_module, "finalize_public_audio_v2", fail)
    diagnostics: list[dict[str, object]] = []

    def capture(event: str, *_args: object, **fields: object) -> None:
        if event == "ready_publication_failure":
            diagnostics.append(fields)

    monkeypatch.setattr(staging_store_module, "debug_event", capture)
    caplog.set_level(logging.WARNING)
    outcome = store.recover_and_publish()
    assert outcome.state is ReadyOutcomeState.TRANSIENT
    assert outcome.reason == "publication_access_denied"
    warnings = [record for record in caplog.records if record.levelno >= logging.WARNING]
    assert len(warnings) == 1
    assert "ReadyBundleError" in warnings[0].getMessage()
    assert any(item["phase"] == "post_effect_revision" and item["errno"] == errno.EACCES for item in diagnostics)
    assert "private" not in caplog.text
    assert "/secret/audio" not in caplog.text


@dataclass
class _RetryScenario:
    store: StagingStore
    maintenance: QuarantineMaintenance
    counts: list[int]
    clock: list[float]
    backoff: float
    attempts: list[int]
    ready_root: Path


async def _exercise_retry_deadline(scenario: _RetryScenario) -> None:
    store, maintenance = scenario.store, scenario.maintenance
    counts, clock = scenario.counts, scenario.clock
    backoff, attempts, ready_root = scenario.backoff, scenario.attempts, scenario.ready_root
    clock[0] = asyncio.get_running_loop().time()
    first = await asyncio.to_thread(store.recover_and_publish)
    assert first.state is ReadyOutcomeState.TRANSIENT
    assert first.reason == "publication_lock_busy"
    schedule = store.publication_retry_schedule()
    assert schedule is not None
    generation, deadline = schedule
    assert deadline == clock[0] + backoff
    assert attempts[0] == 1
    await maintenance.ensure_publication_ready()
    for _ in range(4):
        maintenance.schedule_publication_retry()
        retry_task = maintenance._publication_retry_task
        assert retry_task is not None
        await retry_task
        await asyncio.sleep(0)
        await maintenance.ensure_publication_ready()
        handle = maintenance._publication_retry_handle
        assert store.publication_retry_schedule() == schedule
        assert handle is not None and handle.when() == deadline
        assert attempts[0] == 1 and tuple(counts) == (0, 0)
    clock[0] = deadline
    assert store.publication_timer_fired(generation, deadline)
    maintenance.schedule_publication_retry()
    retry_task = maintenance._publication_retry_task
    assert retry_task is not None
    await retry_task
    await asyncio.sleep(0)
    assert (await asyncio.to_thread(store.recover_and_publish)).state is ReadyOutcomeState.WAITING
    await maintenance.close()
    assert attempts[0] == 2 and counts[0] > 0 and counts[1] > 0
    assert not tuple(ready_root.iterdir())
    final_counts = tuple(counts)
    assert not store.publication_timer_fired(generation, deadline)
    maintenance.schedule_publication_retry()
    for _ in range(3):
        assert (await asyncio.to_thread(store.recover_and_publish)).state is ReadyOutcomeState.WAITING
    assert attempts[0] == 2 and tuple(counts) == final_counts


def test_shutdown_joins_owned_publication_and_ignores_late_completion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = _store(tmp_path)
    _add_source(store, 100)
    store.append_ready_closure(101, "drained")
    counts = _count_source_page_reads(monkeypatch)
    entered = Event()
    release = Event()
    calls = _patch_finalize_to_pause(monkeypatch, entered, release)
    maintenance = QuarantineMaintenance(store, None, OpportunisticRuntime())

    asyncio.run(
        _exercise_shutdown(_ShutdownScenario(store, maintenance, counts, calls, entered, release, tmp_path / "ready"))
    )


@dataclass
class _ShutdownScenario:
    store: StagingStore
    maintenance: QuarantineMaintenance
    counts: list[int]
    calls: list[int]
    entered: Event
    release: Event
    ready_root: Path


async def _exercise_shutdown(scenario: _ShutdownScenario) -> None:
    store, maintenance = scenario.store, scenario.maintenance
    counts, calls = scenario.counts, scenario.calls
    entered, release, ready_root = scenario.entered, scenario.release, scenario.ready_root
    maintenance.schedule_publication_retry()
    background = maintenance._publication_retry_task
    assert background is not None
    try:
        assert await asyncio.to_thread(entered.wait, _READINESS_WAIT_SECONDS), "publication did not reach finalize"
        reads_at_shutdown = tuple(counts)
        assert calls == [1]
        closing = asyncio.create_task(maintenance.close())
        await asyncio.sleep(0)
        assert not store.publication_wake_admitted()
        for _ in range(2):
            closing.cancel()
            await asyncio.sleep(0)
            assert not closing.done()
        assert (await asyncio.to_thread(store.recover_and_publish)).reason == "publication_closed"
        assert not store.publication_timer_fired(0, 0.0)
        maintenance.schedule_publication_retry()
        assert tuple(counts) == reads_at_shutdown and calls == [1]
        release.set()
        closed = await asyncio.gather(closing, return_exceptions=True)
        assert isinstance(closed[0], asyncio.CancelledError)
        await asyncio.gather(background, return_exceptions=True)
        assert maintenance._publication_retry_task is None and not store.publication_wake_admitted()
        assert maintenance._publication_retry_handle is None and calls == [1]
        assert len(tuple(ready_root.iterdir())) == 1
        closed_counts = tuple(counts)
        assert closed_counts[0] >= reads_at_shutdown[0] and closed_counts[1] >= reads_at_shutdown[1]
        assert (await asyncio.to_thread(store.recover_and_publish)).reason == "publication_closed"
        assert not store.publication_timer_fired(0, 0.0)
        maintenance.schedule_publication_retry()
        assert tuple(counts) == closed_counts
    finally:
        release.set()
        if not background.done():
            background.cancel()
        await asyncio.gather(background, return_exceptions=True)
        await maintenance.close()

"""Startup closure behavior for durable unpublished streaming attempts."""

from __future__ import annotations

import asyncio
import sqlite3
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import closing, suppress
from dataclasses import dataclass, replace
from functools import wraps
from pathlib import Path
from struct import pack
from threading import Event, Thread
from typing import cast, override

import pytest

from fakes import DelayedNotification, ScriptedRingSession, WriteStep
from omi_collector.capture.adapters.attempt_writer import WriterError, WriterFailedError
from omi_collector.capture.adapters.attempts import DurableSqliteSeal
from omi_collector.capture.adapters.collector_state_db import StateKind
from omi_collector.capture.adapters.confirmed_loss import ConfirmedLossError, read_confirmed_losses
from omi_collector.capture.adapters.internal_audio_store import CaptureSource
from omi_collector.capture.adapters.opportunistic_runtime import OpportunisticRuntime
from omi_collector.capture.adapters.staging_contract import AttemptDescriptor, StagingError
from omi_collector.capture.adapters.staging_writer import StagingWriter
from omi_collector.capture.application.batch_machine import CursorAction
from omi_collector.capture.application.batch_reconciliation import (
    BatchReconciler,
    ConcurrentAdvanceError,
    CursorConsistencyError,
    classify_advance_cursor,
)
from omi_collector.capture.application.collector import (
    CollectionResult,
    CollectorTimeoutError,
    FramingRecoveryDeferredError,
    ProgressEvent,
    RingTransferError,
    TransferInterruptedError,
    TransferTimeouts,
)
from omi_collector.capture.application.ports import (
    BatchWriterPort,
    DurablePrefixShape,
    DurableSealShape,
    SealResultShape,
    StagingPort,
    WriterProgressShape,
)
from omi_collector.capture.application.quality_metrics import (
    QualityMetricsPort,
    SequenceLossMetric,
    SessionQuality,
    utc_timestamp,
)
from omi_collector.capture.application.session_lifecycle import (
    OpportunisticOptions,
    RetryPolicy,
    SessionPhaseState,
    session_retry_outcome,
)
from omi_collector.capture.application.storage_fault import FatalInternalAudioStorageError
from omi_collector.capture.domain.ring_protocol import (
    RECORD_SIZE,
    DoneNotification,
    ReadBeginNotification,
    RingInfo,
    RingStatus,
)
from omi_collector.config import DEFAULT_CONFIG, WriterConfig
from staging_test_factory import (
    StagingStore,
    attempt_records,
    attempt_source,
    closure_payload,
    closure_rows,
    storage_call,
)


def _record(value: int) -> bytes:
    payload = bytes((2, 8, value % 251 + 1))
    return pack(">I", value) + payload + bytes(RECORD_SIZE - 4 - len(payload))


def _async_test[**P, T](function: Callable[P, Awaitable[T]]) -> Callable[P, T]:
    @wraps(function)
    def run(*args: P.args, **kwargs: P.kwargs) -> T:
        return asyncio.run(function(*args, **kwargs))

    return run


def _seed_partial(spool: Path, capture_root: Path) -> tuple[StagingStore, CaptureSource, tuple[bytes, ...]]:
    def seed() -> tuple[StagingStore, CaptureSource, tuple[bytes, ...]]:
        store = StagingStore(spool, capture_root)
        attempt = store.prepare_streaming_attempt(100, 2)
        try:
            attempt.prepare_leg(100, 2)
            attempt.record_read_begin(ReadBeginNotification(100, 2))
            attempt.accept_chunk(100, _record(100))
            attempt.interrupt()
            attempt.prepare_leg(100, 1)
            attempt.record_read_begin(ReadBeginNotification(100, 1))
            attempt.accept_chunk(100, _record(100))
            assert attempt.finish_read(DoneNotification(0, 101), RECORD_SIZE)
            prefix = attempt.checkpoint()
        finally:
            attempt.close(durable=True)

        assert prefix.next_sequence == 101
        descriptor = store.pending_attempts()[0]
        source = attempt_source(store, descriptor.attempt_id)
        assert source is not None
        return store, source, attempt_records(store, descriptor.attempt_id)

    return storage_call(seed)


@_async_test
async def test_regressed_pending_prefix_keeps_authenticated_visit_frontier(tmp_path: Path) -> None:
    store, _source, _records = _seed_partial(tmp_path / "spool", tmp_path / "captures")
    descriptor = store.pending_attempts()[0]
    durable_next = store.open_attempt(descriptor.attempt_id).recover().valid_records + descriptor.start_sequence
    assert durable_next == 101
    runtime = _Runtime()
    options = _options()

    async def quarantine(attempt_id: str) -> None:
        await asyncio.to_thread(store.quarantine_attempt_source, attempt_id)

    reconciler = BatchReconciler(store, options, runtime, quarantine)
    reconciler.set_startup_state(descriptor, durable_next)
    current = RingInfo(99, 102, 100, 0, RECORD_SIZE)
    session = ScriptedRingSession(
        RingStatus(0, 0, 0, 1),
        (
            WriteStep(b"\x11" + (99).to_bytes(8, "big") + (2).to_bytes(4, "big"), (_wire_begin(99, 2),)),
            WriteStep(b"\x13"),
        ),
    )

    async def info(_session: object) -> RingInfo:
        return current

    task = asyncio.create_task(reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile")))
    try:
        async with asyncio.timeout(5):
            while not runtime.proxies or not runtime.proxies[0].read_begin_complete.is_set():
                await asyncio.sleep(0)
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
        assert reconciler.pending_descriptor is None
        assert reconciler.durable_progress() == 101
        await reconciler.close_visit("absence")
        assert closure_rows(store) == [{"next_sequence": 101, "reason": "absence"}]
    finally:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await _close_real_writers(runtime)
        await session.close()


@_async_test
async def test_cursor_ahead_with_metrics_disabled_has_no_metrics_error_event(tmp_path: Path) -> None:
    store, _source, _records = _seed_partial(tmp_path / "spool", tmp_path / "captures")
    store.preflight_storage()
    store.initialize_confirmed_loss_ledger()
    descriptor = store.pending_attempts()[0]
    durable_next = store.open_attempt(descriptor.attempt_id).recover().valid_records + descriptor.start_sequence
    runtime = _Runtime()

    async def quarantine(_attempt_id: str) -> None:
        return None

    operational_events: list[dict[str, object]] = []

    def emit_operational(event: dict[str, object]) -> None:
        operational_events.append(event)

    options = replace(_options(), operational=emit_operational)
    reconciler = BatchReconciler(store, options, runtime, quarantine)
    reconciler.set_startup_state(descriptor, durable_next)
    current = RingInfo(103, 103, 100, 0, RECORD_SIZE)
    session = ScriptedRingSession(RingStatus(0, 0, 0, 1))

    async def info(_session: object) -> RingInfo:
        return current

    try:
        disposition, _ = await reconciler.connected_step(
            session, current, info, SessionPhaseState("read/reconcile", SessionQuality(None, "test"))
        )
        assert disposition == "drained"
        result = reconciler.drained_result()
        assert isinstance(result, CollectionResult)
        assert result.packet_count == 1
        assert [event.get("event") for event in operational_events] == ["loss_detected"]
        assert all(event != "quality_metrics_write_error" for event, _error, _fields in runtime.debug_errors)
        terminal_source = attempt_source(store, descriptor.attempt_id)
        assert terminal_source is not None
        assert terminal_source.lifecycle == "sealed_waiting"
        assert terminal_source.committed_count == 1
        assert attempt_records(store, descriptor.attempt_id) == (_record(100),)
        assert not store.capture_root.exists() or not tuple(store.capture_root.iterdir())
    finally:
        await _close_real_writers(runtime)
        await session.close()


@_async_test
async def test_cursor_ahead_with_zero_durable_prefix_does_not_arm_public_drain(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def seed_empty() -> StagingStore:
        store = StagingStore(tmp_path / "spool", tmp_path / "captures")
        attempt = store.prepare_streaming_attempt(100, 2)
        attempt.prepare_leg(100, 2)
        attempt.record_read_begin(ReadBeginNotification(100, 2))
        attempt.checkpoint()
        attempt.close(durable=True)
        return store

    store = storage_call(seed_empty)
    store.preflight_storage()
    store.initialize_confirmed_loss_ledger()
    descriptor = store.pending_attempts()[0]
    runtime = _Runtime()
    arm_calls: list[tuple[str, int]] = []
    original_arm = store.public_drain.arm_pending

    def record_arm(source_id: str, frontier: int) -> None:
        arm_calls.append((source_id, frontier))
        original_arm(source_id, frontier)

    monkeypatch.setattr(store.public_drain, "arm_pending", record_arm)
    reconciler = BatchReconciler(
        store,
        replace(_options(), public_drain=store.public_drain),
        runtime,
        _ignore_quarantine,
    )
    reconciler.set_startup_state(descriptor, descriptor.start_sequence)
    current = RingInfo(102, 102, 100, 0, RECORD_SIZE)
    session = ScriptedRingSession(RingStatus(0, 0, 0, 1))

    async def info(_session: object) -> RingInfo:
        return current

    try:
        await reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile"))
        assert arm_calls == []
        state = storage_call(lambda: store.state_db.get(StateKind.PENDANT_DRAIN, "current"))
        assert state is None or state["pending_event_id"] is None
    finally:
        await reconciler.close_visit("drained", drain_cursor=102)
        await _close_real_writers(runtime)
        await session.close()


def _reconciler(store: StagingStore, descriptor: AttemptDescriptor, durable_next: int) -> BatchReconciler:
    async def quarantine(_attempt_id: str) -> None:
        return None

    reconciler = BatchReconciler(
        store,
        OpportunisticOptions(
            timeouts=_options().timeouts,
            policy=RetryPolicy(backoff=(0.001,), batch_records=2, stop_after_drained=True),
        ),
        OpportunisticRuntime(),
        quarantine,
    )
    reconciler.set_startup_state(descriptor, durable_next)
    return reconciler


def test_restart_interrupted_preserves_unpublished_partial_and_clears_visit(tmp_path: Path) -> None:
    store, source_before, records_before = _seed_partial(tmp_path / "spool", tmp_path / "captures")
    descriptor = store.pending_attempts()[0]
    durable_next = store.open_attempt(descriptor.attempt_id).recover().valid_records + descriptor.start_sequence
    reconciler = _reconciler(store, descriptor, durable_next)

    assert reconciler.pending_descriptor == descriptor
    assert reconciler.pending_durable_next == 101
    assert reconciler.durable_progress() == 101

    asyncio.run(reconciler.close_visit("restart_interrupted"))

    assert attempt_source(store, descriptor.attempt_id) == source_before
    assert attempt_records(store, descriptor.attempt_id) == records_before
    assert store.pending_attempts() == (descriptor,)
    assert closure_payload(store) is None
    assert reconciler.pending_descriptor is None
    assert reconciler.pending_durable_next is None
    assert reconciler.durable_progress() == 0


def test_absence_publishes_authenticated_partial_and_closes_visit(tmp_path: Path) -> None:
    store, source_before, records_before = _seed_partial(tmp_path / "spool", tmp_path / "captures")
    descriptor = store.pending_attempts()[0]
    durable_next = store.open_attempt(descriptor.attempt_id).recover().valid_records + descriptor.start_sequence
    reconciler = _reconciler(store, descriptor, durable_next)

    asyncio.run(reconciler.close_visit("absence"))

    terminal_source = attempt_source(store, descriptor.attempt_id)
    assert terminal_source is not None
    assert terminal_source.lifecycle == "sealed_waiting"
    assert terminal_source.committed_count == source_before.committed_count == len(records_before)
    assert terminal_source.committed_sha256 == source_before.committed_sha256
    assert store.pending_attempts() == ()
    assert closure_rows(store) == [{"next_sequence": 101, "reason": "absence"}]
    assert reconciler.pending_descriptor is None
    assert reconciler.pending_durable_next is None
    assert reconciler.durable_progress() == 0
    assert not store.capture_root.exists() or not tuple(store.capture_root.iterdir())


@_async_test
async def test_empty_positive_admission_cancellation_creates_no_absence_closure(tmp_path: Path) -> None:
    runtime = _Runtime()
    store, reconciler = _make_reconciler(tmp_path, runtime, _options())
    current = RingInfo(100, 102, 100, 0, RECORD_SIZE)
    read = WriteStep(
        b"\x11" + (100).to_bytes(8, "big") + (2).to_bytes(4, "big"),
        (_wire_begin(100, 2),),
    )
    session = ScriptedRingSession(RingStatus(0, 0, 0, 1), (read, WriteStep(b"\x13")))

    async def info(_session: object) -> RingInfo:
        return current

    task = asyncio.create_task(reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile")))
    try:
        async with asyncio.timeout(5):
            while not runtime.proxies or not runtime.proxies[0].read_begin_complete.is_set():
                await asyncio.sleep(0)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        else:
            raise AssertionError("positive admission should still be waiting for DATA")
        await reconciler.close_visit("absence")
        assert reconciler.durable_progress() == 0
        assert closure_payload(store) is None
        assert not store.capture_root.exists() or not tuple(store.capture_root.iterdir())
        assert not runtime.proxies[0].thread.is_alive()
        with store.device_lock():
            pass
    finally:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await _close_real_writers(runtime)
        await session.close()


class _WriterProxy:
    """Fault boundary around a real writer; all storage work stays real."""

    def __init__(self, writer: BatchWriterPort) -> None:
        self.writer = writer
        self.seal_fault: BaseException | None = None
        self.prepare_fault: BaseException | None = None
        self.start_fault: BaseException | None = None
        self.close_fault: BaseException | None = None
        self.failure_fault: BaseException | None = None
        self.checkpoint_fault: BaseException | None = None
        self.interrupt_fault: BaseException | None = None
        self.late_seal_fault: BaseException | None = None
        self.seal_result_calls = 0
        self._initial_prefix: DurablePrefixShape | None = None
        self._attempt_id: str | None = None
        self.checkpoint_calls = 0
        self.checkpoint_hook: Callable[[], None] | None = None
        self.restore_clock: Callable[[], None] | None = None
        self.read_begin_complete = asyncio.Event()

    @property
    def attempt_id(self) -> str:
        assert self._attempt_id is not None
        return self._attempt_id

    @property
    def thread(self) -> Thread:
        return self.writer.thread

    @property
    def progress(self) -> WriterProgressShape:
        return self.writer.progress

    @property
    def failure(self) -> BaseException | None:
        return self.failure_fault or self.writer.failure

    @property
    def submitted_high_water(self) -> int:
        return self.writer.submitted_high_water

    @property
    def written_high_water(self) -> int:
        return self.writer.written_high_water

    async def start(self) -> None:
        await self.writer.start()
        self._attempt_id = self.writer.attempt_id
        self._initial_prefix = self.writer.initial_prefix
        if self.start_fault is not None:
            raise self.start_fault

    @property
    def initial_prefix(self) -> DurablePrefixShape:
        assert self._initial_prefix is not None
        return self._initial_prefix

    @property
    def settled_prefix(self) -> DurablePrefixShape | None:
        return self.writer.settled_prefix

    async def prepare_leg(self, start_sequence: int, record_count: int) -> DurablePrefixShape:
        if self.prepare_fault is not None:
            raise self.prepare_fault
        return await self.writer.prepare_leg(start_sequence, record_count)

    async def read_begin(self, notice: ReadBeginNotification) -> object:
        result = await self.writer.read_begin(notice)
        self.read_begin_complete.set()
        return result

    async def checkpoint(self) -> DurablePrefixShape:
        self.checkpoint_calls += 1
        if self.checkpoint_fault is not None:
            error, self.checkpoint_fault = self.checkpoint_fault, None
            if self.checkpoint_hook is not None:
                hook, self.checkpoint_hook = self.checkpoint_hook, None
                hook()
            raise error
        return await self.writer.checkpoint()

    async def barrier(self) -> DurablePrefixShape:
        return await self.writer.barrier()

    async def interrupt(self) -> DurablePrefixShape:
        if self.interrupt_fault is not None:
            error, self.interrupt_fault = self.interrupt_fault, None
            raise error
        return await self.writer.interrupt()

    async def finish_read(self, done_notice: DoneNotification) -> bool:
        return await self.writer.finish_read(done_notice)

    async def quarantine_unconfirmed(self) -> DurablePrefixShape:
        return await self.writer.quarantine_unconfirmed()

    async def seal(self, done_notice: DoneNotification) -> SealResultShape | DurableSealShape:
        result = await self.writer.seal(done_notice)
        if self.seal_fault is not None:
            error, self.seal_fault = self.seal_fault, None
            raise error
        return result

    async def await_seal_result(self) -> SealResultShape | DurableSealShape | None:
        self.seal_result_calls += 1
        if self.seal_result_calls > 1 and self.late_seal_fault is not None:
            raise self.late_seal_fault
        return await self.writer.await_seal_result()

    async def publish_prefix(self) -> SealResultShape | DurableSealShape | None:
        return await self.writer.publish_prefix()

    async def close(self) -> None:
        if self.restore_clock is not None:
            restore, self.restore_clock = self.restore_clock, None
            restore()
        await self.writer.close()
        if self.close_fault is not None:
            raise self.close_fault

    def publish(self, high_water: int, tail: bytes = b"") -> bool:
        return self.writer.publish(high_water, tail)

    async def wait_failure(self) -> BaseException:
        return await self.writer.wait_failure()

    def submit_read_begin(self, notice: ReadBeginNotification) -> object:
        future = cast(asyncio.Future[object], self.writer.submit_read_begin(notice))
        future.add_done_callback(lambda _done: self.read_begin_complete.set())
        return future


class _Runtime(OpportunisticRuntime):
    def __init__(self) -> None:
        self.proxies: list[_WriterProxy] = []
        self.debug_errors: list[tuple[str, BaseException, dict[str, object]]] = []
        self.seal_fault: BaseException | None = None
        self.prepare_fault: BaseException | None = None
        self.start_fault: BaseException | None = None
        self.close_fault: BaseException | None = None
        self.failure_fault: BaseException | None = None
        self.checkpoint_fault: BaseException | None = None
        self.interrupt_fault: BaseException | None = None
        self.late_seal_fault: BaseException | None = None
        self.checkpoint_hook: Callable[[], None] | None = None
        self.restore_clock: Callable[[], None] | None = None

    @override
    def make_batch_writer(
        self,
        staging: StagingPort,
        start: int,
        count: int,
        *,
        source_start: int,
        source: memoryview,
        config: WriterConfig,
    ) -> BatchWriterPort:
        proxy = _WriterProxy(
            super().make_batch_writer(staging, start, count, source_start=source_start, source=source, config=config)
        )
        proxy.seal_fault = self.seal_fault
        self.seal_fault = None
        proxy.prepare_fault = self.prepare_fault
        proxy.start_fault = self.start_fault
        self.start_fault = None
        proxy.close_fault = self.close_fault
        proxy.failure_fault = self.failure_fault
        proxy.checkpoint_fault = self.checkpoint_fault
        proxy.interrupt_fault = self.interrupt_fault
        self.interrupt_fault = None
        proxy.late_seal_fault = self.late_seal_fault
        proxy.checkpoint_hook = self.checkpoint_hook
        proxy.restore_clock = self.restore_clock
        self.proxies.append(proxy)
        return proxy

    @override
    def debug_exception(self, event: str, error: BaseException, **fields: object) -> None:
        self.debug_errors.append((event, error, fields))


async def _close_real_writers(runtime: _Runtime) -> None:
    for proxy in runtime.proxies:
        if proxy.thread.is_alive():
            await proxy.writer.close()
        assert not proxy.thread.is_alive()


def _wire_info(read: int, write: int) -> bytes:
    return b"\x02" + pack(">QQIQH", read, write, 100, 0, RECORD_SIZE)


def _wire_record(value: int) -> bytes:
    return b"\x03" + _record(value)


def _wire_begin(start: int, count: int) -> bytes:
    return b"\x05" + start.to_bytes(8, "big") + count.to_bytes(4, "big")


def _wire_done(end: int) -> bytes:
    return b"\x04" + b"\x00" + end.to_bytes(8, "big")


def _options(*, advance: bool = True) -> OpportunisticOptions:
    return OpportunisticOptions(
        timeouts=TransferTimeouts(
            info=DEFAULT_CONFIG.transfer.info_timeout_seconds,
            transfer=DEFAULT_CONFIG.transfer.sync_timeout_seconds,
        ),
        policy=RetryPolicy(backoff=(0.001,), batch_records=2, stop_after_drained=True, advance_enabled=advance),
    )


def _real_batch_steps() -> tuple[WriteStep, ...]:
    return (
        WriteStep(
            b"\x11" + (100).to_bytes(8, "big") + (2).to_bytes(4, "big"),
            (_wire_begin(100, 2), _wire_record(100), _wire_record(101), _wire_done(102)),
        ),
    )


async def _ignore_quarantine(_attempt_id: str) -> None:
    return None


@dataclass(slots=True)
class _CursorAheadLossRetry:
    reconciler: BatchReconciler
    store: StagingStore
    current: RingInfo
    runtime: _Runtime
    session: ScriptedRingSession
    quality: SessionQuality
    events: list[str]
    loss_ids: list[str]
    metrics: _LossMetrics


def _install_confirmed_loss_retry_observers(
    store: StagingStore,
    monkeypatch: pytest.MonkeyPatch,
    events: list[str],
    loss_ids: list[str],
) -> None:
    original_record = store.record_confirmed_loss
    original_read_begin = StagingWriter.read_begin
    original_publish_prefix = StagingWriter.publish_prefix
    original_arm_pending = store.public_drain.arm_pending
    fail_after_recording = True

    def record_loss(attempt_id: str, start: int, end: int, occurred_at: str) -> str:
        nonlocal fail_after_recording
        loss_id = original_record(attempt_id, start, end, occurred_at)
        loss_ids.append(loss_id)
        events.append("loss")
        if fail_after_recording:
            fail_after_recording = False
            raise OSError("simulated interruption after durable loss record")
        return loss_id

    def read_begin(writer: StagingWriter, notice: ReadBeginNotification) -> None:
        events.append("rebind")
        original_read_begin(writer, notice)

    def publish_prefix(writer: StagingWriter) -> SealResultShape | DurableSealShape | None:
        events.append("publish")
        return original_publish_prefix(writer)

    def arm_pending(source_id: str, frontier: int) -> None:
        events.append("arm")
        original_arm_pending(source_id, frontier)

    monkeypatch.setattr(store, "record_confirmed_loss", record_loss)
    monkeypatch.setattr(StagingWriter, "read_begin", read_begin)
    monkeypatch.setattr(StagingWriter, "publish_prefix", publish_prefix)
    monkeypatch.setattr(store.public_drain, "arm_pending", arm_pending)


def _assert_confirmed_loss(store: StagingStore, loss_id: str) -> None:
    [fact] = storage_call(lambda: read_confirmed_losses(store.state_db))
    assert fact.loss_id == loss_id
    assert (fact.start_sequence, fact.end_sequence) == (101, 103)
    assert fact.missing_record_count == 2
    assert fact.missing_raw_bytes == 2 * RECORD_SIZE


def _make_cursor_ahead_loss_retry(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _CursorAheadLossRetry:
    store, _source, _records = _seed_partial(tmp_path / "spool", tmp_path / "captures")
    store.preflight_storage()
    store.initialize_confirmed_loss_ledger()
    descriptor = store.pending_attempts()[0]
    durable_next = store.open_attempt(descriptor.attempt_id).recover().valid_records + descriptor.start_sequence
    runtime = _Runtime()
    metrics = _LossMetrics()
    options = replace(
        _options(),
        quality_metrics=cast(QualityMetricsPort, metrics),
        host_time=lambda: 1_700_000_000.0,
        public_drain=store.public_drain,
    )
    reconciler = BatchReconciler(store, options, runtime, _ignore_quarantine)
    reconciler.set_startup_state(descriptor, durable_next)
    scenario = _CursorAheadLossRetry(
        reconciler,
        store,
        RingInfo(103, 103, 100, 0, RECORD_SIZE),
        runtime,
        ScriptedRingSession(RingStatus(0, 0, 0, 1)),
        SessionQuality(None, "test", session_id="session-1"),
        [],
        [],
        metrics,
    )
    _install_confirmed_loss_retry_observers(store, monkeypatch, scenario.events, scenario.loss_ids)
    return scenario


async def _assert_confirmed_loss_retry_completion(
    scenario: _CursorAheadLossRetry,
    seen: RingInfo | None,
) -> None:
    assert seen is scenario.current
    assert scenario.events == ["loss", "arm", "publish"]
    assert len(scenario.loss_ids) == 2 and scenario.loss_ids[0] == scenario.loss_ids[1]
    _assert_confirmed_loss(scenario.store, scenario.loss_ids[0])
    [metric] = scenario.metrics.losses
    assert metric.loss_id == scenario.loss_ids[0]
    assert metric.occurred_at == utc_timestamp(1_700_000_000.0)
    result = scenario.reconciler.drained_result()
    assert isinstance(result, CollectionResult)
    assert result.packet_count == 1
    assert result.next_sequence == 101
    assert result.advance_confirmed is False
    await scenario.reconciler.close_visit("drained", drain_cursor=scenario.current.read_sequence)
    assert closure_rows(scenario.store) == [{"next_sequence": 101, "reason": "drained"}]


@_async_test
async def test_cursor_ahead_loss_is_durable_before_prefix_publish_and_idempotent_on_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    scenario = _make_cursor_ahead_loss_retry(tmp_path, monkeypatch)

    async def info(_session: object) -> RingInfo:
        return scenario.current

    try:
        with pytest.raises(OSError, match="simulated interruption after durable loss record"):
            await scenario.reconciler.connected_step(
                scenario.session, scenario.current, info, SessionPhaseState("read/reconcile", scenario.quality)
            )
        assert scenario.events == ["loss"]
        _assert_confirmed_loss(scenario.store, scenario.loss_ids[0])

        scenario.events.clear()
        disposition, seen = await scenario.reconciler.connected_step(
            scenario.session,
            scenario.current,
            info,
            SessionPhaseState("read/reconcile", scenario.quality),
        )
        assert (disposition, seen) == ("drained", scenario.current)
        await _assert_confirmed_loss_retry_completion(scenario, seen)
    finally:
        await _close_real_writers(scenario.runtime)
        await scenario.session.close()


@_async_test
async def test_confirmed_loss_write_failure_preserves_unpublished_audio(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store, source_before, records_before = _seed_partial(tmp_path / "spool", tmp_path / "captures")
    store.preflight_storage()
    store.initialize_confirmed_loss_ledger()
    descriptor = store.pending_attempts()[0]
    durable_next = store.open_attempt(descriptor.attempt_id).recover().valid_records + descriptor.start_sequence
    runtime = _Runtime()
    reconciler = BatchReconciler(store, _options(), runtime, _ignore_quarantine)
    reconciler.set_startup_state(descriptor, durable_next)
    current = RingInfo(103, 103, 100, 0, RECORD_SIZE)
    session = ScriptedRingSession(RingStatus(0, 0, 0, 1))
    events: list[str] = []
    original_read_begin = StagingWriter.read_begin
    original_publish_prefix = StagingWriter.publish_prefix

    def fail_record(_attempt_id: str, _start: int, _end: int, _occurred_at: str) -> str:
        events.append("loss")
        raise ConfirmedLossError("simulated confirmed-loss ledger failure")

    def read_begin(writer: StagingWriter, notice: ReadBeginNotification) -> None:
        events.append("rebind")
        original_read_begin(writer, notice)

    def publish_prefix(writer: StagingWriter) -> SealResultShape | DurableSealShape | None:
        events.append("publish")
        return original_publish_prefix(writer)

    monkeypatch.setattr(store, "record_confirmed_loss", fail_record)
    monkeypatch.setattr(StagingWriter, "read_begin", read_begin)
    monkeypatch.setattr(StagingWriter, "publish_prefix", publish_prefix)

    async def info(_session: object) -> RingInfo:
        return current

    try:
        with pytest.raises(ConfirmedLossError, match="simulated confirmed-loss ledger failure"):
            await reconciler.connected_step(
                session, current, info, SessionPhaseState("read/reconcile", SessionQuality(None, "test"))
            )
        assert events == ["loss"]
    finally:
        await _close_real_writers(runtime)
        await session.close()

    assert store.pending_attempts() == (descriptor,)
    assert attempt_source(store, descriptor.attempt_id) == replace(source_before, lifecycle="interrupted")
    assert attempt_records(store, descriptor.attempt_id) == records_before
    assert not store.capture_root.exists() or not tuple(store.capture_root.iterdir())


class _LossMetrics:
    release_version = "test"
    source_revision = None

    def __init__(self) -> None:
        self.losses: list[SequenceLossMetric] = []

    def record_sequence_loss(self, metric: SequenceLossMetric) -> None:
        self.losses.append(metric)


@dataclass
class _CadenceRecorder:
    events: list[ProgressEvent]
    first_reported: asyncio.Event
    loop: asyncio.AbstractEventLoop
    original_time: Callable[[], float]
    fake_now: list[float]
    monkeypatch: pytest.MonkeyPatch

    def __call__(self, event: ProgressEvent) -> None:
        self.events.append(event)
        if len(self.events) == 1:
            self.fake_now[0] = self.original_time()
            self.monkeypatch.setattr(self.loop, "time", lambda: self.fake_now[0])
            self.first_reported.set()
        elif len(self.events) == 2:
            self.monkeypatch.setattr(self.loop, "time", self.original_time)


def _make_reconciler(
    tmp_path: Path, runtime: OpportunisticRuntime, options: OpportunisticOptions
) -> tuple[StagingStore, BatchReconciler]:
    store = StagingStore(tmp_path / "spool", tmp_path / "captures")

    async def quarantine(_attempt_id: str) -> None:
        return None

    return store, BatchReconciler(store, options, runtime, quarantine)


@_async_test
async def test_short_done_preserves_observation_and_restarts_from_fresh_info(tmp_path: Path) -> None:
    runtime = _Runtime()
    store, reconciler = _make_reconciler(tmp_path, runtime, _options(advance=False))
    old = RingInfo(100, 102, 100, 0, RECORD_SIZE)
    fresh = RingInfo(101, 102, 100, 0, RECORD_SIZE)
    partial = _record(100) + b"tail"
    session = ScriptedRingSession(
        RingStatus(0, 0, 0, 1),
        (
            WriteStep(
                b"\x11" + (100).to_bytes(8, "big") + (2).to_bytes(4, "big"),
                (_wire_begin(100, 2), b"\x03" + partial, _wire_done(102)),
            ),
            WriteStep(
                b"\x11" + (101).to_bytes(8, "big") + (1).to_bytes(4, "big"),
                (_wire_begin(101, 1), _wire_record(101), _wire_done(102)),
            ),
        ),
    )
    info_calls = 0

    async def info(_session: object) -> RingInfo:
        nonlocal info_calls
        info_calls += 1
        return fresh

    try:
        assert await reconciler.connected_step(session, old, info, SessionPhaseState("read/reconcile")) == (None, fresh)
        first_id = runtime.proxies[0].attempt_id
        source = attempt_source(store, first_id)
        assert source is not None and source.lifecycle == "blocked"
        assert await reconciler.connected_step(session, fresh, info, SessionPhaseState("read/reconcile")) == (
            "collected",
            fresh,
        )
        assert info_calls == 1
        with closing(sqlite3.connect(store.state_db.path)) as connection:
            assert connection.execute(
                "SELECT tail, done FROM capture_observation WHERE source_id=?", (first_id,)
            ).fetchone() == (b"tail", 1)
            assert connection.execute(
                "SELECT prefix_record_count FROM capture_observation WHERE source_id=?", (first_id,)
            ).fetchone() == (1,)
            assert connection.execute(
                "SELECT status FROM capture_framing_incident WHERE incident_id=?", (first_id,)
            ).fetchone() == ("settled",)
        assert attempt_records(store, first_id) == (_record(100),)
    finally:
        await _close_real_writers(runtime)
        await session.close()


@_async_test
async def test_independent_full_read_settles_recoverable_short_read(tmp_path: Path) -> None:
    runtime = _Runtime()
    store, reconciler = _make_reconciler(tmp_path, runtime, _options(advance=False))
    current = RingInfo(100, 102, 100, 0, RECORD_SIZE)
    command = b"\x11" + (100).to_bytes(8, "big") + (2).to_bytes(4, "big")
    session = ScriptedRingSession(
        RingStatus(0, 0, 0, 1),
        (
            WriteStep(command, (_wire_begin(100, 2), _wire_record(100), _wire_done(102))),
            WriteStep(command, (_wire_begin(100, 2), _wire_record(100), _wire_record(101), _wire_done(102))),
        ),
    )

    async def info(_session: object) -> RingInfo:
        return current

    try:
        assert await reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile")) == (
            None,
            current,
        )
        first_id = runtime.proxies[0].attempt_id
        assert await reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile")) == (
            "collected",
            current,
        )
        with closing(sqlite3.connect(store.state_db.path)) as connection:
            assert connection.execute(
                "SELECT status, settlement_reason FROM capture_framing_incident WHERE incident_id=?", (first_id,)
            ).fetchone() == ("settled", "independent_complete_read")
    finally:
        await _close_real_writers(runtime)
        await session.close()


@_async_test
async def test_corrupt_full_read_keeps_observation_and_does_not_advance(tmp_path: Path) -> None:
    runtime = _Runtime()
    store, reconciler = _make_reconciler(tmp_path, runtime, _options())
    current = RingInfo(100, 102, 100, 0, RECORD_SIZE)
    damaged = bytes([255]) * RECORD_SIZE
    command = b"\x11" + (100).to_bytes(8, "big") + (2).to_bytes(4, "big")
    session = ScriptedRingSession(
        RingStatus(0, 0, 0, 1),
        (WriteStep(command, (_wire_begin(100, 2), _wire_record(100), b"\x03" + damaged, _wire_done(102))),),
    )

    async def info(_session: object) -> RingInfo:
        return current

    try:
        assert await reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile")) == (
            None,
            current,
        )
        first_id = runtime.proxies[0].attempt_id
        with closing(sqlite3.connect(store.state_db.path)) as connection:
            assert connection.execute(
                "SELECT confirmed_damage, status FROM capture_framing_incident WHERE incident_id=?", (first_id,)
            ).fetchone() == (1, "unresolved")
            chunks = cast(
                list[tuple[bytes]],
                connection.execute(
                    "SELECT bytes FROM capture_observation_chunk WHERE source_id=? ORDER BY byte_offset", (first_id,)
                ).fetchall(),
            )
            assert b"".join(row[0] for row in chunks) == damaged
        assert attempt_records(store, first_id) == (_record(100),)
        assert session.writes == [command]
    finally:
        await _close_real_writers(runtime)
        await session.close()


@_async_test
async def test_repeated_corrupt_read_defers_to_session_retry_without_spinning(tmp_path: Path) -> None:
    runtime = _Runtime()
    store, reconciler = _make_reconciler(tmp_path, runtime, _options())
    current = RingInfo(100, 102, 100, 0, RECORD_SIZE)
    command = b"\x11" + (100).to_bytes(8, "big") + (2).to_bytes(4, "big")
    notifications = (_wire_begin(100, 2), b"\x03" + bytes([255]) * (2 * RECORD_SIZE), _wire_done(102))
    session = ScriptedRingSession(RingStatus(0, 0, 0, 1), (WriteStep(command, notifications),) * 2)

    async def info(_session: object) -> RingInfo:
        return current

    try:
        assert await reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile")) == (
            None,
            current,
        )
        with pytest.raises(FramingRecoveryDeferredError) as error:
            await reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile"))
        assert session_retry_outcome(error.value, connected=True) == "connected_interrupted"
        assert session.writes == [command, command]
        for proxy in runtime.proxies:
            source = attempt_source(store, proxy.attempt_id)
            assert source is not None and source.lifecycle == "blocked"
    finally:
        await _close_real_writers(runtime)
        await session.close()


@_async_test
async def test_restart_seals_only_with_persisted_successful_done(tmp_path: Path) -> None:
    def seed() -> tuple[StagingStore, AttemptDescriptor]:
        store = StagingStore(tmp_path / "spool", tmp_path / "captures")
        attempt = store.prepare_streaming_attempt(100, 2)
        try:
            attempt.prepare_leg(100, 2)
            attempt.record_read_begin(ReadBeginNotification(100, 2))
            attempt.accept_chunk(100, _record(100) + _record(101))
            assert attempt.finish_read(DoneNotification(0, 102), 2 * RECORD_SIZE)
        finally:
            attempt.close(durable=True)
        return store, store.pending_attempts()[0]

    store, descriptor = storage_call(seed)
    runtime = _Runtime()
    reconciler = BatchReconciler(store, _options(advance=False), runtime, _ignore_quarantine)
    reconciler.set_startup_state(descriptor, 102)
    current = RingInfo(100, 102, 100, 0, RECORD_SIZE)
    session = ScriptedRingSession(RingStatus(0, 0, 0, 1), ())

    async def info(_session: object) -> RingInfo:
        return current

    try:
        assert await reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile")) == (
            "collected",
            current,
        )
        assert session.writes == []
        assert attempt_records(store, descriptor.attempt_id) == (_record(100), _record(101))
    finally:
        await _close_real_writers(runtime)
        await session.close()


@_async_test
async def test_collect_only_adopts_seal_completed_before_ack_timeout(tmp_path: Path) -> None:
    runtime = _Runtime()
    store, reconciler = _make_reconciler(tmp_path, runtime, _options(advance=False))
    session = ScriptedRingSession(RingStatus(0, 0, 0, 1), _real_batch_steps())
    current = RingInfo(100, 102, 100, 0, RECORD_SIZE)

    async def info(_session: object) -> RingInfo:
        return current

    try:
        # Let seal persist typed SQL custody, then model a lost bounded ACK.
        runtime.seal_fault = CollectorTimeoutError("simulated lost seal acknowledgement")
        try:
            await reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile"))
        except CollectorTimeoutError:
            pass
        else:
            raise AssertionError("expected bounded seal acknowledgement timeout")
        runtime_writer = runtime.proxies[0]
        await reconciler.checkpoint_after_session()
        adopted = await runtime_writer.await_seal_result()
        assert isinstance(adopted, DurableSqliteSeal)
        result, seen = await reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile"))
        assert (result, seen) == ("collected", current)
        collected = reconciler.drained_result()
        assert isinstance(collected, CollectionResult)
        assert collected.advance_confirmed is False
        assert all(command[0] != 0x12 for command in session.writes)
        assert adopted.source_id == runtime_writer.attempt_id
        source = attempt_source(store, adopted.source_id)
        assert source is not None
        assert source.lifecycle == "sealed_waiting"
        assert source.committed_count == adopted.record_count == 2
        assert source.committed_sha256 == adopted.raw_sha256
        assert attempt_records(store, adopted.source_id) == (_record(100), _record(101))
        assert not store.capture_root.exists() or not tuple(store.capture_root.iterdir())
        assert not runtime_writer.thread.is_alive()
    finally:
        await _close_real_writers(runtime)
        await session.close()


@_async_test
async def test_fresh_info_regression_keeps_sealed_batch_without_advance(tmp_path: Path) -> None:
    runtime = _Runtime()
    store, reconciler = _make_reconciler(tmp_path, runtime, _options())
    session = ScriptedRingSession(RingStatus(0, 0, 0, 1), _real_batch_steps())
    current = RingInfo(100, 102, 100, 0, RECORD_SIZE)
    fresh = RingInfo(99, 102, 100, 0, RECORD_SIZE)
    calls = 0

    async def info(_session: object) -> RingInfo:
        nonlocal calls
        calls += 1
        return fresh

    try:
        with pytest.raises(CursorConsistencyError, match=r"fresh INFO before ADVANCE classified.*regressed"):
            await reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile"))
        assert all(command[0] != 0x12 for command in session.writes)
        assert calls == 1
        assert len(runtime.proxies) == 1
        source_id = runtime.proxies[0].attempt_id
        source = attempt_source(store, source_id)
        assert source is not None
        assert source.lifecycle == "sealed_waiting"
        assert source.committed_count == 2
        assert attempt_records(store, source_id) == (_record(100), _record(101))
        assert not store.capture_root.exists() or not tuple(store.capture_root.iterdir())
    finally:
        await _close_real_writers(runtime)
        await session.close()


@_async_test
async def test_fresh_info_cursor_ahead_does_not_claim_advance_confirmation(tmp_path: Path) -> None:
    runtime = _Runtime()
    _store, reconciler = _make_reconciler(tmp_path, runtime, _options())
    session = ScriptedRingSession(RingStatus(0, 0, 0, 1), _real_batch_steps())
    current = RingInfo(100, 102, 100, 0, RECORD_SIZE)
    fresh = RingInfo(103, 103, 100, 0, RECORD_SIZE)

    async def info(_session: object) -> RingInfo:
        return fresh

    try:
        disposition, seen = await reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile"))
        assert disposition is None
        assert seen == fresh
        result = reconciler.drained_result()
        assert isinstance(result, CollectionResult)
        assert result.advance_confirmed is False
        assert result.next_sequence == 102
        assert all(command[0] != 0x12 for command in session.writes)
        assert len(runtime.proxies) == 1
        assert not runtime.proxies[0].thread.is_alive()
    finally:
        await _close_real_writers(runtime)
        await session.close()


@_async_test
async def test_acknowledged_advance_with_old_cursor_repeats_without_reread(tmp_path: Path) -> None:
    runtime = _Runtime()
    _store, reconciler = _make_reconciler(tmp_path, runtime, _options())
    end = 102
    current = RingInfo(100, end, 100, 0, RECORD_SIZE)
    old_info = RingInfo(100, end, 100, 0, RECORD_SIZE)
    confirmed_info = RingInfo(end, end, 100, 0, RECORD_SIZE)
    info_values = iter((old_info, old_info, old_info, confirmed_info))

    async def info(_session: object) -> RingInfo:
        return next(info_values)

    session = ScriptedRingSession(
        RingStatus(0, 0, 0, 1),
        (
            _real_batch_steps()[0],
            WriteStep(b"\x12" + end.to_bytes(8, "big"), (b"\x01\x00",)),
            WriteStep(b"\x12" + end.to_bytes(8, "big"), (b"\x01\x00",)),
        ),
    )
    try:
        first = await reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile"))
        assert first == (None, old_info)
        assert reconciler.completed_batches == 0
        second = await reconciler.connected_step(session, old_info, info, SessionPhaseState("read/reconcile"))
        assert second == (None, confirmed_info)
        result = reconciler.drained_result()
        assert isinstance(result, CollectionResult)
        assert result.advance_confirmed is True
        assert sum(command[0] == 0x11 for command in session.writes) == 1
        assert sum(command[0] == 0x12 for command in session.writes) == 2
        assert len(runtime.proxies) == 1
        assert not runtime.proxies[0].thread.is_alive()
    finally:
        await _close_real_writers(runtime)
        await session.close()


@_async_test
async def test_connected_read_emits_second_nonterminal_progress_after_cadence(tmp_path: Path) -> None:
    runtime = _Runtime()
    events: list[ProgressEvent] = []
    config = replace(
        DEFAULT_CONFIG,
        transfer=replace(DEFAULT_CONFIG.transfer, progress_interval_seconds=0.02),
    )
    options = replace(
        _options(advance=False),
        policy=replace(_options(advance=False).policy, batch_records=3),
        config=config,
        progress=events.append,
    )
    _store, reconciler = _make_reconciler(tmp_path, runtime, options)
    current = RingInfo(100, 103, 100, 0, RECORD_SIZE)
    end = 103
    read = WriteStep(
        b"\x11" + (100).to_bytes(8, "big") + (3).to_bytes(4, "big"),
        (
            _wire_begin(100, 3),
            _wire_record(100),
            DelayedNotification(0.05, _wire_record(101)),
            DelayedNotification(0.05, _wire_record(102)),
            DelayedNotification(0.05, _wire_done(end)),
        ),
    )
    session = ScriptedRingSession(RingStatus(0, 0, 0, 1), (read,))

    async def info(_session: object) -> RingInfo:
        return current

    try:
        disposition, _ = await reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile"))
        assert disposition == "collected"
        assert len(events) >= 3
        nonterminal = [event for event in events if event.records_completed < event.records_total]
        assert [event.records_completed for event in nonterminal] == [1, 2]
        assert events[-1].records_completed == 3
        assert not runtime.proxies[0].thread.is_alive()
    finally:
        await _close_real_writers(runtime)
        await session.close()


@pytest.mark.parametrize("overshoot", [0.0, 0.01], ids=["exact-cadence", "past-cadence"])
@_async_test
async def test_progress_due_snapshot_precedes_competing_data(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, overshoot: float
) -> None:
    runtime = _Runtime()
    interval = 0.02
    events: list[ProgressEvent] = []
    first_reported = asyncio.Event()
    loop = asyncio.get_running_loop()
    original_time = loop.time
    fake_now = [original_time()]

    progress = _CadenceRecorder(events, first_reported, loop, original_time, fake_now, monkeypatch)

    options = replace(
        _options(advance=False),
        policy=replace(_options(advance=False).policy, batch_records=4),
        config=replace(DEFAULT_CONFIG, transfer=replace(DEFAULT_CONFIG.transfer, progress_interval_seconds=interval)),
        progress=progress,
    )
    _store, reconciler = _make_reconciler(tmp_path, runtime, options)

    class InterleavedSession:
        def __init__(self) -> None:
            self.writes: list[bytes] = []
            self.closed = False

        async def read_status(self) -> RingStatus:
            return RingStatus(0, 0, 0, 1)

        def notifications(self) -> AsyncIterator[bytes]:
            return self._notifications()

        async def write_control(self, payload: bytes) -> None:
            expected = b"\x11" + (100).to_bytes(8, "big") + (4).to_bytes(4, "big")
            assert payload == expected
            self.writes.append(payload)

        async def close(self) -> None:
            self.closed = True

        async def _notifications(self) -> AsyncIterator[bytes]:
            yield _wire_begin(100, 4)
            yield _wire_record(100)
            await first_reported.wait()
            fake_now[0] += interval + overshoot
            yield _wire_record(101)
            await asyncio.sleep(0)
            yield _wire_record(102)
            await asyncio.sleep(0)
            yield _wire_record(103)
            await asyncio.sleep(0)
            yield _wire_done(104)

    session = InterleavedSession()
    current = RingInfo(100, 104, 100, 0, RECORD_SIZE)

    async def info(_session: object) -> RingInfo:
        return current

    monkeypatch.setattr(loop, "time", lambda: fake_now[0])
    try:
        disposition, _ = await reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile"))
        assert disposition == "collected"
        assert [event.records_completed for event in events[:2]] == [1, 2]
        assert events[-1].records_completed == 4
        assert not runtime.proxies[0].thread.is_alive()
    finally:
        monkeypatch.setattr(loop, "time", original_time)
        await _close_real_writers(runtime)
        await session.close()


@_async_test
async def test_read_failure_preserves_transfer_error_while_progress_callback_is_pending(tmp_path: Path) -> None:
    runtime = _Runtime()
    callback_started = asyncio.Event()
    release_callback = asyncio.Event()

    async def hold_progress(_event: ProgressEvent) -> None:
        callback_started.set()
        await release_callback.wait()

    options = replace(_options(advance=False), progress=hold_progress)
    _store, reconciler = _make_reconciler(tmp_path, runtime, options)
    current = RingInfo(100, 102, 100, 0, RECORD_SIZE)
    session = ScriptedRingSession(
        RingStatus(0, 0, 0, 1),
        (
            WriteStep(
                b"\x11" + (100).to_bytes(8, "big") + (2).to_bytes(4, "big"),
                (_wire_begin(100, 2), _wire_record(100)),
            ),
        ),
    )

    async def info(_session: object) -> RingInfo:
        return current

    task = asyncio.create_task(reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile")))
    try:
        await asyncio.wait_for(callback_started.wait(), timeout=5)
        session.emit(b"\xff")
        with pytest.raises(TransferInterruptedError) as caught:
            await task
        error = caught.value
        assert isinstance(error.__cause__, RingTransferError)
        assert str(error.__cause__) == "unexpected notification during READ"
        assert error.received_records == 1
    finally:
        release_callback.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await _close_real_writers(runtime)
        await session.close()


@pytest.mark.parametrize(
    ("primary_kind", "close_error", "expected_kind"),
    [
        ("ordinary", WriterError("recognized close failure"), "primary"),
        ("writer", WriterError("recognized close failure"), "cause"),
        ("ordinary", RuntimeError("unexpected close failure"), "close"),
        ("ordinary", WriterFailedError("recognized writer-failed close"), "primary"),
    ],
)
@_async_test
async def test_admission_error_precedence_closes_real_writer(
    tmp_path: Path, primary_kind: str, close_error: BaseException, expected_kind: str
) -> None:
    runtime = _Runtime()
    cause = StagingError("writer target failed")
    ordinary_primary = CursorConsistencyError("prepare rejected by test boundary")
    runtime.start_fault = WriterFailedError("writer target failed") if primary_kind == "writer" else ordinary_primary
    runtime.failure_fault = cause if primary_kind == "writer" else None
    runtime.close_fault = close_error
    _store, reconciler = _make_reconciler(tmp_path, runtime, _options())
    current = RingInfo(100, 102, 100, 0, RECORD_SIZE)
    session = ScriptedRingSession(RingStatus(0, 0, 0, 1))

    async def info(_session: object) -> RingInfo:
        return current

    try:
        try:
            await reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile"))
        except (RuntimeError, TimeoutError) as error:
            if expected_kind == "primary":
                assert error is ordinary_primary
            elif expected_kind == "cause":
                assert error is cause
            else:
                assert error is close_error
        else:
            raise AssertionError("expected admission failure")
        assert len(runtime.proxies) == 1
        assert not runtime.proxies[0].thread.is_alive()
    finally:
        await _close_real_writers(runtime)
        await session.close()


async def _admit_partial_and_cancel(
    reconciler: BatchReconciler,
    runtime: _Runtime,
    *,
    expected_interrupt_error: BaseException | None = None,
) -> ScriptedRingSession:
    read = WriteStep(
        b"\x11" + (100).to_bytes(8, "big") + (2).to_bytes(4, "big"),
        (_wire_begin(100, 2), _wire_record(100)),
    )
    session = ScriptedRingSession(RingStatus(0, 0, 0, 1), (read, WriteStep(b"\x13")))
    current = RingInfo(100, 102, 100, 0, RECORD_SIZE)

    async def info(_session: object) -> RingInfo:
        return current

    task = asyncio.create_task(reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile")))
    try:
        async with asyncio.timeout(5):
            while not runtime.proxies or runtime.proxies[0].progress.submitted == 0:
                if task.done():
                    await task
                    raise AssertionError("connected collection completed before writer submission")
                await asyncio.sleep(0)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            return session
        except BaseException as error:
            if error is expected_interrupt_error:
                return session
            raise
        raise AssertionError("connected collection should remain active until cancelled")
    except BaseException:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await _close_real_writers(runtime)
        await session.close()
        raise


async def _disconnect_recovery_before_begin(reconciler: BatchReconciler, start: int = 100) -> ScriptedRingSession:
    current = RingInfo(100, 102, 100, 0, RECORD_SIZE)
    session = ScriptedRingSession(
        RingStatus(0, 0, 0, 1),
        (
            WriteStep(b"\x11" + start.to_bytes(8, "big") + (102 - start).to_bytes(4, "big")),
            WriteStep(b"\x13"),
        ),
    )

    async def info(_session: object) -> RingInfo:
        return current

    if start == 100:
        assert await reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile")) == (
            None,
            current,
        )
    task = asyncio.create_task(reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile")))
    try:
        async with asyncio.timeout(5):
            while not session.writes:
                if task.done():
                    await task
                    raise AssertionError("recovery READ was never issued")
                await asyncio.sleep(0)
        session.disconnect()
        with pytest.raises(TransferInterruptedError):
            await task
        return session
    except BaseException:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await session.close()
        raise


@_async_test
async def test_fresh_recovery_prefix_closes_after_prebegin_disconnect(tmp_path: Path) -> None:
    store, source, records = _seed_partial(tmp_path / "spool", tmp_path / "captures")
    descriptor = store.pending_attempts()[0]
    runtime = _Runtime()
    reconciler = BatchReconciler(store, _options(), runtime, _ignore_quarantine)
    reconciler.set_startup_state(descriptor, 101)
    session = await _disconnect_recovery_before_begin(reconciler, 101)
    try:
        proxy = runtime.proxies[0]
        assert proxy.progress.submitted == 0
        await reconciler.checkpoint_after_session()
        await reconciler.close_visit("absence")
        assert proxy.checkpoint_calls == 0
        assert not proxy.thread.is_alive()
        updated = attempt_source(store, source.source_id)
        assert updated is not None and updated.lifecycle == "sealed_waiting"
        assert attempt_records(store, source.source_id) == records
        assert closure_rows(store) == [{"next_sequence": 101, "reason": "absence"}]
        await reconciler.close_visit("absence")
        assert closure_rows(store) == [{"next_sequence": 101, "reason": "absence"}]
    finally:
        await _close_real_writers(runtime)
        await session.close()


@_async_test
async def test_interrupted_prefix_survives_retry_disconnect_before_begin(tmp_path: Path) -> None:
    runtime = _Runtime()
    store, reconciler = _make_reconciler(tmp_path, runtime, _options())
    first = await _admit_partial_and_cancel(reconciler, runtime)
    proxy = runtime.proxies[0]
    await reconciler.checkpoint_after_session()
    second: ScriptedRingSession | None = None
    try:
        second = await _disconnect_recovery_before_begin(reconciler)
        assert proxy.progress.submitted == RECORD_SIZE
        await reconciler.checkpoint_after_session()
        await reconciler.close_visit("recovery_exhausted")
        assert proxy.checkpoint_calls == 0
        source = attempt_source(store, proxy.attempt_id)
        assert source is not None and source.lifecycle == "blocked"
        assert attempt_records(store, proxy.attempt_id) == (_record(100),)
        assert closure_rows(store) == []
    finally:
        await _close_real_writers(runtime)
        await first.close()
        if second is not None:
            await second.close()


@_async_test
async def test_advanced_head_quarantines_interrupted_bytes_without_exact_loss(tmp_path: Path) -> None:
    runtime = _Runtime()
    store, reconciler = _make_reconciler(tmp_path, runtime, _options())
    first = await _admit_partial_and_cancel(reconciler, runtime)
    await reconciler.checkpoint_after_session()
    source_id = runtime.proxies[0].attempt_id
    current = RingInfo(101, 102, 100, 0, RECORD_SIZE)
    session = ScriptedRingSession(RingStatus(0, 0, 0, 1), ())

    async def info(_session: object) -> RingInfo:
        return current

    try:
        assert await reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile")) == (
            None,
            current,
        )
        source = attempt_source(store, source_id)
        assert source is not None and source.lifecycle == "blocked"
        assert session.writes == []
        assert await asyncio.to_thread(read_confirmed_losses, store.state_db, allow_missing=True) == ()
        with closing(sqlite3.connect(store.state_db.path)) as connection:
            assert connection.execute(
                "SELECT status, settlement_reason FROM capture_framing_incident WHERE incident_id=?", (source_id,)
            ).fetchone() == ("settled", "device_head_passed_unresolved_frontier")
        assert attempt_records(store, source_id) == (_record(100),)
    finally:
        await _close_real_writers(runtime)
        await first.close()
        await session.close()


@_async_test
async def test_interrupted_retry_keeps_divergent_bytes_in_separate_sources(tmp_path: Path) -> None:
    runtime = _Runtime()
    store, reconciler = _make_reconciler(tmp_path, runtime, _options(advance=False))
    first = await _admit_partial_and_cancel(reconciler, runtime)
    await reconciler.checkpoint_after_session()
    first_id = runtime.proxies[0].attempt_id
    current = RingInfo(100, 102, 100, 0, RECORD_SIZE)
    command = b"\x11" + (100).to_bytes(8, "big") + (2).to_bytes(4, "big")
    session = ScriptedRingSession(
        RingStatus(0, 0, 0, 1),
        (WriteStep(command, (_wire_begin(100, 2), _wire_record(110), _wire_record(111), _wire_done(102))),),
    )

    async def info(_session: object) -> RingInfo:
        return current

    try:
        assert await reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile")) == (
            None,
            current,
        )
        assert session.writes == []
        assert await reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile")) == (
            "collected",
            current,
        )
        second_id = runtime.proxies[1].attempt_id
        assert first_id != second_id
        assert attempt_records(store, second_id) == (_record(110), _record(111))
        assert attempt_records(store, first_id) == (_record(100),)
    finally:
        await _close_real_writers(runtime)
        await first.close()
        await session.close()


@_async_test
async def test_finalize_uses_settled_prefix_after_prebegin_retry_disconnect(tmp_path: Path) -> None:
    runtime = _Runtime()
    store, reconciler = _make_reconciler(tmp_path, runtime, _options())
    first = await _admit_partial_and_cancel(reconciler, runtime)
    proxy = runtime.proxies[0]
    await reconciler.checkpoint_after_session()
    second: ScriptedRingSession | None = None
    try:
        second = await _disconnect_recovery_before_begin(reconciler)
        result = await reconciler.finalize_active()
        assert result.checkpoint_error is None
        assert result.close_error is None
        assert result.preserved_source_id == runtime.proxies[1].attempt_id
        assert proxy.checkpoint_calls == 0
        assert not proxy.thread.is_alive()
        assert attempt_records(store, proxy.attempt_id) == (_record(100),)
    finally:
        await _close_real_writers(runtime)
        await first.close()
        if second is not None:
            await second.close()


@_async_test
async def test_queued_read_begin_invalidates_old_prefix_before_new_data(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store, source, _records = _seed_partial(tmp_path / "spool", tmp_path / "captures")
    entered = Event()
    release = Event()
    original = StagingWriter.read_begin

    def held_begin(writer: StagingWriter, notice: ReadBeginNotification) -> None:
        entered.set()
        assert release.wait(5)
        original(writer, notice)

    monkeypatch.setattr(StagingWriter, "read_begin", held_begin)
    runtime = OpportunisticRuntime()
    writer = runtime.make_batch_writer(
        store,
        100,
        2,
        source_start=101,
        source=memoryview(bytearray(_record(101))),
        config=DEFAULT_CONFIG.writer,
    )
    try:
        await writer.start()
        await writer.prepare_leg(101, 1)
        assert writer.settled_prefix is not None
        assert writer.settled_prefix.next_sequence == 101
        begin = cast(asyncio.Future[object], writer.submit_read_begin(ReadBeginNotification(101, 1)))
        assert await asyncio.to_thread(entered.wait, 5)
        assert writer.settled_prefix is None
        release.set()
        await begin
        assert writer.publish(RECORD_SIZE)
        await writer.barrier()
        assert await writer.finish_read(DoneNotification(0, 102))
        await writer.seal(DoneNotification(0, 102))
    finally:
        release.set()
        await writer.close()
    updated = attempt_source(store, source.source_id)
    assert updated is not None and updated.lifecycle == "sealed_waiting"
    assert attempt_records(store, source.source_id) == (_record(100), _record(101))


@_async_test
@pytest.mark.parametrize("reason", ["absence", "recovery_exhausted", "restart_interrupted"])
async def test_close_visit_after_interrupted_leg_publishes_ack_without_second_checkpoint(
    tmp_path: Path, reason: str
) -> None:
    runtime = _Runtime()
    store, reconciler = _make_reconciler(tmp_path, runtime, _options())
    session = await _admit_partial_and_cancel(reconciler, runtime)
    proxy = runtime.proxies[0]
    try:
        interrupted = proxy.settled_prefix
        assert interrupted is not None
        assert interrupted.record_count == 0
        assert interrupted.has_unconfirmed

        await reconciler.close_visit(reason)

        assert proxy.checkpoint_calls == 0
        assert not proxy.thread.is_alive()
        assert reconciler._state.batch is None
        source = attempt_source(store, proxy.attempt_id)
        assert source is not None
        assert source.lifecycle == "interrupted"
        assert source.committed_count == 1
        assert attempt_records(store, proxy.attempt_id) == (_record(100),)
        assert closure_rows(store) == []
        await reconciler.close_visit(reason)
        assert closure_rows(store) == []
    finally:
        await asyncio.gather(*(item.writer.close() for item in runtime.proxies), return_exceptions=True)
        assert all(not item.thread.is_alive() for item in runtime.proxies)
        await session.close()


@_async_test
async def test_close_visit_does_not_publish_interrupted_prefix_after_fatal_writer_failure(tmp_path: Path) -> None:
    runtime = _Runtime()
    store, reconciler = _make_reconciler(tmp_path, runtime, _options())
    session = await _admit_partial_and_cancel(reconciler, runtime)
    proxy = runtime.proxies[0]
    fatal = FatalInternalAudioStorageError("canonical audio database is corrupt", sqlite_errorcode=11)
    proxy.failure_fault = fatal
    try:
        assert proxy.settled_prefix is not None
        with pytest.raises(FatalInternalAudioStorageError) as raised:
            await reconciler.close_visit("absence")
        assert raised.value is fatal
        assert closure_rows(store) == []
        source = attempt_source(store, proxy.attempt_id)
        assert source is not None
        assert source.lifecycle == "interrupted"
        assert attempt_records(store, proxy.attempt_id) == (_record(100),)
    finally:
        await _close_real_writers(runtime)
        await session.close()


@_async_test
async def test_checkpoint_after_interrupted_leg_adopts_ack_without_second_checkpoint(tmp_path: Path) -> None:
    runtime = _Runtime()
    _store, reconciler = _make_reconciler(tmp_path, runtime, _options())
    session = await _admit_partial_and_cancel(reconciler, runtime)
    proxy = runtime.proxies[0]
    try:
        interrupted = proxy.settled_prefix
        assert interrupted is not None
        assert interrupted.record_count == 0
        assert interrupted.has_unconfirmed
        assert proxy.checkpoint_calls == 0

        await reconciler.checkpoint_after_session()

        assert proxy.checkpoint_calls == 0
        assert reconciler.pending_durable_next == interrupted.next_sequence
        assert reconciler.durable_progress() == 0
    finally:
        await _close_real_writers(runtime)
        await session.close()


@pytest.mark.parametrize("late_fault", [None, OSError("late seal lookup failed")], ids=["no-seal", "late-error"])
@_async_test
async def test_finalize_retains_first_checkpoint_error_when_late_seal_is_absent(
    tmp_path: Path, late_fault: BaseException | None
) -> None:
    runtime = _Runtime()
    first = OSError("checkpoint failed")
    runtime.checkpoint_fault = first
    interrupt_error = WriterError("interruption acknowledgement failed")
    runtime.interrupt_fault = interrupt_error
    runtime.late_seal_fault = late_fault
    _store, reconciler = _make_reconciler(tmp_path, runtime, _options())
    session = await _admit_partial_and_cancel(reconciler, runtime, expected_interrupt_error=interrupt_error)
    source_id = runtime.proxies[0].attempt_id
    try:
        result = await reconciler.finalize_active()
        assert result.checkpoint_error is first
        assert result.close_error is None
        assert result.preserved_kind == "internal audio source"
        assert result.preserved_source_id == source_id
        assert not runtime.proxies[0].thread.is_alive()
    finally:
        await _close_real_writers(runtime)
        await session.close()


@pytest.mark.parametrize(
    "late_error",
    [
        pytest.param(StagingError("late staging failure"), id="staging-only"),
        pytest.param(OSError("late storage failure"), id="storage"),
        pytest.param(WriterError("late writer failure"), id="writer-only"),
    ],
)
@_async_test
async def test_finalize_adopts_recognized_late_error_after_close(tmp_path: Path, late_error: BaseException) -> None:
    runtime = _Runtime()
    runtime.late_seal_fault = late_error
    _store, reconciler = _make_reconciler(tmp_path, runtime, _options())
    session = await _admit_partial_and_cancel(reconciler, runtime)
    source_id = runtime.proxies[0].attempt_id
    try:
        result = await reconciler.finalize_active()
        assert result.checkpoint_error is late_error
        assert result.close_error is None
        assert result.preserved_kind == "internal audio source"
        assert result.preserved_source_id == source_id
        assert not runtime.proxies[0].thread.is_alive()
    finally:
        await _close_real_writers(runtime)
        await session.close()


@_async_test
async def test_finalize_adopts_late_collector_timeout_after_close(tmp_path: Path) -> None:
    runtime = _Runtime()
    late = CollectorTimeoutError("late bounded seal lookup timed out")
    runtime.late_seal_fault = late
    _store, reconciler = _make_reconciler(tmp_path, runtime, _options())
    session = await _admit_partial_and_cancel(reconciler, runtime)
    source_id = runtime.proxies[0].attempt_id
    try:
        result = await reconciler.finalize_active()
        assert result.checkpoint_error is late
        assert result.close_error is None
        assert result.preserved_kind == "internal audio source"
        assert result.preserved_source_id == source_id
        assert not runtime.proxies[0].thread.is_alive()
    finally:
        await _close_real_writers(runtime)
        await session.close()


@_async_test
async def test_finalize_propagates_unexpected_late_error_after_releasing_writer(tmp_path: Path) -> None:
    runtime = _Runtime()
    unexpected = RuntimeError("unexpected late seal result error")
    runtime.late_seal_fault = unexpected
    _store, reconciler = _make_reconciler(tmp_path, runtime, _options())
    session = await _admit_partial_and_cancel(reconciler, runtime)
    try:
        try:
            await reconciler.finalize_active()
        except RuntimeError as error:
            assert error is unexpected
        else:
            raise AssertionError("unexpected late error should propagate")
        assert not runtime.proxies[0].thread.is_alive()
    finally:
        await _close_real_writers(runtime)
        await session.close()


@_async_test
async def test_finalize_does_not_checkpoint_empty_positive_admission(tmp_path: Path) -> None:
    runtime = _Runtime()
    store, reconciler = _make_reconciler(tmp_path, runtime, _options())
    current = RingInfo(100, 102, 100, 0, RECORD_SIZE)
    session = ScriptedRingSession(
        RingStatus(0, 0, 0, 1),
        (
            WriteStep(b"\x11" + (100).to_bytes(8, "big") + (2).to_bytes(4, "big"), (_wire_begin(100, 2),)),
            WriteStep(b"\x13"),
        ),
    )

    async def info(_session: object) -> RingInfo:
        return current

    task = asyncio.create_task(reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile")))
    try:
        async with asyncio.timeout(5):
            while not runtime.proxies or not runtime.proxies[0].read_begin_complete.is_set():
                await asyncio.sleep(0)
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
        result = await reconciler.finalize_active()
        proxy = runtime.proxies[0]
        assert result.checkpoint_error is None
        assert result.close_error is None
        assert proxy.checkpoint_calls == 0
        assert proxy.seal_result_calls == 2
        assert closure_payload(store) is None
    finally:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await _close_real_writers(runtime)
        await session.close()


@_async_test
async def test_finalize_does_not_adopt_seal_after_writer_already_stopped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime = _Runtime()
    runtime.late_seal_fault = RuntimeError("must not adopt after writer already stopped")
    _store, reconciler = _make_reconciler(tmp_path, runtime, _options())
    session = await _admit_partial_and_cancel(reconciler, runtime)
    proxy = runtime.proxies[0]
    is_alive = proxy.thread.is_alive
    monkeypatch.setattr(proxy.thread, "is_alive", lambda: False)
    try:
        result = await reconciler.finalize_active()

        assert result.close_error is None
        assert result.checkpoint_error is None
        assert proxy.seal_result_calls == 1
    finally:
        monkeypatch.setattr(proxy.thread, "is_alive", is_alive)
        await _close_real_writers(runtime)
        await session.close()


@_async_test
async def test_finalize_sealed_batch_skips_checkpoint_and_second_seal_adoption(tmp_path: Path) -> None:
    runtime = _Runtime()
    close_error = OSError("close failed after seal")
    runtime.seal_fault = CollectorTimeoutError("lost seal acknowledgement")
    runtime.close_fault = close_error
    runtime.late_seal_fault = RuntimeError("must not adopt after failed close")
    _store, reconciler = _make_reconciler(tmp_path, runtime, _options())
    current = RingInfo(100, 102, 100, 0, RECORD_SIZE)
    session = ScriptedRingSession(RingStatus(0, 0, 0, 1), _real_batch_steps())

    async def info(_session: object) -> RingInfo:
        return current

    try:
        with pytest.raises(CollectorTimeoutError):
            await reconciler.connected_step(session, current, info, SessionPhaseState("read/reconcile"))
        await reconciler.checkpoint_after_session()
        proxy = runtime.proxies[0]
        source_id = proxy.attempt_id
        checkpoint_calls = proxy.checkpoint_calls
        result = await reconciler.finalize_active()
        assert result.checkpoint_error is None
        assert result.close_error is close_error
        assert result.preserved_kind == "internal audio source"
        assert result.preserved_source_id == source_id
        assert proxy.checkpoint_calls == checkpoint_calls
        assert proxy.seal_result_calls == 1
        assert not proxy.thread.is_alive()
    finally:
        await _close_real_writers(runtime)
        await session.close()


@pytest.mark.parametrize(
    "close_error",
    [OSError("close failed"), WriterError("writer close failed")],
    ids=["oserror", "writer"],
)
@_async_test
async def test_failed_close_does_not_adopt_seal_again(tmp_path: Path, close_error: BaseException) -> None:
    runtime = _Runtime()
    checkpoint_error = OSError("checkpoint failed")
    runtime.checkpoint_fault = checkpoint_error
    interrupt_error = WriterError("interruption acknowledgement failed")
    runtime.interrupt_fault = interrupt_error
    runtime.close_fault = close_error
    runtime.late_seal_fault = RuntimeError("late adoption is forbidden after failed close")
    _store, reconciler = _make_reconciler(tmp_path, runtime, _options())
    session = await _admit_partial_and_cancel(reconciler, runtime, expected_interrupt_error=interrupt_error)
    source_id = runtime.proxies[0].attempt_id
    try:
        result = await reconciler.finalize_active()
        proxy = runtime.proxies[0]
        assert result.checkpoint_error is checkpoint_error
        assert result.close_error is close_error
        assert result.preserved_kind == "internal audio source"
        assert result.preserved_source_id == source_id
        assert proxy.seal_result_calls == 1
        assert not proxy.thread.is_alive()
    finally:
        await _close_real_writers(runtime)
        await session.close()


@_async_test
async def test_checkpoint_after_session_propagates_writer_error_without_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime = _Runtime()
    interrupt_error = WriterError("interruption acknowledgement failed")
    runtime.interrupt_fault = interrupt_error
    timeout = 1.0
    sleep_calls: list[float] = []

    async def forbidden_sleep(delay: float) -> None:
        sleep_calls.append(delay)
        raise AssertionError("checkpoint retried after its exact deadline")

    options = replace(_options(), timeouts=TransferTimeouts(1, timeout), sleep=forbidden_sleep)
    _store, reconciler = _make_reconciler(tmp_path, runtime, options)
    session = await _admit_partial_and_cancel(reconciler, runtime, expected_interrupt_error=interrupt_error)
    loop = asyncio.get_running_loop()
    original_time = loop.time
    fake_now = [original_time()]
    proxy = runtime.proxies[0]
    not_ready = WriterError("READ_BEGIN not ready")
    proxy.checkpoint_fault = not_ready
    proxy.checkpoint_hook = lambda: fake_now.__setitem__(0, fake_now[0] + timeout)
    monkeypatch.setattr(loop, "time", lambda: fake_now[0])
    try:
        with pytest.raises(WriterError) as caught:
            await reconciler.checkpoint_after_session()
        assert caught.value is not_ready
        assert sleep_calls == []
        assert proxy.checkpoint_calls == 1
        assert proxy.thread.is_alive()
    finally:
        monkeypatch.setattr(loop, "time", original_time)
        await _close_real_writers(runtime)
        await session.close()


@_async_test
async def test_finalize_propagates_checkpoint_error_without_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime = _Runtime()
    interrupt_error = WriterError("interruption acknowledgement failed")
    runtime.interrupt_fault = interrupt_error
    timeout = 1.0
    sleep_calls: list[float] = []

    async def forbidden_sleep(delay: float) -> None:
        sleep_calls.append(delay)
        raise AssertionError("final checkpoint retried after its exact deadline")

    options = replace(_options(), timeouts=TransferTimeouts(1, timeout), sleep=forbidden_sleep)
    _store, reconciler = _make_reconciler(tmp_path, runtime, options)
    session = await _admit_partial_and_cancel(reconciler, runtime, expected_interrupt_error=interrupt_error)
    loop = asyncio.get_running_loop()
    original_time = loop.time
    fake_now = [original_time()]
    proxy = runtime.proxies[0]
    not_ready = WriterError("READ_BEGIN not ready")
    proxy.checkpoint_fault = not_ready
    proxy.checkpoint_hook = lambda: fake_now.__setitem__(0, fake_now[0] + timeout)
    proxy.restore_clock = lambda: monkeypatch.setattr(loop, "time", original_time)
    monkeypatch.setattr(loop, "time", lambda: fake_now[0])
    try:
        result = await reconciler.finalize_active()
        assert result.checkpoint_error is not_ready
        assert result.close_error is None
        assert sleep_calls == []
        assert not proxy.thread.is_alive()
    finally:
        monkeypatch.setattr(loop, "time", original_time)
        await _close_real_writers(runtime)
        await session.close()


def test_classify_advance_cursor_returns_cursor_action_directly() -> None:
    assert classify_advance_cursor(RingInfo(10, 12, 100, 0, RECORD_SIZE), 10, 12) is CursorAction.REPEAT
    assert classify_advance_cursor(RingInfo(12, 12, 100, 0, RECORD_SIZE), 10, 12) is CursorAction.CONFIRMED
    assert classify_advance_cursor(RingInfo(13, 13, 100, 0, RECORD_SIZE), 10, 12) is CursorAction.AHEAD
    assert classify_advance_cursor(RingInfo(9, 12, 100, 0, RECORD_SIZE), 10, 12) is CursorAction.REGRESSED
    assert classify_advance_cursor(RingInfo(10, 11, 100, 0, RECORD_SIZE), 10, 12) is CursorAction.EXPIRED
    with pytest.raises(ConcurrentAdvanceError):
        classify_advance_cursor(RingInfo(13, 12, 100, 0, RECORD_SIZE), 10, 12)

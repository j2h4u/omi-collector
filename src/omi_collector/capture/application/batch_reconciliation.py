"""Batch reconciliation and active-batch finalization for opportunistic capture.

The reconciler owns one active batch state machine: durable checkpoints,
cursor reconciliation, explicit ADVANCE confirmation, progress reporting, and
active writer finalization. The coordinator supplies runtime ports and a
narrow discontinuity quarantine callback.
"""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Never

from ..domain.ring_protocol import RECORD_SIZE, DoneNotification, RingInfo
from ..domain.transfer_arena import TransferArena
from . import batch_machine, collector
from .owned_work import invoke_owned, joined_to_thread
from .ports import (
    AttemptDescriptorShape,
    BatchWriterPort,
    CaptureRuntimePort,
    DurablePrefixShape,
    DurableSealShape,
    SealResultShape,
    StagingPort,
)
from .quality_metrics import SequenceLossMetric, SessionQuality, utc_timestamp
from .ring_transport import RingSession
from .session_policy import (
    InfoReader,
    OpportunisticOptions,
    OpportunisticSyncError,
    RetryPolicy,
    SessionPhaseState,
)
from .session_reporting import bounded as _bounded
from .session_reporting import report_activity as _report_activity
from .session_reporting import report_finalization_error as _report_finalization_error
from .stop_intent import StopIntent
from .storage_fault import FatalInternalAudioStorageError, TransientInternalAudioStorageError


class CursorConsistencyError(OpportunisticSyncError):
    """The device cursor is inconsistent with the active transfer."""


class CursorRegressionError(OpportunisticSyncError):
    """The device cursor regressed before an active batch start."""


class BatchUnavailableError(OpportunisticSyncError):
    """The device no longer exposes the complete active batch."""


class ConcurrentAdvanceError(OpportunisticSyncError):
    """Another actor advanced beyond a locally sealed batch."""


@dataclass(slots=True)
class _Batch:
    info: RingInfo | None
    start: int
    end: int
    arena: TransferArena
    writer: BatchWriterPort
    durable: DurablePrefixShape | None = None
    seal: SealResultShape | DurableSealShape | None = None
    done_notice: DoneNotification | None = None

    @property
    def count(self) -> int:
        return self.end - self.start


class _ReconcileRestart:
    """A preserved attempt requires a fresh INFO before collection resumes."""


class _ReadIncident:
    """A terminal READ was preserved but cannot establish its requested range."""

    def __init__(self, *, failed_read: bool) -> None:
        self.failed_read = failed_read


@dataclass(frozen=True, slots=True)
class _PrefixPublished:
    """A durable prefix was published before collection continues at the cursor."""

    seal: SealResultShape | DurableSealShape | None


@dataclass(slots=True)
class _State:
    batch: _Batch | None = None
    last_result: collector.CollectResult | None = None
    completed_batches: int = 0
    pending_descriptor: AttemptDescriptorShape | None = None
    pending_durable_next: int | None = None
    visit_frontier: int | None = None
    incident_head: int | None = None


@dataclass(frozen=True, slots=True)
class _Run:
    staging: StagingPort
    options: OpportunisticOptions
    runtime: CaptureRuntimePort
    quarantine_attempt: Callable[[str], Awaitable[None]]


@dataclass(frozen=True, slots=True)
class FinalizationResult:
    """Independent writer teardown outcomes and any preserved active evidence."""

    checkpoint_error: BaseException | None
    close_error: BaseException | None
    # A path is meaningful only for an immutable public ready bundle.  An
    # interrupted SQL-backed source is identified by its durable source ID.
    preserved_path: Path | None = None
    preserved_source_id: str | None = None
    preserved_kind: str | None = None


class BatchReconciler:
    """Own one active batch and its durable cursor reconciliation state."""

    def __init__(
        self,
        staging: StagingPort,
        options: OpportunisticOptions,
        runtime: CaptureRuntimePort,
        quarantine_attempt: Callable[[str], Awaitable[None]],
    ) -> None:
        self._run = _Run(staging, options, runtime, quarantine_attempt)
        self._state = _State()

    @property
    def pending_descriptor(self) -> AttemptDescriptorShape | None:
        return self._state.pending_descriptor

    @property
    def pending_durable_next(self) -> int | None:
        return self._state.pending_durable_next

    @property
    def completed_batches(self) -> int:
        return self._state.completed_batches

    def durable_progress(self) -> int:
        """Return the highest authenticated frontier retained for this visit."""
        values = [self._state.visit_frontier or 0]
        pending = self._state.pending_descriptor
        if (
            pending is not None
            and self._state.pending_durable_next is not None
            and self._state.pending_durable_next > pending.start_sequence
        ):
            values.append(self._state.pending_durable_next)
        if (
            self._state.batch is not None
            and self._state.batch.durable is not None
            and self._state.batch.durable.record_count
        ):
            values.append(self._state.batch.durable.next_sequence)
        return max(values)

    def set_startup_state(self, pending: AttemptDescriptorShape | None, durable_next: int | None) -> None:
        self._state.pending_descriptor = pending
        self._state.pending_durable_next = durable_next
        if pending is not None and durable_next is not None and durable_next > pending.start_sequence:
            self._state.visit_frontier = max(self._state.visit_frontier or durable_next, durable_next)

    async def close_visit(
        self,
        reason: str,
        drain_cursor: int | None = None,
        *,
        verified_drain: tuple[RingInfo, str] | None = None,
        notify_drain: bool = True,
    ) -> None:
        """Close the physical visit and enqueue its durable publication frontier."""
        if reason == "drained":
            if type(drain_cursor) is not int or drain_cursor < 0:
                raise RuntimeError("drained visit lacks its confirmed cursor")
        elif drain_cursor is not None:
            raise RuntimeError("nondrained visit carries a confirmed cursor")
        self._state.incident_head = None
        batch = self._state.batch
        if batch is None:
            # Startup recovery may have found a published prefix marker or an
            # authenticated draft without a live writer.  The storage adapter
            # terminalizes it before appending its closure, under one lease.
            await joined_to_thread(
                self._run.staging.close_pending_prefix,
                reason,
                include_unpublished=reason != "restart_interrupted",
                drain_cursor=drain_cursor,
                verified_drain=verified_drain,
                completed_at=utc_timestamp(await joined_to_thread(self._run.options.host_time))
                if verified_drain is not None and notify_drain
                else None,
            )
            await joined_to_thread(
                self._run.staging.close_orphaned_drafts,
                reason,
                drain_cursor=drain_cursor,
                verified_drain=verified_drain,
                completed_at=utc_timestamp(await joined_to_thread(self._run.options.host_time))
                if verified_drain is not None and notify_drain
                else None,
            )
            self._state.pending_descriptor = None
            self._state.pending_durable_next = None
            self._state.visit_frontier = None
            return
        if batch.seal is None:
            await _publish_closing_prefix(self._state, batch)
        elif batch.seal is not None and batch.count:
            self._state.visit_frontier = max(self._state.visit_frontier or batch.end, batch.end)
        await batch.writer.close()
        self._state.batch = None
        self._state.pending_descriptor = None
        self._state.pending_durable_next = None
        frontier = self._state.visit_frontier
        if frontier is None:
            return
        if reason == "drained" and drain_cursor is not None and drain_cursor < frontier:
            raise RuntimeError("confirmed drain cursor does not cover the live batch frontier")
        await joined_to_thread(
            self._run.staging.append_ready_closure,
            frontier,
            reason,
            verified_drain=verified_drain,
            completed_at=utc_timestamp(await joined_to_thread(self._run.options.host_time))
            if verified_drain is not None and notify_drain
            else None,
        )
        self._state.visit_frontier = None

    async def connected_step(
        self,
        session: RingSession,
        current: RingInfo | None,
        info: InfoReader,
        phase: SessionPhaseState,
    ) -> tuple[str | None, RingInfo | None]:
        return await _run_connected_step(
            _CoordinatorContext(self._run, self._state), session, current, info=info, phase=phase
        )

    async def checkpoint_after_session(self) -> None:
        await _checkpoint_after_session(self._state, self._run)

    async def finalize_active(self) -> FinalizationResult:
        batch = self._state.batch
        if batch is None:
            return FinalizationResult(None, None)
        # Closing the writer deliberately makes its target identity
        # inaccessible. Retain it first so teardown cannot mask the cause.
        attempt_id = batch.writer.attempt_id
        try:
            checkpoint_error, close_error = await _finalize_batch(batch, self._run.options, self._run.runtime)
        finally:
            if isinstance(batch.writer.failure, (FatalInternalAudioStorageError, TransientInternalAudioStorageError)):
                raise batch.writer.failure
        preserved_path = batch.seal.bundle_path if isinstance(batch.seal, SealResultShape) else None
        preserved_source_id = None if preserved_path is not None else attempt_id
        preserved_kind = "sealed bundle" if preserved_path is not None else "internal audio source"
        return FinalizationResult(checkpoint_error, close_error, preserved_path, preserved_source_id, preserved_kind)

    def drained_result(self) -> collector.CollectResult:
        return _drained_result(self._state)


@dataclass(frozen=True, slots=True)
class _CoordinatorContext:
    run: _Run
    state: _State


def _retain_durable_frontier(state: _State, prefix: DurablePrefixShape) -> None:
    """Retain only a frontier backed by at least one authenticated record."""
    if prefix.record_count:
        state.visit_frontier = max(state.visit_frontier or prefix.next_sequence, prefix.next_sequence)


async def _publish_closing_prefix(state: _State, batch: _Batch) -> None:
    durable = _adopt_settled_prefix(batch)
    if durable is None and batch.writer.progress.submitted:
        durable = await _checkpoint_batch(batch)
    if durable is None:
        return
    state.pending_durable_next = durable.next_sequence
    _retain_durable_frontier(state, durable)
    if durable.record_count:
        await batch.writer.publish_prefix()


async def _checkpoint_after_session(state: _State, run: _Run) -> None:
    batch = state.batch
    if batch is None or batch.seal is not None:
        return
    if await _adopt_completed_session_result(state, batch):
        return
    if not batch.writer.progress.submitted:
        return
    # A prior leg's submitted bytes do not authorize a checkpoint before this leg's READ_BEGIN.
    try:
        await _checkpoint_batch(batch)
    except BaseException as error:
        if run.runtime.is_writer_failed(error):
            _raise_writer_cause(batch.writer, error)
        raise
    if batch.durable is not None:
        state.pending_durable_next = batch.durable.next_sequence
        _retain_durable_frontier(state, batch.durable)


async def _run_connected_step(
    context: _CoordinatorContext,
    session: RingSession,
    current: RingInfo | None,
    *,
    info: InfoReader,
    phase: SessionPhaseState,
) -> tuple[str | None, RingInfo | None]:
    """Finish one in-memory batch or decide the connected session is drained."""
    if current is None:
        phase.value = "info"
        _check_stop_intent(context.run.options.stop_intent)
        current = await info(session)
    if current.read_sequence <= current.write_sequence:
        await joined_to_thread(context.run.staging.settle_unavailable_framing, current)
    phase.value = "read/reconcile"
    run = context.run
    state = context.state
    batch = await _ensure_batch(current, run, state)
    if batch is None:
        return "drained", current
    if batch.info is None:
        # A resumed attempt has no trusted historical INFO.  The first fresh
        # INFO observed in this presence session becomes its result metadata;
        # the device cursor below remains the sole cursor authority.
        batch.info = current

    if batch.seal is None:
        reconciled = await _read_and_seal(context, session, current, batch, phase)
        if reconciled is None or isinstance(reconciled, _ReadIncident):
            phase.value = "info"
            _check_stop_intent(run.options.stop_intent)
            fresh = await info(session)
            await joined_to_thread(run.staging.settle_unavailable_framing, fresh)
            _check_incident_progress(state, reconciled, current, fresh)
            return (
                (None, fresh)
                if isinstance(reconciled, _ReadIncident)
                else await _run_connected_step(context, session, fresh, info=info, phase=phase)
            )
        if not run.options.policy.advance_enabled:
            await _complete_batch(
                state,
                batch,
                advance_confirmed=False,
            )
            return "collected", current
        phase.value = "advance"
        return await _advance_batch(context, session, current, batch, info=info)

    await joined_to_thread(run.staging.settle_recovered_framing, batch.writer.attempt_id)
    if not run.options.policy.advance_enabled:
        await _complete_batch(state, batch, advance_confirmed=False)
        return "collected", current
    phase.value = "advance"
    return await _advance_batch(context, session, current, batch, info=info)


def _check_incident_progress(
    state: _State, result: bool | _ReadIncident | None, current: RingInfo, fresh: RingInfo
) -> None:
    if isinstance(result, _ReadIncident) and result.failed_read:
        previous_head = state.incident_head
        state.incident_head = current.read_sequence
        if previous_head == current.read_sequence == fresh.read_sequence:
            raise collector.FramingRecoveryDeferredError("repeated READ did not resolve the framing incident")


async def _ensure_batch(current: RingInfo, run: _Run, state: _State) -> _Batch | None:
    batch = state.batch
    if batch is not None:
        return batch
    _check_stop_intent(run.options.stop_intent)
    pending = state.pending_descriptor
    if pending is not None and _pending_incompatible(current, pending, state.pending_durable_next):
        await run.quarantine_attempt(pending.attempt_id)
        state.pending_durable_next = None
        state.pending_descriptor = None
        pending = None
    if current.unread_packets == 0 and pending is None:
        if state.last_result is None:
            state.last_result = collector.NoDataResult(current)
        return None
    start, end = _batch_bounds(current, run.options.policy, pending, state.pending_durable_next)
    batch = await _admit_batch(current, run, start, end, state.pending_durable_next)
    state.batch = batch
    state.pending_descriptor = pending
    return batch


def _is_cursor_ahead(current: RingInfo, end: int, durable_next: int | None) -> bool:
    return (
        durable_next is not None
        and durable_next < current.read_sequence <= current.write_sequence
        and end <= current.write_sequence
    )


def _pending_incompatible(current: RingInfo, pending: AttemptDescriptorShape, durable_next: int | None) -> bool:
    end = pending.start_sequence + pending.packet_count
    cursor_ahead = _is_cursor_ahead(current, end, durable_next)
    return (
        current.read_sequence < pending.start_sequence
        or (current.read_sequence > end and not cursor_ahead)
        or current.write_sequence < end
        or (current.unread_packets == 0 and current.read_sequence != end and not cursor_ahead)
    )


def _batch_bounds(
    current: RingInfo,
    policy: RetryPolicy,
    pending: AttemptDescriptorShape | None,
    durable_next: int | None,
) -> tuple[int, int]:
    if pending is None:
        start = current.read_sequence
        return start, min(current.write_sequence, start + policy.batch_records)
    start = pending.start_sequence
    end = start + pending.packet_count
    cursor_ahead = _is_cursor_ahead(current, end, durable_next)
    if current.read_sequence < start:
        raise CursorRegressionError(f"device cursor {current.read_sequence} regressed before batch start {start}")
    if current.read_sequence > end and not cursor_ahead:
        raise ConcurrentAdvanceError(f"device cursor {current.read_sequence} passed batch end {end}")
    if current.write_sequence < end:
        raise BatchUnavailableError("device write sequence fell below the bounded batch end")
    if current.unread_packets == 0 and current.read_sequence != end and not cursor_ahead:
        raise CursorConsistencyError("pending batch is not at its complete device end")
    return start, end


async def _admit_batch(  # noqa: C901 - admission and writer cleanup preserve ordering invariants
    current: RingInfo,
    run: _Run,
    start: int,
    end: int,
    durable_next: int | None,
) -> _Batch:
    arena_start = current.read_sequence
    if durable_next is not None and current.read_sequence <= durable_next:
        arena_start = durable_next
    elif current.read_sequence > end:
        # A restarted partial whose bounded range was overtaken needs no arena
        # bytes: publication consumes only its durable prefix.  The next fresh
        # INFO creates the real C..W arena after the old attempt is retired.
        arena_start = end
    arena_count = end - arena_start
    if arena_count < 0:
        raise CursorRegressionError("device cursor is outside the pending batch")
    arena = TransferArena(arena_start, arena_count, max_bytes=run.options.policy.arena_max_bytes)
    _check_stop_intent(run.options.stop_intent)
    writer = run.runtime.make_batch_writer(
        run.staging,
        start,
        end - start,
        source_start=arena_start,
        source=arena.readonly_source(),
        config=run.options.config.writer,
    )
    try:
        _check_stop_intent(run.options.stop_intent)
        await writer.start()
        prepared_prefix = writer.initial_prefix
        if durable_next is not None and prepared_prefix.next_sequence != durable_next:
            raise CursorConsistencyError("prepared durable prefix changed before recovery")
    except BaseException as error:
        if run.runtime.is_writer_failed(error):
            try:
                await writer.close()
            except BaseException as close_error:
                if not run.runtime.is_writer_error(close_error):
                    raise
            _raise_writer_cause(writer, error)
        try:
            await writer.close()
        except BaseException as close_error:
            if not run.runtime.is_writer_error(close_error):
                raise
        raise
    return _Batch(current, start, end, arena, writer, prepared_prefix)


async def _read_and_seal(
    context: _CoordinatorContext,
    session: RingSession,
    current: RingInfo,
    batch: _Batch,
    phase: SessionPhaseState,
) -> bool | _ReadIncident | None:
    run = context.run
    reconciliation = await _read_or_reconcile(session, current, batch, run, phase)
    if isinstance(reconciliation, _PrefixPublished):
        await _continue_after_prefix(context.state, batch, reconciliation, run.options)
        return None
    if isinstance(reconciliation, _ReadIncident):
        await batch.writer.close()
        _continue_after_reconcile_restart(context.state)
        return reconciliation
    if isinstance(reconciliation, _ReconcileRestart):
        _continue_after_reconcile_restart(context.state)
        return None
    context.state.incident_head = None
    prefix = batch.durable
    if prefix is None:
        raise CursorConsistencyError("writer checkpoint did not return a durable prefix")
    if prefix.next_sequence != batch.end:
        raise CursorConsistencyError("READ did not produce the bounded batch prefix")
    done_notice = _observed_done(batch, prefix)
    public_drain = run.options.public_drain
    if public_drain is not None and prefix.next_sequence == batch.end:
        await joined_to_thread(public_drain.arm_pending, batch.writer.attempt_id, batch.end)
    seal_precondition = _batch_milestone(batch)
    batch_machine.transition(seal_precondition, batch_machine.Event.SEAL_REQUEST)
    await _report_activity(run.options.activity, "sealing")
    try:
        sealed = await batch.writer.seal(done_notice)
    except BaseException as error:
        if run.runtime.is_writer_failed(error):
            _raise_writer_cause(batch.writer, error)
        raise
    batch_machine.transition(seal_precondition, batch_machine.Event.SEAL)
    batch.seal = sealed
    await joined_to_thread(run.staging.settle_recovered_framing, batch.writer.attempt_id)
    return current.read_sequence == batch.end


def _observed_done(batch: _Batch, prefix: DurablePrefixShape) -> DoneNotification:
    if batch.done_notice is not None:
        return batch.done_notice
    done_next = prefix.done_next
    if done_next is None or done_next != batch.end:
        raise CursorConsistencyError("completed batch has no observed DONE")
    return DoneNotification(0, done_next)


async def _advance_batch(
    context: _CoordinatorContext,
    session: RingSession,
    current: RingInfo,
    batch: _Batch,
    *,
    info: InfoReader,
) -> tuple[str | None, RingInfo | None]:
    """Confirm or idempotently repeat ADVANCE after a sealed batch."""
    run = context.run
    state = context.state
    assert batch.seal is not None
    # Never make an ADVANCE decision from the INFO that admitted the batch.
    # The writer has sealed first; this INFO is the sole cursor observation for
    # the destructive command.
    _check_stop_intent(run.options.stop_intent)
    current = await info(session)
    await _report_activity(run.options.activity, "advancing")
    action = classify_advance_cursor(current, batch.start, batch.end)
    decision = batch_machine.transition(_batch_milestone(batch), batch_machine.Event.FRESH_INFO, action)
    if decision.command is batch_machine.Command.REJECT:
        raise _sealed_cursor_rejection(current, batch, action, "fresh INFO before ADVANCE")
    if decision.command is batch_machine.Command.CLOSE:
        # The immutable bundle is already safe.  Do not issue an old ADVANCE
        # when fresh INFO proves another actor/firmware state has moved on;
        # release the lease and let the next step start at the live cursor.
        await _complete_batch(state, batch, advance_confirmed=action is batch_machine.CursorAction.CONFIRMED)
        return None, current
    assert decision.command is batch_machine.Command.ADVANCE
    try:
        await _bounded(
            collector.advance_leg(
                session,
                batch.end,
                timeout=run.options.timeouts.info,
                stop_intent=run.options.stop_intent,
            ),
            run.options.timeouts.info,
        )
    except collector.AdvanceUncertainError, collector.CollectorTimeoutError:
        batch_machine.transition(_batch_milestone(batch), batch_machine.Event.ADVANCE_UNCERTAIN)
        raise
    _check_stop_intent(run.options.stop_intent)
    confirmed = await info(session)
    action = classify_advance_cursor(confirmed, batch.start, batch.end)
    decision = batch_machine.transition(_batch_milestone(batch), batch_machine.Event.ADVANCE_ACK_INFO, action)
    if decision.command is batch_machine.Command.REJECT:
        raise _sealed_cursor_rejection(confirmed, batch, action, "INFO after ADVANCE acknowledgment")
    if decision.command is batch_machine.Command.CLOSE:
        await _complete_batch(state, batch, advance_confirmed=action is batch_machine.CursorAction.CONFIRMED)
        return None, confirmed
    # Cursor below end means ADVANCE was not applied. The next connected step
    # does another fresh INFO and repeats only this idempotent command.
    assert decision.command is batch_machine.Command.KEEP
    return None, confirmed


async def _read_or_reconcile(
    session: RingSession,
    current: RingInfo,
    batch: _Batch,
    run: _Run,
    phase: SessionPhaseState,
) -> _PrefixPublished | _ReconcileRestart | _ReadIncident | None:
    options = run.options
    prefix = batch.durable
    if prefix is None:
        raise CursorConsistencyError("batch has no prepared durable prefix")
    cursor = current.read_sequence
    # A cursor beyond INFO's write watermark is not a recoverable ring state;
    # keep the active evidence and reject it rather than guessing.
    if cursor > current.write_sequence:
        raise CursorConsistencyError(f"device cursor {cursor} passed write sequence {current.write_sequence}")
    if cursor < batch.start:
        await _quarantine_discontinuous_attempt(run, batch)
        return _ReconcileRestart()
    if current.write_sequence < batch.end:
        await _quarantine_discontinuous_attempt(run, batch)
        return _ReconcileRestart()
    if prefix.has_unconfirmed or cursor > prefix.next_sequence:
        return await _reconcile_cursor_ahead(current, batch, run, prefix, phase.quality)
    if batch.end in (cursor, prefix.next_sequence):
        return None
    # A prior process may have sealed/persisted all bytes before ADVANCE was
    # observed. Fresh INFO still governs; replaying the exact range is
    # duplicate-safe and prevents a blind disk-journal ADVANCE.
    await _report_activity(options.activity, "reading")
    read_start = max(cursor, prefix.next_sequence)
    await joined_to_thread(run.staging.require_capture_space, batch.end - read_start)
    result = await _read_leg_with_progress(session, batch, read_start, options, phase.quality)
    if not result.healthy:
        return _ReadIncident(failed_read=True)
    batch.done_notice = result.done_notice
    prefix = await _checkpoint_batch(batch)
    if current.read_sequence > prefix.next_sequence:
        raise CursorConsistencyError("device cursor passed the writer checkpoint")
    return None


async def _reconcile_cursor_ahead(
    current: RingInfo, batch: _Batch, run: _Run, prefix: DurablePrefixShape, quality: SessionQuality | None
) -> _ReadIncident | _PrefixPublished:
    if prefix.has_unconfirmed:
        await batch.writer.quarantine_unconfirmed()
        return _ReadIncident(failed_read=False)
    if await joined_to_thread(run.staging.has_framing_uncertainty, prefix.next_sequence, current.read_sequence):
        await joined_to_thread(run.staging.extend_uncertain_framing, prefix.next_sequence, current)
        return _PrefixPublished(await batch.writer.publish_prefix())
    return await _publish_cursor_ahead(current, batch, run, prefix.next_sequence, quality)


async def _read_leg_with_progress(
    session: RingSession,
    batch: _Batch,
    read_start: int,
    options: OpportunisticOptions,
    quality: SessionQuality | None,
) -> collector.ReadLegResult:
    """Run one READ beside a coalescing, best-effort progress pump."""
    mailbox = collector.ProgressMailbox()
    read_options = collector.ReadLegOptions(
        options.timeouts.transfer,
        cleanup_timeout=options.timeouts.info,
        progress_mailbox=mailbox,
        stop_intent=options.stop_intent,
    )
    requested_records = batch.end - read_start
    started_at = options.clock()
    try:
        if options.progress is None:
            result = await collector.read_leg(
                session,
                batch.arena,
                batch.writer,
                read_start,
                requested_records,
                read_options,
            )
        else:
            read = asyncio.create_task(
                collector.read_leg(session, batch.arena, batch.writer, read_start, requested_records, read_options)
            )
            pump = asyncio.create_task(
                _pump_progress(mailbox, options.progress, options.config.transfer.progress_interval_seconds)
            )
            try:
                result = await read
            except BaseException:
                pump.cancel()
                await asyncio.gather(pump, return_exceptions=True)
                raise
            await pump
    except collector.TransferInterruptedError as error:
        _note_quality_counters(quality, error.counters)
        if isinstance(batch.writer.failure, (FatalInternalAudioStorageError, TransientInternalAudioStorageError)):
            failure = batch.writer.failure
            raise failure from failure.__cause__
        raise
    except Exception:
        if isinstance(batch.writer.failure, (FatalInternalAudioStorageError, TransientInternalAudioStorageError)):
            failure = batch.writer.failure
            raise failure from failure.__cause__
        raise
    else:
        _note_quality_counters(quality, result.counters)
        return result
    finally:
        if quality is not None:
            quality.note_read(options.clock() - started_at, requested_records)


async def _await_cadence_snapshot(
    mailbox: collector.ProgressMailbox,
    snapshot: collector.ProgressSnapshot,
    deadline: float,
    loop: asyncio.AbstractEventLoop,
) -> collector.ProgressSnapshot:
    while True:
        remaining = deadline - loop.time()
        if remaining <= 0:
            return mailbox.snapshot
        try:
            snapshot = await asyncio.wait_for(mailbox.wait_for_change(snapshot.revision), remaining)
        except TimeoutError:
            return mailbox.snapshot
        if snapshot.terminal:
            return snapshot


async def _pump_progress(
    mailbox: collector.ProgressMailbox,
    callback: collector.ProgressCallback,
    interval: float,
) -> None:
    """Deliver latest snapshots serially; a terminal snapshot bypasses cadence."""
    revision = 0
    last_reported_at: float | None = None
    loop = asyncio.get_running_loop()
    while True:
        snapshot = await mailbox.wait_for_change(revision)
        if not snapshot.terminal and last_reported_at is not None:
            snapshot = await _await_cadence_snapshot(mailbox, snapshot, last_reported_at + interval, loop)
        if snapshot.event is not None:
            await _report_progress_safely(callback, snapshot.event)
            last_reported_at = loop.time()
        revision = snapshot.revision
        if snapshot.terminal:
            return


async def _report_progress_safely(callback: collector.ProgressCallback, event: collector.ProgressEvent) -> None:
    try:
        result = callback(event)
        if inspect.isawaitable(result):
            await result
    except Exception:  # noqa: BLE001 - progress is intentionally best effort
        return


async def _publish_cursor_ahead(
    current: RingInfo,
    batch: _Batch,
    run: _Run,
    durable_next: int,
    quality: SessionQuality | None,
) -> _PrefixPublished:
    options = run.options
    cursor = current.read_sequence
    if not _is_cursor_ahead(current, batch.end, durable_next):
        raise CursorConsistencyError(f"device cursor {cursor} passed durable prefix {durable_next}")
    # No READ is legal after the device cursor passed the durable prefix.
    # Publish the authenticated prefix directly from the prepared writer.
    occurred_at = utc_timestamp(options.host_time())
    loss_id = await joined_to_thread(
        run.staging.record_confirmed_loss,
        batch.writer.attempt_id,
        durable_next,
        cursor,
        occurred_at,
    )
    public_drain = options.public_drain
    if batch.durable is not None and batch.durable.record_count > 0 and public_drain is not None:
        await joined_to_thread(public_drain.arm_pending, batch.writer.attempt_id, durable_next)
    published = await batch.writer.publish_prefix()
    await _report_loss_detected(
        options,
        {
            "event": "loss_detected",
            "missing_record_count": cursor - durable_next,
            "missing_raw_bytes": (cursor - durable_next) * RECORD_SIZE,
            "reason": "device cursor advanced before host durable prefix",
        },
    )
    if quality is not None and options.quality_metrics is not None:
        try:
            options.quality_metrics.record_sequence_loss(
                SequenceLossMetric(
                    occurred_at,
                    quality.session_id,
                    cursor - durable_next,
                    (cursor - durable_next) * RECORD_SIZE,
                    "device_cursor_advanced_before_host_durable_prefix",
                    options.quality_metrics.release_version,
                    options.quality_metrics.source_revision,
                    quality.firmware_version,
                    loss_id,
                )
            )
        except Exception as error:  # noqa: BLE001 - metrics cannot stop audio capture
            run.runtime.debug_exception("quality_metrics_write_error", error, event_type="sequence_loss")
    return _PrefixPublished(published)


def _note_quality_counters(quality: SessionQuality | None, counters: collector.TransferCounters) -> None:
    if quality is not None:
        quality.note_counters(counters.received_bytes, counters.submitted_bytes, counters.written_bytes)


async def _report_loss_detected(options: OpportunisticOptions, event: dict[str, object]) -> None:
    """Publish one loss diagnostic without making collection depend on observers."""
    if options.operational is None:
        return
    try:
        await invoke_owned(options.operational, event)
    except asyncio.CancelledError:
        raise
    except Exception:  # noqa: BLE001 - operational telemetry is best effort
        return


async def _checkpoint_batch(batch: _Batch) -> DurablePrefixShape:
    durable = await batch.writer.checkpoint()
    batch.durable = durable
    return durable


def _adopt_settled_prefix(batch: _Batch) -> DurablePrefixShape | None:
    """Adopt an authenticated prefix when no READ_BEGIN remains outstanding."""
    failure = batch.writer.failure
    if failure is not None:
        raise failure
    durable = batch.writer.settled_prefix
    if durable is None:
        return None
    batch.durable = durable
    return durable


async def _adopt_seal_result(batch: _Batch) -> bool:
    """Record a seal command that outlived its original bounded await."""
    sealed = await batch.writer.await_seal_result()
    if sealed is None:
        return False
    batch.seal = sealed
    return True


async def _adopt_completed_session_result(state: _State, batch: _Batch) -> bool:
    """Adopt a terminal writer acknowledgment before issuing another checkpoint."""
    if await _adopt_seal_result(batch):
        return True
    settled = _adopt_settled_prefix(batch)
    if settled is None:
        return False
    state.pending_durable_next = settled.next_sequence
    _retain_durable_frontier(state, settled)
    return True


async def _finalize_batch(
    batch: _Batch, options: OpportunisticOptions, runtime: CaptureRuntimePort
) -> tuple[BaseException | None, BaseException | None]:
    """Attempt checkpoint and close independently during coordinator teardown.

    The final close drains the same admitted frontier and owns the lease through
    worker exit, so failures remain observable without claiming the batch closed.
    """
    checkpoint_error: BaseException | None = None
    try:
        if batch.seal is None:
            try:
                sealed = await _adopt_seal_result(batch)
                settled = _adopt_settled_prefix(batch) is not None
                if not sealed and not settled and batch.writer.progress.submitted:
                    await _checkpoint_batch(batch)
            except OSError as error:
                checkpoint_error = error
                await _report_finalization_error(options.activity, "checkpoint", error, runtime)
            except Exception as error:
                if not (runtime.is_staging_error(error) or runtime.is_writer_error(error)):
                    raise
                checkpoint_error = error
                await _report_finalization_error(options.activity, "checkpoint", error, runtime)
    finally:
        close_error, close_succeeded = await _close_finalizing_batch(batch, options, runtime)
    if close_succeeded and batch.seal is None:
        checkpoint_error = await _adopt_seal_after_close(batch, options, runtime, checkpoint_error)
    return checkpoint_error, close_error


async def _close_finalizing_batch(
    batch: _Batch, options: OpportunisticOptions, runtime: CaptureRuntimePort
) -> tuple[BaseException | None, bool]:
    """Close the writer and retain whether its queued commands completed."""
    if not batch.writer.thread.is_alive():
        return None, False
    try:
        await batch.writer.close()
    except OSError as error:
        await _report_finalization_error(options.activity, "close", error, runtime)
        return error, False
    except Exception as error:
        if not (runtime.is_staging_error(error) or runtime.is_writer_error(error)):
            raise
        await _report_finalization_error(options.activity, "close", error, runtime)
        return error, False
    return None, True


async def _adopt_seal_after_close(
    batch: _Batch,
    options: OpportunisticOptions,
    runtime: CaptureRuntimePort,
    checkpoint_error: BaseException | None,
) -> BaseException | None:
    """Reconcile a seal completed ahead of the close command that followed it."""
    try:
        if await _adopt_seal_result(batch):
            return None
    except OSError as error:
        return await _retain_finalization_error(options, runtime, checkpoint_error, error)
    except Exception as error:
        if not (runtime.is_staging_error(error) or runtime.is_writer_error(error)):
            raise
        return await _retain_finalization_error(options, runtime, checkpoint_error, error)
    return checkpoint_error


async def _retain_finalization_error(
    options: OpportunisticOptions,
    runtime: CaptureRuntimePort,
    current: BaseException | None,
    error: BaseException,
) -> BaseException:
    """Keep the first teardown error after recording it once."""
    if current is not None:
        return current
    await _report_finalization_error(options.activity, "checkpoint", error, runtime)
    return error


async def _continue_after_prefix(
    state: _State,
    batch: _Batch,
    publication: _PrefixPublished,
    options: OpportunisticOptions,
) -> None:
    """Retire a prefix-publication attempt while keeping the session available for READ."""
    prefix = batch.durable
    if prefix is None:
        raise CursorConsistencyError("cursor-ahead state has no writer checkpoint")
    assert batch.info is not None
    # Stock firmware advances its cursor from BLE TX-confirmed packets before
    # the host can persist every notification:
    # https://github.com/BasedHardware/omi/blob/6f7c57ac1545c1931c806a01605646405d398198/omi/firmware/omi/src/lib/core/storage.c#L245-L253
    # https://github.com/BasedHardware/omi/blob/6f7c57ac1545c1931c806a01605646405d398198/omi/firmware/omi/src/lib/core/storage.c#L407-L433
    # The missing range is not recoverable, but the remaining ring is still
    # valuable. Never ADVANCE this batch: close it to release its lease, then
    # let the next fresh INFO start a new batch at the device cursor.
    await _report_activity(options.activity, "prefix_published" if publication.seal else "prefix_retired")
    if publication.seal is not None:
        state.last_result = collector.CollectionResult(
            batch.info, prefix.record_count, publication.seal, prefix.next_sequence, False
        )
    _retain_durable_frontier(state, prefix)
    await batch.writer.close()
    state.batch = None
    state.pending_descriptor = None
    state.pending_durable_next = None


async def _quarantine_discontinuous_attempt(
    run: _Run,
    batch: _Batch,
) -> None:
    """Release and quarantine a discontinuous attempt without diagnostic metadata."""
    attempt_id = batch.writer.attempt_id
    await batch.writer.close()
    await run.quarantine_attempt(attempt_id)


def _continue_after_reconcile_restart(state: _State) -> None:
    """Retire preserved evidence; the caller immediately obtains INFO again."""
    state.batch = None
    state.pending_descriptor = None
    state.pending_durable_next = None
    # This is diagnostic lifecycle state, not confirmed packet loss.
    # The next connected step obtains a fresh INFO and starts at its cursor.


def classify_advance_cursor(current: RingInfo, start: int, end: int) -> batch_machine.CursorAction:
    """Classify a fresh device cursor relative to an admitted batch range."""
    if current.read_sequence > current.write_sequence:
        raise ConcurrentAdvanceError("device cursor passed its write sequence")
    if current.write_sequence < end:
        return batch_machine.CursorAction.EXPIRED
    cursor = current.read_sequence
    if cursor < start:
        return batch_machine.CursorAction.REGRESSED
    if cursor == end:
        return batch_machine.CursorAction.CONFIRMED
    if cursor > end:
        return batch_machine.CursorAction.AHEAD
    return batch_machine.CursorAction.REPEAT


def _check_stop_intent(stop_intent: StopIntent | None) -> None:
    if stop_intent is not None:
        stop_intent.check()


def _sealed_cursor_rejection(
    current: RingInfo,
    batch: _Batch,
    action: batch_machine.CursorAction,
    observation: str,
) -> CursorConsistencyError:
    return CursorConsistencyError(
        f"{observation} classified sealed batch {batch.start}..{batch.end} as {action.value} "
        f"(read={current.read_sequence}, write={current.write_sequence}); preserving sealed evidence"
    )


async def _complete_batch(state: _State, batch: _Batch, *, advance_confirmed: bool = True) -> None:
    assert batch.seal is not None
    assert batch.info is not None
    await batch.writer.close()
    batch_machine.transition(_batch_milestone(batch), batch_machine.Event.WRITER_CLOSED)
    state.last_result = collector.CollectionResult(batch.info, batch.count, batch.seal, batch.end, advance_confirmed)
    if batch.count:
        state.visit_frontier = max(state.visit_frontier or batch.end, batch.end)
    state.batch = None
    state.pending_descriptor = None
    state.pending_durable_next = None
    state.completed_batches += 1


def _batch_milestone(batch: _Batch | None) -> batch_machine.Milestone:
    if batch is None:
        return batch_machine.Milestone.RETIRED
    durable_next = None if batch.durable is None else batch.durable.next_sequence
    return batch_machine.derive_milestone(batch.start, batch.end, durable_next, batch.seal is not None)


def _drained_result(state: _State) -> collector.CollectResult:
    if state.last_result is None:
        raise RuntimeError("drained collection has no INFO result")
    return state.last_result


def _raise_writer_cause(writer: BatchWriterPort, error: BaseException) -> Never:
    """Preserve a concrete staging failure from the writer boundary."""
    if writer.failure is not None:
        raise writer.failure
    raise error

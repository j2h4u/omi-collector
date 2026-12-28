"""Physical-session lifecycle for opportunistic capture.

This module owns the connection boundary: context entry/exit, bounded INFO
recovery, telemetry, and the presence/direct retry loops. Batch admission and
durability decisions stay in ``opportunistic_sync`` and are supplied as a small
callback bundle. Pure retry/error/policy calculations live in
``session_policy`` and shared bounded-async/reporting primitives live in
``session_reporting``.
"""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager, suppress
from dataclasses import dataclass
from typing import Literal, cast

from ..domain.ring_protocol import STATUS_STORAGE_NOT_READY, RingInfo, RingStatus, encode_stop_command
from . import collector
from .operational_telemetry import (
    TelemetryClock,
    collect_battery_observation,
    collect_operational_telemetry,
)
from .owned_work import invoke_owned, joined_to_thread
from .ports import CaptureRuntimePort
from .presence import PresenceEnd, PresenceWake
from .presence_machine import AttemptOutcome, CandidateUnavailable, CleanDrain, ConnectedInterruption, NotConnected
from .quality_metrics import SessionQuality, utc_timestamp
from .ring_transport import CandidateUnavailableError, RingSession
from .session_machine import (
    CancellationObserved,
    CheckpointResolved,
    Connected,
    EffectFailed,
    InfoResolved,
    OutcomeReturned,
    PreflightResolved,
    ReadResolved,
    SessionCommand,
    SessionState,
    TeardownResolved,
)
from .session_machine import (
    SessionOutcome as PhysicalSessionOutcome,
)
from .session_machine import (
    initial_state as initial_session_state,
)
from .session_machine import (
    require_command as require_session_command,
)
from .session_machine import (
    transition as transition_session,
)
from .session_policy import (
    ActivityCallback,
    ActivityEvent,
    ConnectedStep,
    InfoReader,
    OpportunisticOptions,
    OpportunisticSyncError,
    PresenceSchedulerPort,
    RetryPolicy,
    SessionPhase,
    SessionPhaseState,
    SessionProvider,
    StorageNotReadySessionError,
    retryable_for_runtime,
    sanitize_error_message,
    session_error_cause,
    session_retry_outcome,
    storage_not_ready_ack,
    storage_not_ready_delay,
    validate_policy,
    validate_presence_policy,
    visit_recovery_end,
    wake_is_fresh,
)
from .session_reporting import (
    SessionTerminalOutcome,
    bounded,
    cancel_task,
    exit_context,
    quality_aware_operational_emitter,
    record_advertisement_quality,
    record_session_quality,
    remaining_budget,
    report_activity,
    report_cooldown_started,
    report_finalization_error,
    report_session_error,
    sleep,
)
from .storage_fault import FatalInternalAudioStorageError
from .visit_machine import (
    AttemptGranted,
    CloseFailed,
    ClosureCommitted,
    CommitClosure,
    DrainConfirmed,
    FinishVisit,
    InspectRecovery,
    Interrupted,
    NoOp,
    OperatorBatchCompleted,
    PreserveAndStop,
    RecoveryEnded,
    RecoveryLoaded,
    RunAttempt,
    SessionFinished,
    SessionOutcome,
    Shutdown,
    TransitionResult,
    VisitCommand,
    VisitEvent,
    VisitState,
    WaitForAttempt,
    initial_transition,
    transition,
)
from .visit_machine import (
    CandidateUnavailable as MachineCandidateUnavailable,
)
from .visit_machine import RecoveryDisposition as VisitRecoveryDisposition


@dataclass(frozen=True, slots=True)
class SessionLifecycleCallbacks:
    """Coordinator closures used by the physical-session lifecycle."""

    before_direct_attempt: Callable[[], Awaitable[None]]
    wait_presence_attempt: Callable[[], Awaitable[PresenceWake | PresenceEnd]]
    connected_step: ConnectedStep
    post_session_checkpoint: Callable[[], Awaitable[None]]
    completed_batch_query: Callable[[], int]
    drained_result: Callable[[], collector.CollectResult]
    observe_info: Callable[[RingInfo], object] | None = None
    durable_progress_query: Callable[[], int] | None = None
    close_visit: Callable[[str, int | None], Awaitable[None]] | None = None
    load_recovery: Callable[[], Awaitable[VisitRecoveryDisposition]] | None = None
    invalidate_recovery: Callable[[], None] | None = None
    enter_capture_priority: Callable[[], Awaitable[None]] | None = None
    exit_capture_priority: Callable[[], Awaitable[None]] | None = None
    observe_public_info: Callable[[RingInfo, str], object] | None = None
    observe_public_battery: Callable[[int, str], object] | None = None
    observe_storage_unavailable: Callable[[str], object] | None = None
    close_verified_drain: Callable[[RingInfo, str], Awaitable[None]] | None = None
    refresh_verified_drain: bool = True
    record_salvage_drain: Callable[[RingInfo], Awaitable[None]] | None = None

    def __post_init__(self) -> None:
        if (self.enter_capture_priority is None) != (self.exit_capture_priority is None):
            raise ValueError("capture priority callbacks must be supplied together")


@dataclass(frozen=True, slots=True)
class SessionLifecycleRun:
    provider: SessionProvider
    options: OpportunisticOptions
    runtime: CaptureRuntimePort
    callbacks: SessionLifecycleCallbacks


@dataclass(slots=True)
class _SessionExecution:
    machine: SessionState
    session: RingSession | None = None
    primary: BaseException | None = None
    outcome: str | None = None
    teardown_error: bool = False


class SessionLifecycle:
    """Run physical sessions while delegating transfer policy to callbacks."""

    def __init__(self, run: SessionLifecycleRun) -> None:
        self.run = run
        self._storage_not_ready_responses = 0
        self._pending_wake: PresenceWake | None = None
        self._direct_retry = 0
        self._pending_presence_outcome: CleanDrain | None = None
        self._pending_drain_cursor: int | None = None
        self._verified_drain_info: RingInfo | None = None
        self._verified_drain_observed_at: str | None = None
        self._last_info_observed_at: str | None = None

    async def run_direct(self) -> collector.CollectResult:
        return await self._run_visit_machine(with_presence=False)

    async def run_with_presence(self) -> collector.CollectResult:
        return await self._run_visit_machine(with_presence=True)

    async def _run_visit_machine(self, *, with_presence: bool) -> collector.CollectResult:
        """Execute effects, then feed their completed facts to the pure policy."""
        presence = self.run.options.presence if with_presence else None
        result = initial_transition()
        capture_priority_active = False
        try:
            while True:
                command = result.command
                if isinstance(command, FinishVisit):
                    await self._finish_visit(command.reason, command.stop, presence)
                    if command.stop:
                        return self.run.callbacks.drained_result()
                    result = TransitionResult(result.state, WaitForAttempt())
                    continue
                if isinstance(command, PreserveAndStop):
                    raise asyncio.CancelledError("visit lifecycle stopped before closure acknowledgement")
                if isinstance(command, NoOp):
                    return self.run.callbacks.drained_result()
                if self._should_enter_capture_priority(command, capture_priority_active):
                    capture_priority_active = True
                    enter_capture_priority = self.run.callbacks.enter_capture_priority
                    assert enter_capture_priority is not None
                    await invoke_owned(enter_capture_priority)
                event = await self._execute_visit_command(command, result.state, with_presence=with_presence)
                result = transition(result.state, event, stop_after_drained=self.run.options.policy.stop_after_drained)
                capture_priority_active = await self._release_capture_priority_after(
                    result.command, capture_priority_active
                )
        except asyncio.CancelledError:
            transition(result.state, Shutdown())
            raise
        finally:
            await self._release_capture_priority_after(None, capture_priority_active)
            if presence is not None:
                await presence.close()

    def _should_enter_capture_priority(self, command: VisitCommand, active: bool) -> bool:
        return (
            isinstance(command, (RunAttempt, CommitClosure))
            and not active
            and self.run.callbacks.enter_capture_priority is not None
        )

    async def _release_capture_priority_after(self, next_command: VisitCommand | None, active: bool) -> bool:
        if active and not isinstance(next_command, (CommitClosure, InspectRecovery)):
            if self.run.callbacks.exit_capture_priority is not None:
                await invoke_owned(self.run.callbacks.exit_capture_priority)
            return False
        return active

    async def _execute_visit_command(
        self, command: VisitCommand, state: VisitState, *, with_presence: bool
    ) -> VisitEvent:
        try:
            return await self._run_visit_command(command, with_presence=with_presence)
        except BaseException:
            if isinstance(command, CommitClosure):
                transition(state, CloseFailed())
            raise

    async def _run_visit_command(self, command: VisitCommand, *, with_presence: bool) -> VisitEvent:
        if isinstance(command, InspectRecovery):
            return RecoveryLoaded(await self._load_recovery())
        if isinstance(command, WaitForAttempt):
            return await self._wait_for_visit_attempt(command, with_presence=with_presence)
        if isinstance(command, RunAttempt):
            return SessionFinished(await self._attempt_visit(with_presence=with_presence))
        if isinstance(command, CommitClosure):
            callback = self.run.callbacks.close_verified_drain
            if command.reason == "drained" and callback is not None:
                assert self._verified_drain_info is not None
                assert self._verified_drain_observed_at is not None
                await callback(self._verified_drain_info, self._verified_drain_observed_at)
            else:
                await self._close_visit(command.reason, command.drain_cursor)
            if command.reason == "drained" and self.run.callbacks.record_salvage_drain is not None:
                assert self._verified_drain_info is not None
                await self.run.callbacks.record_salvage_drain(self._verified_drain_info)
            invalidate = self.run.callbacks.invalidate_recovery
            if command.reason == "restart_interrupted" and invalidate is not None:
                invalidate()
            return ClosureCommitted()
        raise RuntimeError(f"unhandled visit command: {type(command).__name__}")

    async def _wait_for_visit_attempt(
        self, command: WaitForAttempt, *, with_presence: bool
    ) -> AttemptGranted | RecoveryEnded:
        if not with_presence:
            if command.previous_outcome is not None:
                delay = self.run.options.policy.delay_for(self._direct_retry)
                self._direct_retry += 1
                await report_activity(self.run.options.activity, "away", delay)
                await sleep(self.run.options.sleep, delay)
            await self.run.callbacks.before_direct_attempt()
            return AttemptGranted()
        presence = self.run.options.presence
        assert presence is not None
        if command.arm_restored:
            presence.resume_interrupted_visit()
        end = await self._submit_presence_outcome(command.previous_outcome, presence)
        if end is not None:
            return visit_recovery_end(end)
        if command.previous_outcome is not None:
            await report_activity(self.run.options.activity, "away")
        wake = await self.run.callbacks.wait_presence_attempt()
        if isinstance(wake, PresenceEnd):
            return visit_recovery_end(wake)
        self._pending_wake = wake
        return AttemptGranted()

    async def _attempt_visit(self, *, with_presence: bool) -> SessionOutcome:
        completed_before = self.run.callbacks.completed_batch_query()
        progress_before = self._durable_progress()
        self._pending_drain_cursor = None
        outcome = await self._run_one_attempt(with_presence)
        durable_progress = (
            self.run.callbacks.completed_batch_query() > completed_before or self._durable_progress() > progress_before
        )
        drain_cursor = self._pending_drain_cursor if outcome == "drained" else None
        event = self._session_event(outcome, durable_progress, drain_cursor)
        if isinstance(event, DrainConfirmed):
            self._pending_presence_outcome = CleanDrain() if with_presence else None
            self._direct_retry = 0
        elif self.run.callbacks.completed_batch_query() > completed_before:
            self._direct_retry = 0
        if (
            with_presence
            and isinstance(event, Interrupted)
            and self.run.callbacks.completed_batch_query() > completed_before
        ):
            await report_activity(self.run.options.activity, "batch_complete")
        return event

    async def _load_recovery(self) -> VisitRecoveryDisposition:
        callback = self.run.callbacks.load_recovery
        if callback is None:
            return "empty"
        return await callback()

    def _take_wake(self) -> PresenceWake | None:
        wake = self._pending_wake
        self._pending_wake = None
        return wake

    async def _submit_presence_outcome(
        self, previous: Interrupted | MachineCandidateUnavailable | None, presence: PresenceSchedulerPort
    ) -> PresenceEnd | None:
        if previous is None:
            return None
        if isinstance(previous, Interrupted):
            outcome: AttemptOutcome = (
                ConnectedInterruption(previous.durable_progress)
                if previous.connected
                else NotConnected(previous.durable_progress)
            )
        else:
            outcome = CandidateUnavailable()
        return await presence.attempt_finished(outcome)

    async def _run_one_attempt(self, with_presence: bool) -> str:
        if self.run.options.stop_intent is not None:
            self.run.options.stop_intent.check()
        wake = self._take_wake() if with_presence else None
        candidate = wake.candidate if isinstance(wake, PresenceWake) else None
        advertisement = wake.advertisement_rssi_dbm if isinstance(wake, PresenceWake) else None
        if with_presence and (
            wake is None
            or not wake_is_fresh(
                wake,
                await joined_to_thread(self.run.options.clock),
                self.run.options.config.presence.arrival_max_gap_seconds,
            )
        ):
            return "candidate_unavailable"
        await report_activity(self.run.options.activity, "connecting")
        context, outcome = await self._open_context(candidate)
        if context is not None:
            outcome = await self.run_session(context, advertisement)
        return outcome

    @staticmethod
    def _session_event(
        outcome: str, durable_progress: bool, drain_cursor: int | None = None
    ) -> DrainConfirmed | Interrupted | MachineCandidateUnavailable | OperatorBatchCompleted:
        if outcome == "drained":
            if drain_cursor is None:
                raise RuntimeError("drained session lacks its confirmed cursor")
            return DrainConfirmed(drain_cursor)
        if drain_cursor is not None:
            raise RuntimeError("nondrained session carries a confirmed drain cursor")
        if outcome == "collected":
            return OperatorBatchCompleted()
        if outcome == "candidate_unavailable":
            return MachineCandidateUnavailable()
        if outcome in {"retry", "connected_interrupted"}:
            return Interrupted(outcome == "connected_interrupted", durable_progress)
        raise RuntimeError(f"unknown lifecycle attempt outcome: {outcome}")

    async def _finish_visit(self, reason: str, stop: bool, presence: PresenceSchedulerPort | None) -> None:
        if reason != "drained":
            return
        if presence is not None and self._pending_presence_outcome is not None:
            await presence.attempt_finished(self._pending_presence_outcome)
            self._pending_presence_outcome = None
        await report_activity(self.run.options.activity, "drained")
        if not stop:
            cooldown = (
                presence.policy.drain_cooldown_seconds
                if presence is not None
                else self.run.options.policy.drain_cooldown_seconds
            )
            remaining = presence.drained_cooldown_remaining_seconds if presence is not None else cooldown
            await report_cooldown_started(self.run.options.activity, cooldown, remaining)
            if presence is None:
                await sleep(self.run.options.sleep, cooldown)

    async def _close_visit(self, reason: str, drain_cursor: int | None) -> None:
        callback = self.run.callbacks.close_visit
        if callback is not None:
            await callback(reason, drain_cursor)

    def _durable_progress(self) -> int:
        query = self.run.callbacks.durable_progress_query
        return query() if query is not None else 0

    async def _open_context(
        self, candidate: object | None
    ) -> tuple[AbstractAsyncContextManager[RingSession] | None, str]:
        try:
            return self.run.provider(candidate), "retry"
        except BaseException as error:
            await report_session_error(self.run.options.activity, "connect", error, self.run.runtime)
            if isinstance(error, CandidateUnavailableError):
                return None, "candidate_unavailable"
            if not retryable_for_runtime(error, self.run.runtime):
                await report_activity(self.run.options.activity, "fatal")
                raise
            return None, "retry"

    async def run_session(
        self, context: AbstractAsyncContextManager[RingSession], advertisement_rssi_dbm: int | None = None
    ) -> str:
        """Run and terminally account for one connected physical session."""
        execution = _SessionExecution(initial_session_state())
        terminal_error: BaseException | None = None
        quality = SessionQuality(advertisement_rssi_dbm, self.run.options.phy_policy)
        phase = SessionPhaseState("connect", quality)
        self._storage_not_ready_responses = 0
        await record_advertisement_quality(self.run.options, self.run.runtime, quality)
        try:
            guard = self.run.options.session_guard
            if guard is None:
                await self._run_session_effects(context, execution, phase)
            else:
                await self._run_guarded_session_effects(context, execution, phase, guard)
            require_session_command(execution.machine, SessionCommand.CHECKPOINT)
            await self.run.callbacks.post_session_checkpoint()
            execution.machine = transition_session(execution.machine, CheckpointResolved())
            if execution.teardown_error:
                transition_session(execution.machine, OutcomeReturned("connected_interrupted"))
                return "connected_interrupted"
            if execution.outcome is not None:
                transition_session(
                    execution.machine,
                    OutcomeReturned(cast(PhysicalSessionOutcome, execution.outcome)),
                )
                return execution.outcome
            raise RuntimeError("opportunistic session ended without an outcome")
        except BaseException as error:
            terminal_error = error
            if execution.machine.command not in {
                SessionCommand.FAILED,
                SessionCommand.CANCELLED,
                SessionCommand.RETURNED,
            }:
                event = CancellationObserved() if isinstance(error, asyncio.CancelledError) else EffectFailed(None)
                execution.machine = transition_session(execution.machine, event)
            raise
        finally:
            try:
                await record_session_quality(
                    self.run.options,
                    self.run.runtime,
                    quality,
                    SessionTerminalOutcome(execution.outcome, execution.teardown_error, terminal_error),
                )
            except BaseException:
                if isinstance(terminal_error, FatalInternalAudioStorageError):
                    raise terminal_error from terminal_error.__cause__
                raise

    async def _run_guarded_session_effects(
        self,
        context: AbstractAsyncContextManager[RingSession],
        execution: _SessionExecution,
        phase: SessionPhaseState,
        guard: Callable[[], AbstractAsyncContextManager[object]],
    ) -> None:
        """Report guard failures without reporting an already handled body error twice."""
        guard_phase: SessionPhase = "connect"
        body_error: BaseException | None = None
        try:
            async with guard():
                guard_phase = "teardown"
                try:
                    await self._run_session_effects(context, execution, phase)
                except BaseException as error:
                    body_error = error
                    raise
        except Exception as error:
            if error is not body_error:
                try:
                    await report_session_error(self.run.options.activity, guard_phase, error, self.run.runtime)
                except BaseException:
                    if isinstance(error, FatalInternalAudioStorageError):
                        raise error from error.__cause__
                    raise
            raise

    async def _run_session_effects(
        self,
        context: AbstractAsyncContextManager[RingSession],
        execution: _SessionExecution,
        phase: SessionPhaseState,
    ) -> None:
        try:
            require_session_command(execution.machine, SessionCommand.CONNECT)
            execution.session = await bounded(context.__aenter__(), self.run.options.timeouts.info)
            execution.machine = transition_session(execution.machine, Connected())
            phase.value = "info"
            require_session_command(execution.machine, SessionCommand.INFO)
            info = await self._info(execution.session)
            execution.machine = transition_session(execution.machine, InfoResolved())
            require_session_command(execution.machine, SessionCommand.PREFLIGHT)
            preflight = await self._collect_telemetry(execution.session, info, phase)
            execution.machine = transition_session(execution.machine, PreflightResolved(preflight))
            execution.outcome, execution.machine = await self._read_to_terminal(
                execution.session, info, execution.machine, phase
            )
        except asyncio.CancelledError as error:
            execution.primary = error
            execution.machine = transition_session(execution.machine, CancellationObserved())
            raise
        except Exception as error:  # noqa: BLE001 - backend errors reach retry policy
            execution.primary = error
            await self._resolve_session_error(error, execution, phase)
        finally:
            if execution.session is not None:
                require_session_command(execution.machine, SessionCommand.TEARDOWN)
                execution.teardown_error = await teardown_was_interrupted(
                    context,
                    execution.primary,
                    self.run.options.timeouts.info,
                    self.run.options.activity,
                    self.run.runtime,
                    on_transport_closed=None,
                )
                execution.machine = transition_session(execution.machine, TeardownResolved(execution.teardown_error))

    async def _resolve_session_error(
        self, error: Exception, execution: _SessionExecution, phase: SessionPhaseState
    ) -> None:
        try:
            if storage_not_ready_ack(error) is not None:
                await self._record_storage_unavailable()
            execution.outcome = await recoverable_session_outcome(
                execution.session, phase.value, error, self.run.options, self.run.runtime
            )
        except asyncio.CancelledError:
            execution.machine = transition_session(execution.machine, CancellationObserved())
            raise
        except BaseException:
            execution.machine = transition_session(execution.machine, EffectFailed(None))
            raise
        execution.machine = transition_session(
            execution.machine,
            EffectFailed(cast(PhysicalSessionOutcome, execution.outcome)),
        )

    async def _read_to_terminal(
        self,
        session: RingSession,
        current: RingInfo | None,
        machine: SessionState,
        phase: SessionPhaseState,
    ) -> tuple[str, SessionState]:
        while True:
            phase.value = "read/reconcile"
            require_session_command(machine, SessionCommand.READ)
            outcome, current = await self.run.callbacks.connected_step(session, current, self._info, phase)
            if outcome not in ("drained", "collected"):
                machine = transition_session(machine, ReadResolved("pending"))
                continue
            if outcome == "drained":
                if current is None or current.read_sequence != current.write_sequence:
                    raise RuntimeError("drained session lacks a fresh empty-ring cursor")
                if self.run.callbacks.close_verified_drain is not None and self.run.callbacks.refresh_verified_drain:
                    final_info = await self._info(session)
                    if final_info.read_sequence != final_info.write_sequence:
                        current = final_info
                        continue
                    current = final_info
                self._pending_drain_cursor = current.read_sequence
                self._verified_drain_info = current
                if self.run.callbacks.close_verified_drain is not None:
                    self._verified_drain_observed_at = self._last_info_observed_at
            if current is not None:
                await self._refresh_battery(session, current, phase)
            machine = transition_session(machine, ReadResolved(cast(Literal["drained", "collected"], outcome)))
            return outcome, machine

    async def _info(self, session: RingSession) -> RingInfo:
        while True:
            try:
                if self.run.options.stop_intent is None:
                    info_operation = collector.ring_info(session, timeout=self.run.options.timeouts.info)
                else:
                    info_operation = collector.ring_info(
                        session,
                        timeout=self.run.options.timeouts.info,
                        stop_intent=self.run.options.stop_intent,
                    )
                info = await bounded(
                    info_operation,
                    self.run.options.timeouts.info,
                )
                await self._observe_public_info(info)
                if self.run.callbacks.observe_info is not None:
                    try:
                        result = self.run.callbacks.observe_info(info)
                        if inspect.isawaitable(result):
                            await result
                    except FatalInternalAudioStorageError:
                        raise
                    except Exception as error:  # noqa: BLE001 - observation is best effort
                        await invoke_owned(
                            self.run.runtime.debug_exception,
                            "firmware_observation_writer_error",
                            error,
                            operation="observe",
                        )
                return info
            except collector.RingAcknowledgementError as error:
                if error.status != STATUS_STORAGE_NOT_READY:
                    raise
                await self._record_storage_unavailable()
                self._storage_not_ready_responses += 1
                if self._storage_not_ready_responses >= self.run.options.config.retry.max_storage_not_ready_responses:
                    raise StorageNotReadySessionError(
                        "INFO returned STORAGE_NOT_READY too many times in this physical session"
                    ) from error
                delay = storage_not_ready_delay(self._storage_not_ready_responses - 1, self.run.options.config.retry)
                await report_activity(self.run.options.activity, "storage_wait", delay)
                await sleep(self.run.options.sleep, delay)

    async def _observe_public_info(self, info: RingInfo) -> None:
        callback = self.run.callbacks.observe_public_info
        if callback is not None or self.run.callbacks.close_verified_drain is not None:
            observed_at = utc_timestamp(self.run.options.host_time())
            self._last_info_observed_at = observed_at
            if callback is None:
                return
            result = callback(info, observed_at)
            if inspect.isawaitable(result):
                await result

    async def _record_storage_unavailable(self) -> None:
        callback = self.run.callbacks.observe_storage_unavailable
        if callback is None:
            return
        observed_at = utc_timestamp(self.run.options.host_time())
        result = callback(observed_at)
        if inspect.isawaitable(result):
            await result

    async def _collect_telemetry(
        self, session: RingSession, info: RingInfo, phase: SessionPhaseState
    ) -> Literal["disabled", "completed", "degraded"]:
        options = self.run.options
        if (
            options.operational is None
            and options.clock_state_store is None
            and self.run.callbacks.observe_public_battery is None
        ):
            return "disabled"
        if options.stop_intent is not None:
            options.stop_intent.check()
        phase.value = "telemetry"
        emitter = quality_aware_operational_emitter(
            options.operational or (lambda _event: None), phase.quality, options.quality_metrics, options.host_time
        )
        status: object | None = None
        try:
            operation_timeout = options.config.telemetry.optional_operation_timeout_seconds
            if options.stop_intent is not None:
                options.stop_intent.check()

            async def run_telemetry() -> None:
                if options.operational is None and options.clock_state_store is None:
                    await collect_battery_observation(
                        session,
                        info,
                        emitter,
                        operation_timeout=operation_timeout,
                        stop_intent=options.stop_intent,
                        observe_battery=self._observe_public_battery,
                    )
                    return
                await collect_operational_telemetry(
                    session,
                    status if isinstance(status, RingStatus) else None,
                    info,
                    emitter,
                    clock=TelemetryClock(
                        now=options.host_time,
                        operation_timeout=operation_timeout,
                        info_reader=lambda: self._info(session),
                        status_reader=session.read_status if options.operational is not None else None,
                        state_store=options.clock_state_store,
                        monotonic=options.clock,
                        session_id=phase.quality.session_id if phase.quality is not None else "native",
                        mutation_lease=options.clock_lease,
                        stop_intent=options.stop_intent,
                        battery_observer=self._observe_public_battery,
                    ),
                )

            await run_telemetry()
            return "completed"
        except asyncio.CancelledError:
            raise
        except FatalInternalAudioStorageError:
            raise
        except Exception as error:  # noqa: BLE001 - optional telemetry
            await report_session_error(options.activity, "telemetry", error, self.run.runtime)
            return "degraded"

    async def _refresh_battery(self, session: RingSession, info: RingInfo, phase: SessionPhaseState) -> None:
        options = self.run.options
        if options.operational is None and self.run.callbacks.observe_public_battery is None:
            return
        emitter = quality_aware_operational_emitter(
            options.operational or (lambda _event: None), phase.quality, options.quality_metrics, options.host_time
        )
        try:
            if options.stop_intent is not None:
                options.stop_intent.check()
            operation_timeout = min(
                options.config.telemetry.optional_operation_timeout_seconds,
                options.config.retry.presence_preflight_budget_seconds,
            )
            if options.stop_intent is None:
                await collect_battery_observation(
                    session,
                    info,
                    emitter,
                    operation_timeout=operation_timeout,
                    observe_battery=self._observe_public_battery,
                )
            else:
                await collect_battery_observation(
                    session,
                    info,
                    emitter,
                    operation_timeout=operation_timeout,
                    stop_intent=options.stop_intent,
                    observe_battery=self._observe_public_battery,
                )
        except asyncio.CancelledError:
            raise
        except FatalInternalAudioStorageError:
            raise
        except Exception as error:  # noqa: BLE001 - battery refresh is optional
            await report_session_error(options.activity, "telemetry", error, self.run.runtime)

    def _observe_public_battery(self, percent: int) -> None:
        callback = self.run.callbacks.observe_public_battery
        if callback is not None:
            callback(percent, utc_timestamp(self.run.options.host_time()))


async def recoverable_session_outcome(
    session: RingSession | None,
    phase: SessionPhase,
    error: BaseException,
    options: OpportunisticOptions,
    runtime: CaptureRuntimePort,
) -> str:
    await report_session_error(options.activity, phase, error, runtime)
    outcome = session_retry_outcome(error, session is not None, is_device_busy=runtime.is_device_busy_error)
    if outcome is None:
        await report_activity(options.activity, "fatal")
        raise error
    if (
        session is not None
        and phase == "read/reconcile"
        and not isinstance(error, collector.TransferInterruptedError | collector.FramingRecoveryDeferredError)
    ):
        await stop_after_interruption(session, options.timeouts.info)
    return outcome


async def teardown_was_interrupted(  # noqa: PLR0913 - close receipt belongs at the physical-session boundary
    context: AbstractAsyncContextManager[RingSession],
    primary: BaseException | None,
    timeout: float,
    activity: ActivityCallback | None,
    runtime: CaptureRuntimePort,
    *,
    on_transport_closed: Callable[[], None] | None = None,
) -> bool:
    secondary: list[BaseException] = []
    try:
        await exit_context(context, primary, timeout, secondary)
    except asyncio.CancelledError:
        raise
    except BaseException as error:
        await report_session_error(activity, "teardown", error, runtime)
        if retryable_for_runtime(error, runtime):
            return True
        if primary is None:
            await report_activity(activity, "fatal")
        raise
    for error in secondary:
        await report_session_error(activity, "teardown", error, runtime)
    if on_transport_closed is not None and not secondary:
        try:
            on_transport_closed()
        except Exception as error:  # noqa: BLE001 - fencing failure keeps clock reconciliation conservative
            await report_session_error(activity, "teardown", error, runtime)
    return False


async def stop_after_interruption(session: RingSession, timeout: float) -> None:
    with suppress(Exception):
        await bounded(session.write_control(encode_stop_command()), timeout)


__all__ = [
    "ActivityCallback",
    "ActivityEvent",
    "ConnectedStep",
    "InfoReader",
    "OpportunisticOptions",
    "OpportunisticSyncError",
    "PresenceSchedulerPort",
    "RetryPolicy",
    "SessionLifecycle",
    "SessionLifecycleCallbacks",
    "SessionLifecycleRun",
    "SessionPhase",
    "SessionPhaseState",
    "SessionProvider",
    "StorageNotReadySessionError",
    "bounded",
    "cancel_task",
    "exit_context",
    "joined_to_thread",
    "recoverable_session_outcome",
    "remaining_budget",
    "report_activity",
    "report_cooldown_started",
    "report_finalization_error",
    "report_session_error",
    "sanitize_error_message",
    "session_error_cause",
    "session_retry_outcome",
    "sleep",
    "stop_after_interruption",
    "storage_not_ready_delay",
    "teardown_was_interrupted",
    "validate_policy",
    "validate_presence_policy",
]

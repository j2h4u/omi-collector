"""Startup recovery and cooperative quarantine maintenance for capture runs."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from enum import Enum
from threading import Event
from time import monotonic
from typing import Protocol

from ...config import CLEANUP_INTERVAL_SECONDS, DEFAULT_CONFIG, CollectorConfig
from ..domain.quarantine_machine import (
    QuarantineAction,
    QuarantineEvent,
    QuarantineState,
)
from ..domain.quarantine_machine import (
    transition as quarantine_transition,
)
from ..domain.ring_protocol import RECORD_SIZE
from .maintenance_backoff import (
    CleanupEvent,
    CleanupPhase,
    CleanupState,
    cleanup_transition,
    next_quarantine_retry,
)
from .owned_work import join_owned, joined_to_thread
from .ports import (
    AttemptDescriptorShape,
    CaptureRuntimePort,
    DurablePrefixShape,
    PublicationOutcomeShape,
    RecoveryShape,
    StagingPort,
)
from .presence import PresenceEnd, PresenceWake
from .publication_supervisor import PublicationTaskSupervisor
from .session_policy import ActivityCallback, OpportunisticSyncError
from .session_reporting import report_activity
from .storage_fault import FatalInternalAudioStorageError
from .visit_machine import RecoveryDisposition


class PresenceWaiterPort(Protocol):
    """The maintenance race owns only permit acquisition and fail-closed close."""

    async def wait_for_attempt(self) -> PresenceWake | PresenceEnd: ...

    async def close(self) -> None: ...


@dataclass(frozen=True, slots=True)
class PendingStartupState:
    """Validated restart state bound before the first provider attempt.

    ``pending`` being ``None`` is a completed, valid startup result,
    not an indication that startup preparation has not happened yet.
    """

    pending: AttemptDescriptorShape | None
    durable_next: int | None
    disposition: RecoveryDisposition = "empty"


class _SalvageResult(Enum):
    CONTINUE = "continue"
    RETRY = "retry"
    DEFER = "defer"


class QuarantineMaintenance:
    """Own restart evidence, quarantine salvage, and presence coordination."""

    def __init__(
        self,
        staging: StagingPort,
        activity: ActivityCallback | None,
        runtime: CaptureRuntimePort,
        *,
        config: CollectorConfig = DEFAULT_CONFIG,
    ) -> None:
        self._staging = staging
        self._activity = activity
        self._runtime = runtime
        self._config = config
        self._startup_state: PendingStartupState | None = None
        self._startup_state_bound = False
        self._maintenance_not_before = 0.0
        self._cleanup_state = CleanupState(CleanupPhase.WAITING, monotonic() + CLEANUP_INTERVAL_SECONDS)
        self._quarantine_retry_not_before = 0.0
        self._quarantine_retry_number = 0
        self._publication_supervisor = PublicationTaskSupervisor(
            staging,
            runtime,
            run_publication=lambda: self._recover_and_publish(),
            on_arm_timer=lambda: self._arm_publication_timer(),
        )

    @property
    def _publication_retry_handle(self) -> asyncio.TimerHandle | None:
        return self._publication_supervisor.retry_handle

    @property
    def _publication_retry_task(self) -> asyncio.Task[PublicationOutcomeShape] | None:
        return self._publication_supervisor.retry_task

    @property
    def _publication_fatal(self) -> FatalInternalAudioStorageError | None:
        return self._publication_supervisor.fatal_error

    @property
    def _publication_fatal_event(self) -> asyncio.Event:
        return self._publication_supervisor.fatal_event

    def _raise_publication_fatal(self) -> None:
        self._publication_supervisor.raise_fatal()

    def record_storage_fatal(self, error: FatalInternalAudioStorageError) -> None:
        """Wake the owner when an auxiliary writer observes corrupt SQLite."""
        self._publication_supervisor.record_storage_fatal(error)

    async def prepare_pending_startup(self) -> PendingStartupState:
        """Inspect and validate restart evidence exactly once."""
        if self._startup_state is not None:
            return self._startup_state

        await self._recover_and_publish()

        prefix, orphaned = await joined_to_thread(self._staging.inspect_recovery)
        if prefix:
            state = PendingStartupState(None, None, "needs_interrupted_close")
            self._startup_state = state
            return state

        state = await self.reload_pending(orphaned=orphaned)
        self._startup_state = state
        return state

    async def reload_pending(self, *, orphaned: bool = False) -> PendingStartupState:
        """Validate any resumable source without running startup publication."""
        try:
            pending = await self._pending_descriptor()
        except OpportunisticSyncError as error:
            await self._quarantine_pending(str(error), original_error=error)
            pending = None
        except Exception as error:
            if not self._runtime.is_staging_error(error):
                raise
            await self._quarantine_pending(str(error), original_error=error)
            pending = None
        if pending is None:
            disposition: RecoveryDisposition = "needs_interrupted_close" if orphaned else "empty"
            state = PendingStartupState(None, None, disposition)
        else:
            try:
                durable_next = await self._validate_pending_evidence(pending)
            except Exception as error:
                if not self._runtime.is_staging_error(error):
                    raise
                await self._quarantine_pending(str(error), original_error=error)
                state = PendingStartupState(None, None, "empty")
            else:
                state = PendingStartupState(pending, durable_next, "resumable")

        return state

    def invalidate_startup_state(self) -> None:
        """Force the next machine recovery inspection to reread local evidence."""
        self._startup_state = None
        self._startup_state_bound = False

    async def _recover_and_publish(self) -> PublicationOutcomeShape:
        return await self._publication_supervisor.recover_and_publish()

    async def ensure_publication_ready(self) -> None:
        """Run one bounded local recovery attempt without blocking BLE forever."""
        await self._recover_and_publish()

    def schedule_publication_retry(self) -> None:
        """Dispatch the canonical owner after a durable input event."""
        self._publication_supervisor.schedule_retry()

    def _arm_publication_timer(self) -> None:
        self._publication_supervisor.arm_timer()

    async def enter_capture_priority(self) -> None:
        """Stop background publication and revoke stale drain permission before capture."""
        await self._publication_supervisor.enter_capture_priority()

    async def exit_capture_priority(self) -> None:
        """Release foreground priority and resume one deferred publication."""
        await self._publication_supervisor.exit_capture_priority()

    async def close(self) -> None:
        """Cancel and join local publication retry work before loop shutdown."""
        await self._publication_supervisor.close()

    async def run_once(self, should_defer: Callable[[], bool]) -> None:
        """Run one cooperative terminal sweep and quarantine salvage pass."""
        if not self._maintenance_due(should_defer):
            return
        await self._begin_cleanup_window(should_defer)
        if should_defer():
            return
        outcome = await self._recover_and_publish()
        while self._staging.publication_followup_due() and not self._cleanup_should_defer(should_defer):
            outcome = await self._recover_and_publish()
        if should_defer():
            self._defer_cleanup_window()
            return
        if self._cleanup_state.phase is CleanupPhase.PUBLICATION:
            if getattr(outcome, "state", None) == "blocked" or self._cleanup_should_defer(should_defer):
                self._defer_cleanup_window()
            else:
                self._cleanup_state = cleanup_transition(self._cleanup_state, CleanupEvent.ADVANCE, monotonic())
                await self._run_cleanup_window(should_defer)
        if should_defer():
            return
        await self._refresh_utc_projection()
        if should_defer():
            return
        if not self._salvage_due(should_defer):
            return
        await self._salvage_quarantine(should_defer)

    async def _begin_cleanup_window(self, should_defer: Callable[[], bool]) -> None:
        if self._cleanup_state.phase is not CleanupPhase.WAITING:
            self._defer_cleanup_window()
        self._cleanup_state = cleanup_transition(self._cleanup_state, CleanupEvent.WAKE, monotonic())
        self._raise_publication_fatal()
        if self._cleanup_state.phase is CleanupPhase.ACK:
            await self._run_cleanup_window(should_defer)

    def _cleanup_should_defer(self, should_defer: Callable[[], bool]) -> bool:
        return (
            should_defer()
            or self._staging.publication_maintenance_interrupted()
            or (self._cleanup_state.phase is not CleanupPhase.WAITING and monotonic() >= self._cleanup_state.deadline)
        )

    def _defer_cleanup_window(self) -> None:
        if self._cleanup_state.phase is not CleanupPhase.WAITING:
            self._cleanup_state = cleanup_transition(self._cleanup_state, CleanupEvent.DEFER, monotonic())

    async def _owned_cleanup_effect[T](self, effect: Callable[..., T], should_defer: Callable[[], bool]) -> T:
        return await self._publication_supervisor.run_background_effect(effect, should_defer)

    async def _run_cleanup_window(self, should_defer: Callable[[], bool]) -> None:
        def deferred() -> bool:
            return self._cleanup_should_defer(should_defer)

        while self._cleanup_state.phase not in {CleanupPhase.WAITING, CleanupPhase.PUBLICATION}:
            if deferred():
                self._defer_cleanup_window()
                return
            try:
                effect_defer = (
                    (lambda: should_defer() or self._staging.publication_maintenance_interrupted())
                    if self._cleanup_state.phase is CleanupPhase.VACUUM
                    else deferred
                )
                completed = await self._run_cleanup_phase(effect_defer)
            except FatalInternalAudioStorageError:
                raise
            except Exception as error:  # noqa: BLE001 - preserve cleanup debt and retry next window
                self._runtime.debug_exception("hourly_cleanup_failed", error)
                self._defer_cleanup_window()
                return
            if not completed:
                self._defer_cleanup_window()
                return
            if deferred():
                self._defer_cleanup_window()
                return
            self._cleanup_state = cleanup_transition(self._cleanup_state, CleanupEvent.ADVANCE, monotonic())

    async def _run_cleanup_phase(self, should_defer: Callable[[], bool]) -> bool:
        phase = self._cleanup_state.phase
        if phase is CleanupPhase.ACK:
            await self._owned_cleanup_effect(self._staging.retire_acknowledged_ready, should_defer)
        elif phase is CleanupPhase.RAW:
            while not should_defer():
                progressed = await self._owned_cleanup_effect(self._staging.retire_covered_raw_page, should_defer)
                if not progressed:
                    break
                await asyncio.sleep(0)
        elif phase is CleanupPhase.EXPIRY:
            return await self._sweep_terminal_quarantine(should_defer)
        elif phase is CleanupPhase.VACUUM:
            outcome = await self._owned_cleanup_effect(self._staging.compact_after_cleanup, should_defer)
            if self._staging.publication_retry_schedule() is not None:
                self._arm_publication_timer()
            if outcome is not None and outcome.reason != "compaction_done":
                self._runtime.debug_event("hourly_compaction_deferred", reason=outcome.reason)
                return False
        return True

    def _maintenance_due(self, should_defer: Callable[[], bool]) -> bool:
        if should_defer():
            return False
        now = monotonic()
        if now < self._maintenance_not_before:
            return False
        self._maintenance_not_before = now + self._config.retry.maintenance_interval_seconds
        return True

    def _salvage_due(self, should_defer: Callable[[], bool]) -> bool:
        if should_defer():
            return False
        return monotonic() >= self._quarantine_retry_not_before

    async def _refresh_utc_projection(self) -> None:
        try:
            await joined_to_thread(self._staging.refresh_utc_projection)
        except FatalInternalAudioStorageError:
            raise
        except Exception as error:  # noqa: BLE001 - projection is retryable idle metadata
            self._runtime.debug_exception("utc_projection_refresh_failed", error)

    async def _sweep_terminal_quarantine(self, should_defer: Callable[[], bool]) -> bool:
        while not should_defer():
            try:
                result = await self._owned_cleanup_effect(self._staging.sweep_terminal_quarantine, should_defer)
            except FatalInternalAudioStorageError:
                raise
            except Exception as error:  # noqa: BLE001 - expiry failures preserve evidence
                if not self._runtime.is_device_busy_error(error):
                    self._runtime.debug_exception("terminal_quarantine_sweep_failed", error)
                return False
            for source_id in result.removed_source_ids:
                self._runtime.debug_event("terminal_quarantine_deleted", source=source_id)
            if not result.progressed:
                return True
            await asyncio.sleep(0)
        return False

    async def _salvage_quarantine(self, should_defer: Callable[[], bool]) -> None:
        try:
            sources = await joined_to_thread(
                self._staging.quarantined_attempts,
                should_defer=should_defer,
            )
        except FatalInternalAudioStorageError:
            raise
        except Exception as error:  # noqa: BLE001 - no unsafe inference from unreadable quarantine
            self._runtime.debug_exception("quarantine_scan_failed", error)
            return
        failed = False
        for source in sources:
            if should_defer():
                return
            result = await self._salvage_quarantined_prefix(source, should_defer)
            if result is _SalvageResult.DEFER:
                return
            if result is _SalvageResult.RETRY and not failed:
                failed = True
                self._quarantine_retry_not_before, self._quarantine_retry_number = next_quarantine_retry(
                    self._config.retry.quarantine_publish_backoff_seconds,
                    self._quarantine_retry_number,
                    monotonic(),
                )
        if not failed:
            self._quarantine_retry_number = 0
            self._quarantine_retry_not_before = 0.0

    async def quarantine_attempt_source(self, attempt_id: str) -> None:
        """Move a discontinuous source aside without diagnostic metadata."""
        await joined_to_thread(self._staging.quarantine_attempt_source, attempt_id)
        await report_activity(self._activity, "evidence_quarantined")
        await self._recover_and_publish()

    async def wait_for_presence_attempt(
        self,
        presence: PresenceWaiterPort,
        bind_startup_state: Callable[[PendingStartupState], None],
    ) -> PresenceWake | PresenceEnd:
        """Race scanning with maintenance while joining both scoped tasks.

        Startup inspection, validation, quarantine, and state binding are never
        deferred. Terminal sweeps and salvage yield to a fresh presence wake.
        """
        defer_requested = Event()
        presence_task = asyncio.create_task(presence.wait_for_attempt())
        fatal_task = asyncio.create_task(self._publication_fatal_event.wait())
        maintenance_task: asyncio.Task[None] | None = None
        primary: BaseException | None = None
        permit_returned = False
        try:
            # Give the scheduler its first turn so scanner startup begins before
            # any filesystem maintenance is scheduled.
            await asyncio.sleep(0)
            maintenance_task = asyncio.create_task(self._prepare_and_run(defer_requested, bind_startup_state))
            while True:
                if maintenance_task is None:
                    done, _ = await asyncio.wait(
                        {presence_task, fatal_task},
                        timeout=self._config.retry.maintenance_interval_seconds,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    self._raise_publication_fatal()
                    if presence_task in done:
                        wake = presence_task.result()
                        permit_returned = True
                        defer_requested.set()
                        await self._prepare_presence_wake(wake)
                        return wake
                    maintenance_task = asyncio.create_task(self.run_once(defer_requested.is_set))
                    continue

                done, _ = await asyncio.wait(
                    {presence_task, maintenance_task, fatal_task}, return_when=asyncio.FIRST_COMPLETED
                )
                self._raise_publication_fatal()
                if presence_task in done:
                    wake = presence_task.result()
                    permit_returned = True
                    defer_requested.set()
                    # A scanner wake is not permission to open BLE while local
                    # clock publication is still retrying.
                    await self._prepare_presence_wake(wake)
                    await join_owned(maintenance_task)
                    return wake
                maintenance_task.result()
                maintenance_task = None
        except BaseException as error:
            primary = error
            defer_requested.set()
            await self._join_after_presence_error(presence, presence_task, maintenance_task, permit_returned, error)
            raise
        finally:
            await self._join_fatal_wait(fatal_task, primary)
            # ``wait`` returns with one task complete, but always consume the
            # other result too. This keeps task identity scoped to this call.
            if primary is None and maintenance_task is not None:
                await asyncio.gather(presence_task, maintenance_task, return_exceptions=True)

    async def _join_after_presence_error(
        self,
        presence: PresenceWaiterPort,
        presence_task: asyncio.Task[PresenceWake | PresenceEnd],
        maintenance_task: asyncio.Task[None] | None,
        permit_returned: bool,
        error: BaseException,
    ) -> None:
        if isinstance(error, FatalInternalAudioStorageError):
            self.record_storage_fatal(error)
        try:
            await join_owned(
                self._join_presence_tasks(presence, presence_task, maintenance_task, permit_returned=permit_returned)
            )
        except BaseException as cleanup_error:
            self._raise_publication_fatal()
            if isinstance(error, asyncio.CancelledError) and not isinstance(
                cleanup_error, FatalInternalAudioStorageError
            ):
                raise error from None
            raise
        self._raise_publication_fatal()

    async def _join_fatal_wait(self, fatal_task: asyncio.Task[bool], primary: BaseException | None) -> None:
        fatal_task.cancel()
        try:
            await join_owned(asyncio.gather(fatal_task, return_exceptions=True))
        except asyncio.CancelledError:
            if isinstance(primary, FatalInternalAudioStorageError):
                raise primary from None
            self._raise_publication_fatal()
            raise

    async def _prepare_presence_wake(self, wake: PresenceWake | PresenceEnd) -> None:
        if isinstance(wake, PresenceWake):
            self._staging.publication_capture_intent()
        await self.ensure_publication_ready()

    async def _join_presence_tasks(
        self,
        presence: PresenceWaiterPort,
        presence_task: asyncio.Task[PresenceWake | PresenceEnd],
        maintenance_task: asyncio.Task[None] | None,
        *,
        permit_returned: bool,
    ) -> None:
        if not presence_task.done():
            presence_task.cancel()
        try:
            (presence_result,) = await asyncio.gather(presence_task, return_exceptions=True)
            if isinstance(presence_result, FatalInternalAudioStorageError):
                self.record_storage_fatal(presence_result)
            if maintenance_task is not None:
                try:
                    await maintenance_task
                except FatalInternalAudioStorageError as error:
                    self.record_storage_fatal(error)
                    raise
        finally:
            if permit_returned:
                try:
                    await presence.close()
                except FatalInternalAudioStorageError as error:
                    self.record_storage_fatal(error)
                    raise

    async def _prepare_and_run(
        self,
        defer_requested: Event,
        bind_startup_state: Callable[[PendingStartupState], None],
    ) -> None:
        state = await self.prepare_pending_startup()
        if not self._startup_state_bound:
            bind_startup_state(state)
            self._startup_state_bound = True
        await self.run_once(defer_requested.is_set)

    async def _pending_descriptor(self) -> AttemptDescriptorShape | None:
        pending = await joined_to_thread(self._staging.pending_attempts)
        descriptors = pending
        if len(descriptors) > 1:
            raise OpportunisticSyncError("multiple partial attempts block resume")
        return descriptors[0] if descriptors else None

    async def _validate_pending_evidence(self, descriptor: AttemptDescriptorShape) -> int:
        attempt = await joined_to_thread(self._staging.open_attempt, descriptor.attempt_id)
        try:
            recovery = await joined_to_thread(attempt.recover)
            prefix = await joined_to_thread(lambda: attempt.durable_prefix)
            return self._durable_sql_frontier(descriptor, recovery, prefix)
        finally:
            await joined_to_thread(attempt.close)

    @staticmethod
    def _durable_sql_frontier(
        descriptor: AttemptDescriptorShape, recovery: RecoveryShape, prefix: DurablePrefixShape
    ) -> int:
        if recovery.raw_bytes % RECORD_SIZE:
            raise OpportunisticSyncError("typed recovery returned an unaligned durable frontier")
        raw_records = recovery.raw_bytes // RECORD_SIZE
        if recovery.valid_records != raw_records or raw_records > descriptor.packet_count:
            raise OpportunisticSyncError("typed recovery returned inconsistent durable bounds")
        if (
            prefix.start_sequence != descriptor.start_sequence
            or prefix.record_count > recovery.valid_records
            or prefix.next_sequence != descriptor.start_sequence + prefix.record_count
        ):
            raise OpportunisticSyncError("verified prefix does not match retained recovery evidence")
        return prefix.next_sequence

    async def _salvage_quarantined_prefix(self, source: str, should_defer: Callable[[], bool]) -> _SalvageResult:
        source_state = await joined_to_thread(self._staging.quarantine_state, source)
        if source_state in {QuarantineState.PUBLISHED, QuarantineState.UNPROCESSABLE}:
            return _SalvageResult.CONTINUE
        recovery_event = {
            QuarantineState.RETRYABLE: QuarantineEvent.RECOVERED_RETRYABLE,
            QuarantineState.INVALID_EVIDENCE: QuarantineEvent.RECOVERED_INVALID,
        }[source_state]
        state = quarantine_transition(QuarantineState.RECOVERING, recovery_event).state
        try:
            admission = await joined_to_thread(
                self._runtime.admit_quarantined_prefix,
                source,
                self._staging,
                should_defer=should_defer,
            )
        except asyncio.CancelledError:
            quarantine_transition(state, QuarantineEvent.CANCEL)
            raise
        except FatalInternalAudioStorageError:
            raise
        except Exception as error:  # noqa: BLE001 - the runtime classifies supported salvage failures
            return await self._handle_quarantine_publish_error(source, state, error)
        self._runtime.debug_event(
            "quarantine_prefix_admitted",
            source=source,
            start_sequence=admission.start_sequence,
            next_sequence=admission.next_sequence,
            record_count=admission.record_count,
        )
        await report_activity(self._activity, "prefix_admitted")
        await self._recover_and_publish()
        return _SalvageResult.CONTINUE

    async def _handle_quarantine_publish_error(
        self,
        source: str,
        state: QuarantineState,
        error: Exception,
    ) -> _SalvageResult:
        kind = self._runtime.classify_quarantine_error(error)
        if kind is None:
            raise error
        if kind == "deferred":
            deferred = quarantine_transition(state, QuarantineEvent.DEFER)
            return _SalvageResult.DEFER if deferred.action is QuarantineAction.WAIT else _SalvageResult.CONTINUE
        retry = quarantine_transition(state, QuarantineEvent.RETRYABLE_FAILURE)
        if retry.action is not QuarantineAction.KEEP:
            return _SalvageResult.CONTINUE
        self._runtime.debug_exception("quarantine_prefix_publish_retryable", error, source=source)
        return _SalvageResult.RETRY

    async def _quarantine_pending(
        self,
        reason: str,
        *,
        original_error: BaseException | None = None,
    ) -> None:
        moved = await joined_to_thread(self._staging.quarantine_pending, reason)
        if not moved:
            if original_error is not None:
                raise original_error
            raise OpportunisticSyncError("unable to quarantine blocking evidence")
        await report_activity(self._activity, "evidence_quarantined")
        await self._recover_and_publish()

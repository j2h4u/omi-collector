"""Publication reducer loop, lock ownership, space cache, and compaction coordination."""

from __future__ import annotations

import errno
import os
import sqlite3
from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass
from pathlib import Path
from threading import Event, Lock
from time import monotonic
from typing import Literal, Protocol, cast

from ...config import CollectorConfig
from ..application.storage_fault import TransientInternalAudioStorageError
from ..domain.ready_machine import (
    CaptureBegin,
    CaptureEnd,
    Compacting,
    CompactionDue,
    CompactionFinished,
    Finished,
    InputChanged,
    PublicationAction,
    PublicationCommand,
    PublicationEvent,
    PublicationMode,
    PublicationResult,
    PublicationState,
    Quiesced,
    RetryWait,
    Running,
    Settled,
    Shutdown,
    TimerFired,
    Wake,
    publication_transition,
)
from .collector_state_db import StateDB, StateDBError
from .debug_logging import configure_debug_logging, debug_event
from .ready_bundles import (
    ReadyBundleError,
    ReadyOutcome,
    ReadyOutcomeState,
    ReadySpaceError,
)
from .sqlite_compaction import compaction_failure_outcome, pending_compaction_generation, vacuum_pending
from .staging_contract import DeviceAlreadyRunningError, FatalInternalAudioStorageError
from .staging_filesystem import DeviceLock, _never_defer

_UNKNOWN_REVISION = object()
_PUBLICATION_ERROR_PATH_LIMIT = 256


class DebugPublicationFailure(Protocol):
    """Callback signature for publication failure diagnostics."""

    def __call__(self, error: BaseException, *, phase: str, path: Path | None = None) -> None: ...


def log_terminal_publication_rejection(root: Path, phase: str, error: Exception) -> None:
    """Log redacted stack context once when a terminal bundle error blocks publication."""
    if isinstance(error, ReadyBundleError):
        logger = configure_debug_logging(root)
        logger.warning(
            "diagnostic",
            exc_info=error,
            extra={"debug_event": "ready_publication_failure", "debug_fields": {"phase": phase}},
        )


def debug_publication_failure(
    error: BaseException,
    *,
    phase: str,
    path: Path | None = None,
) -> None:
    """Emit structured, path-bounded diagnostics for transient publication failures."""
    filename: object = cast(object, error.filename) if isinstance(error, OSError) else None
    if filename is None and path is not None:
        filename = os.fspath(path)
    if isinstance(filename, bytes):
        filename = os.fsdecode(filename)
    diagnostic_path = filename[:_PUBLICATION_ERROR_PATH_LIMIT] if isinstance(filename, str) else None
    debug_event(
        "ready_publication_failure",
        phase=phase,
        error_type=type(error).__name__,
        errno=error.errno if isinstance(error, OSError) else None,
        path=diagnostic_path,
    )


def publication_io_reason(error: OSError | TransientInternalAudioStorageError) -> str:
    """Map retryable storage or OS exceptions to canonical publication reason codes."""
    if isinstance(error, TransientInternalAudioStorageError):
        return "publication_sqlite_busy"
    if error.errno in {errno.EACCES, errno.EPERM}:
        return "publication_access_denied"
    return "publication_io_error"


@dataclass(frozen=True, slots=True)
class PublicationHooks:
    """Host storage and effect hooks injected into ``PublicationCoordinator``."""

    get_config: Callable[[], CollectorConfig]
    has_root: Callable[[], bool]
    get_lock_path: Callable[[], Path]
    require_device_lock: Callable[[DeviceLock], None]
    device_lock: Callable[[str], AbstractContextManager[DeviceLock]]
    publish_unlocked: Callable[[], ReadyOutcome]
    revision: Callable[[], object]
    clock: Callable[[], float] = monotonic
    pending_compaction: Callable[[StateDB], int | None] = pending_compaction_generation
    run_vacuum: Callable[
        [StateDB, int, Event, Callable[[], bool]],
        Literal["done", "interrupted", "deferred", "parked"],
    ] = vacuum_pending
    statvfs_fn: Callable[[Path], os.statvfs_result] = os.statvfs
    debug_failure: DebugPublicationFailure = debug_publication_failure
    log_terminal_rejection: Callable[[Path, str, Exception], None] = log_terminal_publication_rejection
    dispatch_event: Callable[[PublicationEvent], PublicationCommand] | None = None
    available_compaction_space: Callable[[], int] | None = None


class PublicationCoordinator:
    """Own ``PublicationState`` reducer transitions, space probe cache, and compaction lock."""

    def __init__(self, state_db: StateDB, hooks: PublicationHooks) -> None:
        self._state_db = state_db
        self._hooks = hooks
        self._lock = Lock()
        self._state = PublicationState()
        self._compaction_interrupt = Event()
        self._compaction_parked: tuple[int, int] | None = None
        self._publication_space: tuple[object, tuple[tuple[Path, int], ...], int] | None = None
        self._input_epoch = 0

    @property
    def publication_space(self) -> tuple[object, tuple[tuple[Path, int], ...], int] | None:
        """Expose the cached space shortage requirement for diagnostics and tests."""
        with self._lock:
            return self._publication_space

    @property
    def compaction_interrupt(self) -> Event:
        """Expose the active cooperative compaction interrupt event."""
        return self._compaction_interrupt

    def apply_event(self, event: PublicationEvent) -> PublicationCommand:
        """Apply one reducer event directly under the coordinator lock."""
        with self._lock:
            self._state, command = publication_transition(self._state, event)
            return command

    def _emit(self, event: PublicationEvent) -> PublicationCommand:
        if self._hooks.dispatch_event is not None:
            return self._hooks.dispatch_event(event)
        return self.apply_event(event)

    def publish_ready(self, held_lease: DeviceLock | None = None) -> ReadyOutcome:
        """Publish a complete normalized view when an external publication boundary is configured."""
        if not self._hooks.has_root():
            return ReadyOutcome(ReadyOutcomeState.WAITING, reason="publication_unconfigured")
        command = self._emit(Wake(None, self._hooks.clock()))
        return self._execute_command(command, held_lease)

    def _outcome(self, command: PublicationCommand) -> ReadyOutcome:
        with self._lock:
            state = self._state
        if command.action is PublicationAction.ARM and command.deadline is not None:
            reason = (
                state.work.outcome.reason
                if isinstance(state.work, RetryWait) and isinstance(state.work.outcome, ReadyOutcome)
                else "publication_io_error"
            )
            return ReadyOutcome(
                ReadyOutcomeState.TRANSIENT,
                reason=reason,
                retry_after_seconds=max(0.0, command.deadline - self._hooks.clock()),
            )
        if state.mode is PublicationMode.CAPTURE:
            return ReadyOutcome(ReadyOutcomeState.WAITING, reason="capture_active")
        if state.mode is PublicationMode.CLOSED:
            return ReadyOutcome(ReadyOutcomeState.WAITING, reason="publication_closed")
        if isinstance(state.work, Settled) and isinstance(state.work.outcome, ReadyOutcome):
            if state.work.outcome.state is ReadyOutcomeState.PUBLISHED:
                return ReadyOutcome(ReadyOutcomeState.WAITING, reason="settled_input")
            return state.work.outcome
        return ReadyOutcome(ReadyOutcomeState.WAITING, reason="publication_active")

    def _check_input(self) -> ReadyOutcome | PublicationCommand:
        probe_error: OSError | TransientInternalAudioStorageError | None = None
        try:
            revision: object = self._hooks.revision()
        except (OSError, TransientInternalAudioStorageError) as error:
            self._hooks.debug_failure(error, phase="input_revision")
            revision = _UNKNOWN_REVISION
            probe_error = error
        command = self._emit(Wake(revision, self._hooks.clock()))
        if probe_error is not None and command.action is PublicationAction.RUN:
            return self._finish_publication(
                command,
                revision,
                ReadyOutcome(ReadyOutcomeState.TRANSIENT, reason=publication_io_reason(probe_error)),
            )
        return command

    def _execute_command(
        self,
        command: PublicationCommand,
        held_lease: DeviceLock | None,
        should_defer: Callable[[], bool] = _never_defer,
    ) -> ReadyOutcome:
        latest_published: ReadyOutcome | None = None
        result: ReadyOutcome | PublicationCommand = command
        while isinstance(result, PublicationCommand):
            command = result
            if command.action is PublicationAction.CHECK_INPUT:
                result = self._check_input()
            elif command.action is PublicationAction.RUN:
                if command.token is None:
                    raise RuntimeError("publication RUN command requires a token")
                outcome, revision = self._run_effect(command.token, held_lease)
                if outcome.state is ReadyOutcomeState.PUBLISHED:
                    latest_published = outcome
                result = self._finish_publication(command, revision, outcome, reprobe=revision is _UNKNOWN_REVISION)
            elif command.action is PublicationAction.COMPACT:
                result = self._run_compaction(command, held_lease, should_defer)
            else:
                result = self._outcome(command)
        if result.state in {ReadyOutcomeState.WAITING, ReadyOutcomeState.TRANSIENT} and latest_published is not None:
            return latest_published
        return result

    def _run_compaction(
        self,
        command: PublicationCommand,
        held_lease: DeviceLock | None,
        should_defer: Callable[[], bool],
    ) -> ReadyOutcome | PublicationCommand:
        if command.token is None:
            raise RuntimeError("publication COMPACT command requires a token")
        with self._lock:
            work = self._state.work
            admitted = (
                self._state.mode is PublicationMode.AVAILABLE
                and isinstance(work, Compacting)
                and work.token == command.token
            )
        if not admitted or not isinstance(work, Compacting):
            return ReadyOutcome(ReadyOutcomeState.WAITING, reason="capture_active")
        result = self._execute_vacuum(work.debt_generation, held_lease, should_defer)
        if result == "parked":
            self._compaction_parked = (work.debt_generation, self._available_space())
        elif result == "done":
            self._compaction_parked = None
        outcome = ReadyOutcome(
            ReadyOutcomeState.TRANSIENT if result == "deferred" else ReadyOutcomeState.WAITING,
            reason=f"compaction_{result}",
        )
        next_command = self._emit(
            CompactionFinished(
                work.token,
                work.debt_generation,
                work.revision,
                PublicationResult.SETTLED,
                self._hooks.clock(),
                self._hooks.get_config().retry.rapid_backoff,
            )
        )
        if next_command.action is PublicationAction.ARM:
            return outcome if work.publication_retry is not None else self._outcome(next_command)
        if next_command.action is PublicationAction.CHECK_INPUT:
            return next_command
        return outcome

    def _execute_vacuum(
        self,
        debt_generation: int,
        held_lease: DeviceLock | None,
        should_defer: Callable[[], bool],
    ) -> Literal["done", "interrupted", "deferred", "parked"]:
        try:
            if held_lease is None:
                with self._hooks.device_lock("ready_compaction"):
                    return self._hooks.run_vacuum(
                        self._state_db, debt_generation, self._compaction_interrupt, should_defer
                    )
            self._hooks.require_device_lock(held_lease)
            return self._hooks.run_vacuum(self._state_db, debt_generation, self._compaction_interrupt, should_defer)
        except FatalInternalAudioStorageError:
            raise
        except DeviceAlreadyRunningError as error:
            self._hooks.debug_failure(error, phase="ready_compaction")
            return "deferred"
        except (OSError, sqlite3.DatabaseError, StateDBError, TransientInternalAudioStorageError) as error:
            self._hooks.debug_failure(error, phase="ready_compaction")
            return compaction_failure_outcome(error, self._compaction_interrupt)

    def _run_effect(self, token: int, held_lease: DeviceLock | None) -> tuple[ReadyOutcome, object]:
        with self._lock:
            running = self._state.work
            input_epoch = self._input_epoch
            allowed = (
                self._state.mode is PublicationMode.AVAILABLE
                and isinstance(running, Running)
                and running.token == token
            )
        if not allowed or not isinstance(running, Running):
            return ReadyOutcome(ReadyOutcomeState.WAITING, reason="capture_active"), _UNKNOWN_REVISION
        blocked = self._probe_space(running)
        if blocked is not None:
            return blocked, running.revision
        return self._execute_effect(running, held_lease, input_epoch)

    def _execute_effect(
        self, running: Running, held_lease: DeviceLock | None, input_epoch: int
    ) -> tuple[ReadyOutcome, object]:
        phase = "publication_effect"
        outcome: ReadyOutcome | None = None
        try:
            if held_lease is None:
                with self._hooks.device_lock("ready_publication"):
                    outcome = self._hooks.publish_unlocked()
                    phase = "post_effect_revision"
                    revision = self._hooks.revision()
            else:
                self._hooks.require_device_lock(held_lease)
                outcome = self._hooks.publish_unlocked()
                phase = "post_effect_revision"
                revision = self._hooks.revision()
            return outcome, revision
        except ReadySpaceError as error:
            return self._space_failed(running, input_epoch, error)
        except FatalInternalAudioStorageError:
            raise
        except DeviceAlreadyRunningError as error:
            self._hooks.debug_failure(error, phase="device_lock", path=self._hooks.get_lock_path())
            return ReadyOutcome(ReadyOutcomeState.TRANSIENT, reason="publication_lock_busy"), running.revision
        except (OSError, TransientInternalAudioStorageError) as error:
            return self._io_failure(error, phase, outcome, running.revision)
        except Exception as error:
            if not isinstance(error, ReadyBundleError):
                logger = configure_debug_logging(self._state_db.path.parent)
                logger.exception(
                    "diagnostic",
                    extra={
                        "debug_event": "ready_publication_failure",
                        "debug_fields": {"phase": phase},
                    },
                )
            return self._unexpected_effect_failure(phase, error)

    def _unexpected_effect_failure(self, phase: str, error: Exception) -> tuple[ReadyOutcome, object]:
        try:
            revision = self._hooks.revision()
        except (OSError, TransientInternalAudioStorageError) as revision_error:
            if isinstance(error, ReadyBundleError):
                self._hooks.debug_failure(error, phase="publication_effect")
            self._hooks.debug_failure(revision_error, phase="post_effect_revision")
            return (
                ReadyOutcome(ReadyOutcomeState.TRANSIENT, reason=publication_io_reason(revision_error)),
                _UNKNOWN_REVISION,
            )
        self._hooks.log_terminal_rejection(self._state_db.path.parent, phase, error)
        reason = str(error) if isinstance(error, ReadyBundleError) else type(error).__name__
        return ReadyOutcome(ReadyOutcomeState.BLOCKED, reason=reason), revision

    def _io_failure(
        self,
        error: OSError | TransientInternalAudioStorageError,
        phase: str,
        outcome: ReadyOutcome | None,
        fallback: object,
    ) -> tuple[ReadyOutcome, object]:
        self._hooks.debug_failure(error, phase=phase)
        if phase == "post_effect_revision" and outcome is not None and outcome.state is ReadyOutcomeState.PUBLISHED:
            return outcome, _UNKNOWN_REVISION
        revision = self._failure_revision(fallback)
        return ReadyOutcome(ReadyOutcomeState.TRANSIENT, reason=publication_io_reason(error)), revision

    def _space_failed(self, running: Running, input_epoch: int, error: ReadySpaceError) -> tuple[ReadyOutcome, object]:
        revision = self._failure_revision(running.revision)
        with self._lock:
            if self._input_epoch == input_epoch and self._state.work == running:
                self._publication_space = (revision, error.requirements, input_epoch)
        return ReadyOutcome(ReadyOutcomeState.TRANSIENT, reason=str(error)), revision

    def _failure_revision(self, fallback: object) -> object:
        try:
            return self._hooks.revision()
        except OSError, TransientInternalAudioStorageError:
            return fallback

    def _probe_space(self, running: Running) -> ReadyOutcome | None:
        with self._lock:
            requirement = self._publication_space
            epoch = self._input_epoch
        if requirement is None:
            return None
        previous, requirements, input_epoch = requirement
        outcome = None
        if previous == running.revision and input_epoch == epoch:
            try:
                for path, required in requirements:
                    stat = self._hooks.statvfs_fn(path)
                    if stat.f_bavail * stat.f_frsize < required:
                        outcome = ReadyOutcome(
                            ReadyOutcomeState.TRANSIENT,
                            reason="insufficient filesystem space for typed ready publication",
                        )
                        break
            except OSError as error:
                outcome = ReadyOutcome(ReadyOutcomeState.TRANSIENT, reason=publication_io_reason(error))
        with self._lock:
            if self._input_epoch != epoch or self._state.work != running:
                return None
            if outcome is None:
                self._publication_space = None
            return outcome

    def _finish_publication(
        self,
        command: PublicationCommand,
        revision: object,
        outcome: ReadyOutcome,
        *,
        reprobe: bool = False,
    ) -> ReadyOutcome | PublicationCommand:
        if command.token is None:
            raise RuntimeError("publication finish command requires a token")
        result = {
            ReadyOutcomeState.TRANSIENT: PublicationResult.TRANSIENT,
        }.get(outcome.state, PublicationResult.SETTLED)
        next_command = self._emit(
            Finished(
                command.token,
                revision,
                outcome,
                result,
                self._hooks.clock(),
                self._hooks.get_config().retry.rapid_backoff,
                reprobe,
            )
        )
        if next_command.action is PublicationAction.CHECK_INPUT:
            return next_command
        if next_command.action is PublicationAction.ARM:
            return self._outcome(next_command)
        return outcome

    def _compact_after_publication(
        self,
        revision: object,
        held_lease: DeviceLock | None,
        should_defer: Callable[[], bool],
        *,
        after_cleanup: bool = False,
    ) -> ReadyOutcome | None:
        try:
            generation = self._hooks.pending_compaction(self._state_db)
        except FatalInternalAudioStorageError:
            raise
        except (OSError, ValueError, sqlite3.DatabaseError, StateDBError, TransientInternalAudioStorageError) as error:
            self._hooks.debug_failure(error, phase="compaction_probe")
            result = compaction_failure_outcome(error, self._compaction_interrupt)
            if result == "interrupted":
                return None
            state = ReadyOutcomeState.WAITING if result == "parked" else ReadyOutcomeState.TRANSIENT
            return ReadyOutcome(state, reason=f"compaction_{result}")
        if generation is None or self._compaction_interrupt.is_set() or should_defer():
            return None
        if self._compaction_parked is not None and self._compaction_parked[0] == generation:
            available = self._available_space()
            required_release = 1 if after_cleanup else max(self._state_db.path.stat().st_size, 1)
            if available < self._compaction_parked[1] + required_release:
                return ReadyOutcome(ReadyOutcomeState.WAITING, reason="compaction_parked")
        compact = self._emit(CompactionDue(revision, generation))
        if compact.action is PublicationAction.COMPACT:
            return self._execute_command(compact, held_lease, should_defer)
        return None

    def _available_space(self) -> int:
        if self._hooks.available_compaction_space is not None:
            return self._hooks.available_compaction_space()
        return self.available_compaction_space()

    def available_compaction_space(self) -> int:
        """Return available bytes on the state database filesystem for compaction."""
        try:
            stat = self._hooks.statvfs_fn(self._state_db.path.parent)
        except OSError:
            return -1
        return stat.f_bavail * stat.f_frsize

    def compact_after_cleanup(self, *, should_defer: Callable[[], bool]) -> ReadyOutcome | None:
        """Attempt one due compaction after the scheduled cleanup phases."""
        if not self._hooks.has_root() or should_defer():
            return None
        return self._compact_after_publication(self._hooks.revision(), None, should_defer, after_cleanup=True)

    def retry_schedule(self) -> tuple[int, float] | None:
        """Project the current reducer-owned deadline for the async timer handle."""
        with self._lock:
            state = self._state
            if state.mode is PublicationMode.AVAILABLE and isinstance(state.work, RetryWait):
                return state.generation, state.work.deadline
        return None

    def followup_due(self) -> bool:
        """Report a reducer-issued input check that has not been consumed."""
        if not self._hooks.has_root():
            return False
        with self._lock:
            state = self._state
            return state.mode is PublicationMode.AVAILABLE and state.needs_check

    def wake_admitted(self) -> bool:
        """Report whether durable publication wakes are currently admitted."""
        with self._lock:
            return self._hooks.has_root() and self._state.mode is PublicationMode.AVAILABLE

    def timer_fired(self, generation: int, deadline: float) -> bool:
        """Advance the reducer when the scheduled publication retry timer fires."""
        command = self._emit(TimerFired(generation, deadline, self._hooks.clock()))
        return command.action is PublicationAction.CHECK_INPUT

    def capture_begin(self) -> None:
        """Interrupt compaction and transition the reducer into capture priority."""
        self._compaction_interrupt.set()
        self._emit(CaptureBegin())

    def capture_intent(self) -> None:
        """Interrupt compaction before readiness or a pending presence join."""
        self._compaction_interrupt.set()

    def maintenance_interrupted(self) -> bool:
        """Expose capture intent to cooperative maintenance effects."""
        return self._compaction_interrupt.is_set()

    def quiesced(self) -> None:
        """Mark active background publication work quiesced for capture."""
        self._emit(Quiesced())

    def capture_end(self) -> bool:
        """Release capture priority and report whether an input check is due."""
        command = self._emit(CaptureEnd())
        self._compaction_interrupt = Event()
        return command.action is PublicationAction.CHECK_INPUT

    def shutdown(self) -> None:
        """Interrupt compaction and shut down the publication reducer."""
        self._compaction_interrupt.set()
        self._emit(Shutdown())

    def input_changed(self) -> bool:
        """Invalidate cached space failures and record a durable input change."""
        with self._lock:
            self._input_epoch += 1
            self._publication_space = None
            self._state, command = publication_transition(self._state, InputChanged())
        return command.action is PublicationAction.CHECK_INPUT

    def is_available(self) -> bool:
        """Report whether the reducer is currently in AVAILABLE mode."""
        with self._lock:
            return self._state.mode is PublicationMode.AVAILABLE

    def recover_and_publish(self) -> ReadyOutcome:
        """Replay native durable clock evidence and publish without a BLE connection."""
        if not self._hooks.has_root():
            return ReadyOutcome(ReadyOutcomeState.WAITING, reason="publication_unconfigured")
        return self.publish_ready()

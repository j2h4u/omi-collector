"""Pure retry, error-classification, and policy calculations for physical sessions."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable, Mapping
from contextlib import AbstractAsyncContextManager
from dataclasses import KW_ONLY, dataclass
from typing import Literal, Protocol, cast

from ...config import DEFAULT_CONFIG, CollectorConfig, RetryConfig
from ..domain.ring_protocol import RECORD_SIZE, STATUS_STORAGE_NOT_READY, RingInfo
from . import collector
from .error_chain import error_chain_message
from .operational_telemetry import OperationalEmitter
from .ports import CaptureRuntimePort, ClockStatePort, PublicDrainPort, StorageLeaseFactory
from .presence import PresenceEnd, PresencePolicy, PresenceWake
from .presence_machine import AttemptOutcome
from .quality_metrics import QualityMetricsPort, SessionQuality
from .ring_transport import (
    CandidateUnavailableError,
    NotificationOverflowError,
    RingSession,
    RingTransportDisconnectedError,
    RingTransportUnavailableError,
)
from .stop_intent import StopIntent
from .storage_fault import TransientInternalAudioStorageError
from .visit_machine import RecoveryEnded


class OpportunisticSyncError(RuntimeError):
    """Base error for a fatal opportunistic collection mismatch."""


class StorageNotReadySessionError(OpportunisticSyncError):
    """The session exhausted bounded recovery for a remounting storage device."""


type SessionProvider = Callable[[object | None], AbstractAsyncContextManager[RingSession]]
type ActivityCallback = Callable[["ActivityEvent"], object]
type SessionPhase = Literal["connect", "preflight", "info", "telemetry", "read/reconcile", "advance", "teardown"]
type InfoReader = Callable[[RingSession], Awaitable[RingInfo]]
type ConnectedStep = Callable[
    [RingSession, RingInfo | None, InfoReader, "SessionPhaseState"], Awaitable[tuple[str | None, RingInfo | None]]
]


class PresenceSchedulerPort(Protocol):
    """The lifecycle's narrow ownership boundary for one issued permit."""

    @property
    def policy(self) -> PresencePolicy: ...

    @property
    def drained_cooldown_remaining_seconds(self) -> float: ...

    async def wait_for_attempt(self) -> PresenceWake | PresenceEnd: ...

    async def attempt_finished(self, outcome: AttemptOutcome) -> PresenceEnd | None: ...

    def resume_interrupted_visit(self) -> None: ...

    async def close(self) -> None: ...


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Bounded per-operation timings, never a global presence deadline."""

    backoff: tuple[float, ...] = DEFAULT_CONFIG.retry.rapid_backoff
    batch_records: int = DEFAULT_CONFIG.memory.arena_max_bytes // RECORD_SIZE
    stop_after_drained: bool = False
    _: KW_ONLY
    drain_cooldown_seconds: float = DEFAULT_CONFIG.presence.drain_cooldown_seconds
    arena_max_bytes: int = DEFAULT_CONFIG.memory.arena_max_bytes
    advance_enabled: bool = True

    def delay_for(self, retry_number: int) -> float:
        """Return the bounded backoff delay for the given retry attempt."""
        if not self.backoff:
            return 0.0
        return self.backoff[min(retry_number, len(self.backoff) - 1)]


@dataclass(frozen=True, slots=True)
class OpportunisticOptions:
    """Immutable configuration and port bundle for opportunistic collection."""

    timeouts: collector.TransferTimeouts
    policy: RetryPolicy = RetryPolicy()
    progress: collector.ProgressCallback | None = None
    activity: ActivityCallback | None = None
    operational: OperationalEmitter | None = None
    host_time: Callable[[], float] = time.time
    clock: Callable[[], float] = time.monotonic
    sleep: Callable[[float], object] = asyncio.sleep
    presence: PresenceSchedulerPort | None = None
    quality_metrics: QualityMetricsPort | None = None
    clock_state_store: ClockStatePort | None = None
    clock_lease: StorageLeaseFactory | None = None
    session_guard: Callable[[], AbstractAsyncContextManager[object]] | None = None
    phy_policy: str = "auto"
    config: CollectorConfig = DEFAULT_CONFIG
    stop_intent: StopIntent | None = None
    public_drain: PublicDrainPort | None = None


@dataclass(frozen=True, slots=True)
class ActivityEvent:
    """Low-volume lifecycle signal for operators; READ speed is a ProgressEvent."""

    state: str
    retry_seconds: float | None = None
    phase: SessionPhase | None = None
    error_type: str | None = None
    error_message: str | None = None
    reason: str | None = None
    duration_seconds: float | None = None
    next_attempt_in_seconds: float | None = None
    lock_context: Mapping[str, object] | None = None


@dataclass(slots=True)
class SessionPhaseState:
    """Mutable current phase and optional quality accumulator for one session."""

    value: SessionPhase
    quality: SessionQuality | None = None


def quality_terminal(
    outcome: str | None,
    teardown_error: bool,
    error: BaseException | None,
    runtime: CaptureRuntimePort,
) -> tuple[str, str]:
    """Classify terminal session outcome and failure class for quality metrics."""
    if isinstance(error, asyncio.CancelledError):
        return "cancelled", "cancelled"
    if error is not None:
        return ("retryable_error" if retryable_for_runtime(error, runtime) else "fatal_error"), "failed"
    if teardown_error:
        return "teardown_interrupted", "connected_interrupted"
    if outcome in {"drained", "collected"}:
        return "completed", outcome
    return "retryable_error", outcome or "interrupted"


def session_retry_outcome(
    error: BaseException,
    connected: bool,
    *,
    is_device_busy: Callable[[BaseException], bool] | None = None,
) -> str | None:
    """Return the retryable lifecycle outcome for an error, or None when fatal."""
    if not retryable(error, is_device_busy=is_device_busy):
        return None
    if isinstance(error, CandidateUnavailableError):
        return "candidate_unavailable"
    return "connected_interrupted" if connected else "retry"


def visit_recovery_end(end: PresenceEnd) -> RecoveryEnded:
    """Convert a validated presence end notification into a visit-machine event."""
    if end.reason not in {"absence", "recovery_exhausted"}:
        raise ValueError(f"unknown presence end reason: {end.reason}")
    return RecoveryEnded(cast(Literal["absence", "recovery_exhausted"], end.reason))


def wake_is_fresh(wake: PresenceWake, now: float, max_gap: float) -> bool:
    """Return whether a scanner wake was observed within the arrival budget."""
    return wake.observed_at is not None and now < wake.observed_at + max_gap


def retryable_for_runtime(error: BaseException, runtime: CaptureRuntimePort) -> bool:
    """Check error retryability using the runtime's device-busy predicate."""
    return retryable(error, is_device_busy=runtime.is_device_busy_error)


def storage_not_ready_ack(error: BaseException) -> collector.RingAcknowledgementError | None:
    """Unwrap a STORAGE_NOT_READY ring acknowledgement from known transport wrappers."""
    while True:
        if isinstance(error, collector.RingAcknowledgementError):
            return error if error.status == STATUS_STORAGE_NOT_READY else None
        if not isinstance(
            error,
            (collector.TransferInterruptedError, collector.AdvanceUncertainError, StorageNotReadySessionError),
        ):
            return None
        cause = error.__cause__
        if cause is None:
            return None
        error = cause


def retryable(
    error: BaseException,
    *,
    is_device_busy: Callable[[BaseException], bool] | None = None,
) -> bool:
    """Return whether an error allows another bounded physical-session attempt."""
    if is_device_busy is not None and is_device_busy(error):
        return True
    if isinstance(error, collector.RingAcknowledgementError):
        return error.status == STATUS_STORAGE_NOT_READY
    if isinstance(error, collector.TransferInterruptedError) and error.__cause__ is not None:
        return retryable(error.__cause__, is_device_busy=is_device_busy)
    return isinstance(
        error,
        (
            collector.CollectorTimeoutError,
            collector.FramingRecoveryDeferredError,
            collector.AdvanceUncertainError,
            StorageNotReadySessionError,
            NotificationOverflowError,
            RingTransportDisconnectedError,
            RingTransportUnavailableError,
            TransientInternalAudioStorageError,
            TimeoutError,
        ),
    )


def storage_not_ready_delay(retry_number: int, retry_config: RetryConfig = DEFAULT_CONFIG.retry) -> float:
    """Return the bounded backoff delay for repeated STORAGE_NOT_READY responses."""
    backoff = retry_config.storage_not_ready_backoff
    return backoff[min(retry_number, len(backoff) - 1)]


def session_error_cause(error: BaseException) -> BaseException:
    """Unwrap TransferInterruptedError wrappers to their underlying cause."""
    cause = error
    while isinstance(cause, collector.TransferInterruptedError) and cause.__cause__ is not None:
        cause = cause.__cause__
    return cause


def lock_context(error: BaseException) -> Mapping[str, object] | None:
    """Extract a serialized lock_context mapping from an error if present."""
    value = getattr(error, "lock_context", None)
    serializer = getattr(value, "as_dict", None)
    if not callable(serializer):
        return None
    result = cast(Callable[[], object], serializer)()
    return cast(Mapping[str, object], result) if isinstance(result, Mapping) else None


def sanitize_error_message(error: BaseException) -> str:
    """Return a bounded, operator-safe summary string for a session error."""
    if isinstance(error, collector.CollectorTimeoutError):
        return "operation timed out"
    if isinstance(error, collector.AdvanceUncertainError):
        return "advance acknowledgement uncertain"
    if isinstance(error, NotificationOverflowError):
        return "notification queue overflow"
    if isinstance(error, (RingTransportDisconnectedError, RingTransportUnavailableError)):
        return error_chain_message(error)
    return "session operation failed"


def validate_policy(
    policy: RetryPolicy, max_drain_cooldown_seconds: float = DEFAULT_CONFIG.presence.max_drain_cooldown_seconds
) -> None:
    """Validate that opportunistic retry and memory bounds are strictly positive."""
    if (
        not policy.backoff
        or policy.drain_cooldown_seconds <= 0
        or policy.drain_cooldown_seconds > max_drain_cooldown_seconds
    ):
        raise ValueError("opportunistic recovery policy values must be positive")
    if (
        policy.batch_records <= 0
        or policy.arena_max_bytes <= 0
        or policy.batch_records > policy.arena_max_bytes // RECORD_SIZE
    ):
        raise ValueError("opportunistic recovery policy values must be positive")
    if not isinstance(policy.advance_enabled, bool) or any(delay <= 0 for delay in policy.backoff):
        raise ValueError("opportunistic recovery policy values must be positive")


def validate_presence_policy(options: OpportunisticOptions) -> None:
    """Ensure opportunistic retry settings match the attached presence scheduler."""
    presence = options.presence
    if presence is None:
        return
    if (
        options.policy.backoff != presence.policy.rapid_backoff
        or options.policy.drain_cooldown_seconds != presence.policy.drain_cooldown_seconds
    ):
        raise ValueError("opportunistic and presence timing policies must match")

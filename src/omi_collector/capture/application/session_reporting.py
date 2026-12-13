"""Shared bounded-async, activity-reporting, and quality-reporting primitives."""

from __future__ import annotations

import asyncio
import inspect
import time
from collections.abc import Awaitable, Callable, Mapping
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from typing import Literal

from . import collector
from .operational_telemetry import OperationalEmitter
from .owned_work import invoke_owned, join_owned, joined_to_thread
from .ports import CaptureRuntimePort
from .quality_metrics import (
    AdvertisementMetric,
    ClockCorrectionMetric,
    QualityMetricsPort,
    SessionQuality,
    TransferSessionMetric,
    utc_timestamp,
)
from .ring_transport import RingSession
from .session_policy import (
    ActivityCallback,
    ActivityEvent,
    OpportunisticOptions,
    SessionPhase,
    lock_context,
    quality_terminal,
    sanitize_error_message,
    session_error_cause,
)
from .storage_fault import FatalInternalAudioStorageError


async def bounded[T](awaitable: Awaitable[T], timeout: float) -> T:
    """Await a coroutine or future with a positive timeout, cancelling on expiry."""
    if timeout <= 0:
        raise ValueError("transfer timeouts must be positive")
    task = asyncio.ensure_future(awaitable)
    try:
        done, _ = await asyncio.wait({task}, timeout=timeout)
    except asyncio.CancelledError:
        await cancel_task(task)
        raise
    if not done:
        await cancel_task(task)
        raise collector.CollectorTimeoutError("opportunistic operation timed out")
    return task.result()


async def exit_context(
    context: AbstractAsyncContextManager[RingSession],
    primary: BaseException | None,
    timeout: float,
    secondary: list[BaseException] | None = None,
) -> None:
    """Exit an async session context within a bounded timeout."""
    try:
        await bounded(
            context.__aexit__(
                type(primary) if primary is not None else None,
                primary,
                primary.__traceback__ if primary is not None else None,
            ),
            timeout,
        )
    except asyncio.CancelledError:
        raise
    except BaseException as error:
        if primary is None:
            raise
        if secondary is not None:
            secondary.append(error)


async def cancel_task[T](task: asyncio.Future[T]) -> None:
    """Cancel a task or future and join its owned completion."""
    task.cancel()
    await join_owned(asyncio.gather(task, return_exceptions=True))


def remaining_budget(deadline: float) -> float:
    """Return non-negative monotonic seconds left before a loop deadline."""
    return max(0.0, deadline - asyncio.get_running_loop().time())


async def sleep(sleep_fn: Callable[[float], object], delay: float) -> None:
    """Invoke a sync or async sleep function and await its result if awaitable."""
    result = sleep_fn(delay)
    if inspect.isawaitable(result):
        await result


async def report_activity(
    callback: ActivityCallback | None,
    state: str,
    retry_seconds: float | None = None,
    *,
    event: ActivityEvent | None = None,
) -> None:
    """Deliver a lifecycle activity event when an observer callback is configured."""
    if callback is None:
        return
    await invoke_owned(callback, event or ActivityEvent(state, retry_seconds))


async def report_cooldown_started(
    callback: ActivityCallback | None, duration_seconds: float, next_attempt_in_seconds: float
) -> None:
    """Emit a cooldown_started activity event after a clean drain."""
    await report_activity(
        callback,
        "cooldown_started",
        event=ActivityEvent(
            "cooldown_started",
            reason="clean_drain",
            duration_seconds=duration_seconds,
            next_attempt_in_seconds=next_attempt_in_seconds,
        ),
    )


async def report_session_error(
    callback: ActivityCallback | None,
    phase: SessionPhase,
    error: BaseException,
    runtime: CaptureRuntimePort,
) -> None:
    """Log debug details and emit a sanitized session_error activity event."""
    await invoke_owned(runtime.debug_exception, "session_error", error, phase=phase)
    cause = session_error_cause(error)
    await report_activity(
        callback,
        "session_error",
        event=ActivityEvent(
            "session_error",
            phase=phase,
            error_type=type(cause).__name__,
            error_message=sanitize_error_message(cause),
            lock_context=lock_context(cause),
        ),
    )


async def report_finalization_error(
    callback: ActivityCallback | None,
    operation: Literal["checkpoint", "close"],
    error: BaseException,
    runtime: CaptureRuntimePort,
) -> None:
    """Report teardown failures without allowing observability to skip close."""
    await invoke_owned(
        runtime.debug_exception, f"writer_{operation}_error", error, operation=operation, phase="teardown"
    )
    try:
        await report_activity(
            callback,
            f"writer_{operation}_error",
            event=ActivityEvent(
                f"writer_{operation}_error",
                phase="teardown",
                error_type=type(error).__name__,
                error_message=sanitize_error_message(error),
            ),
        )
    except Exception:  # noqa: BLE001 - a failing observer must not retain a writer lease
        return


def quality_aware_operational_emitter(
    emitter: OperationalEmitter,
    quality: SessionQuality | None,
    metrics: QualityMetricsPort | None = None,
    host_time: Callable[[], float] = time.time,
) -> OperationalEmitter:
    """Copy only the already-collected firmware dimension into session evidence."""

    def emit(event: Mapping[str, object]) -> object:
        emitted_event: Mapping[str, object] = event
        if quality is not None and event.get("event") == "pendant_observation":
            firmware = event.get("firmware")
            if isinstance(firmware, str):
                quality.firmware_version = firmware
            elif quality.firmware_version is not None:
                emitted_event = {**event, "firmware": quality.firmware_version}
        if quality is not None and metrics is not None:
            record_clock_correction(emitted_event, quality, metrics, host_time)
        return emitter(emitted_event)

    return emit


def record_clock_correction(
    event: Mapping[str, object],
    quality: SessionQuality,
    metrics: QualityMetricsPort,
    host_time: Callable[[], float],
) -> None:
    """Persist verified pendant clock-sync evidence without altering control flow."""
    drift = event.get("drift_seconds")
    target = event.get("target_epoch")
    boundary_min = event.get("boundary_sequence_min")
    boundary_max = event.get("boundary_sequence_max")
    if not (
        event.get("event") == "pendant_clock_sync"
        and event.get("outcome") == "verified"
        and isinstance(drift, float)
        and isinstance(target, int)
        and isinstance(boundary_min, int)
        and isinstance(boundary_max, int)
    ):
        return
    try:
        metrics.record_clock_correction(
            ClockCorrectionMetric(
                utc_timestamp(host_time()),
                quality.session_id,
                drift,
                target,
                boundary_min,
                boundary_max,
                metrics.release_version,
                metrics.source_revision,
                quality.firmware_version,
            )
        )
    except FatalInternalAudioStorageError:
        raise
    except Exception:  # noqa: BLE001 - metrics cannot stop audio capture
        return


async def _record_quality_metric(
    options: OpportunisticOptions,
    runtime: CaptureRuntimePort,
    event_type: str,
    record: Callable[[str], None],
) -> None:
    try:
        timestamp = utc_timestamp(await joined_to_thread(options.host_time))
        await joined_to_thread(record, timestamp)
    except FatalInternalAudioStorageError:
        raise
    except Exception as metrics_error:  # noqa: BLE001 - metrics cannot stop audio capture
        await invoke_owned(
            runtime.debug_exception,
            "quality_metrics_write_error",
            metrics_error,
            event_type=event_type,
        )


async def record_advertisement_quality(
    options: OpportunisticOptions,
    runtime: CaptureRuntimePort,
    quality: SessionQuality,
) -> None:
    """Persist scanner evidence immediately without delaying connection setup."""
    metrics = options.quality_metrics
    if metrics is None or quality.advertisement_rssi_dbm is None:
        return
    rssi_dbm = quality.advertisement_rssi_dbm

    def write(recorded_at: str) -> None:
        metrics.record_advertisement(
            AdvertisementMetric(
                recorded_at,
                quality.session_id,
                rssi_dbm,
                metrics.release_version,
                metrics.source_revision,
                quality.phy_policy,
            )
        )

    await _record_quality_metric(options, runtime, "advertisement_observation", write)


@dataclass(frozen=True, slots=True)
class SessionTerminalOutcome:
    """Observed session outcome inputs for quality-metric classification."""

    outcome: str | None
    teardown_error: bool = False
    error: BaseException | None = None


async def record_session_quality(
    options: OpportunisticOptions,
    runtime: CaptureRuntimePort,
    quality: SessionQuality,
    terminal: SessionTerminalOutcome,
) -> None:
    """Persist terminal transfer-session quality without altering capture flow."""
    metrics = options.quality_metrics
    if metrics is None or not quality.attempted_read:
        return
    termination_class, terminal_outcome = quality_terminal(
        terminal.outcome, terminal.teardown_error, terminal.error, runtime
    )

    def write(completed_at: str) -> None:
        metric = TransferSessionMetric(
            completed_at,
            quality.session_id,
            terminal_outcome,
            termination_class,
            quality.active_read_elapsed_ms,
            quality.requested_record_count,
            quality.received_raw_bytes,
            quality.submitted_raw_bytes,
            quality.written_raw_bytes,
            metrics.release_version,
            metrics.source_revision,
            quality.firmware_version,
            quality.phy_policy,
            quality.advertisement_rssi_dbm,
        )
        metrics.record_transfer_session(metric)

    await _record_quality_metric(options, runtime, "transfer_session", write)

"""Async interpreter for the pure presence scheduling policy.

Bluetooth lifecycle belongs here; product scheduling belongs exclusively to
``presence_machine``. Scanner generations are transport facts, never timer
epochs or product state.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import time
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass, field
from typing import Literal, Protocol, cast

from ...config import DEFAULT_CONFIG
from . import presence_machine as machine
from .ble_scan_health import ScanDeadline, ScanHealthMonitor, ScanRadioActivity
from .error_chain import error_chain_message
from .storage_fault import FatalInternalAudioStorageError

# Hard safety cap after the short transition timeout; this is not a BlueZ limit.
_SCAN_STOP_RECOVERY_SECONDS = 30.0
# A start that outlives its transition timeout is still the same pending operation; cancelling it
# would leave the scanner state uncertain, so it is joined for up to this long more instead.
_SCAN_START_RECOVERY_SECONDS = 30.0
_LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class PresenceAdvertisement:
    """One advisory scanner observation retaining only candidate and RSSI."""

    candidate: object = field(repr=False)
    rssi_dbm: int | None = None


PresenceCallback = Callable[[object], object]


class PresenceObserver(Protocol):
    """Minimal active-scan boundary used by the scheduler and tests."""

    async def start(self, callback: PresenceCallback) -> object:
        """Start active observation; callbacks are fresh scanner events only."""

    async def stop(self) -> object:
        """Stop observation and release scanner resources."""


@dataclass(frozen=True, slots=True)
class PresencePolicy:
    """Validated interpreter timings, expressed in seconds."""

    absence_seconds: float = DEFAULT_CONFIG.presence.absence_seconds
    scan_recheck_seconds: float = DEFAULT_CONFIG.presence.scan_recheck_seconds
    drain_cooldown_seconds: float = DEFAULT_CONFIG.presence.drain_cooldown_seconds
    arrival_stability_seconds: float = DEFAULT_CONFIG.presence.arrival_stability_seconds
    arrival_max_gap_seconds: float = DEFAULT_CONFIG.presence.arrival_max_gap_seconds
    scan_window_seconds: int = DEFAULT_CONFIG.presence.scan_window_seconds
    scan_pause_seconds: int = DEFAULT_CONFIG.presence.scan_pause_seconds
    rapid_backoff: tuple[float, ...] = DEFAULT_CONFIG.retry.rapid_backoff
    scan_transition_seconds: float = DEFAULT_CONFIG.presence.scan_transition_seconds
    scan_cancel_grace_min_seconds: float = DEFAULT_CONFIG.presence.scan_cancel_grace_min_seconds
    scan_cancel_grace_max_seconds: float = DEFAULT_CONFIG.presence.scan_cancel_grace_max_seconds
    scan_cancel_grace_fraction: float = DEFAULT_CONFIG.presence.scan_cancel_grace_fraction

    def __post_init__(self) -> None:
        if any(
            value <= 0
            for value in (
                self.absence_seconds,
                self.scan_recheck_seconds,
                self.drain_cooldown_seconds,
                self.arrival_stability_seconds,
                self.arrival_max_gap_seconds,
                self.scan_transition_seconds,
                self.scan_cancel_grace_min_seconds,
                self.scan_cancel_grace_max_seconds,
            )
        ):
            raise ValueError("presence policy bounds must be positive")
        if (
            isinstance(self.scan_window_seconds, bool)
            or not isinstance(self.scan_window_seconds, int)
            or self.scan_window_seconds <= 0
        ):
            raise ValueError("scan_window_seconds must be a positive integer")
        if (
            isinstance(self.scan_pause_seconds, bool)
            or not isinstance(self.scan_pause_seconds, int)
            or self.scan_pause_seconds < 0
        ):
            raise ValueError("scan_pause_seconds must be a non-negative integer")
        if self.scan_cancel_grace_min_seconds > self.scan_cancel_grace_max_seconds:
            raise ValueError("scan cancellation minimum must not exceed its maximum")
        if not 0 <= self.scan_cancel_grace_fraction <= 1:
            raise ValueError("scan cancellation fraction must be between zero and one")
        if not self.rapid_backoff or any(delay <= 0 for delay in self.rapid_backoff):
            raise ValueError("rapid retry delays must be positive")

    def machine_policy(self) -> machine.PresenceMachinePolicy:
        """Project validated runtime configuration into the pure policy."""
        return machine.PresenceMachinePolicy(
            absence_seconds=self.absence_seconds,
            scan_recheck_seconds=self.scan_recheck_seconds,
            drain_cooldown_seconds=self.drain_cooldown_seconds,
            rapid_backoff=self.rapid_backoff,
            arrival_stability_seconds=self.arrival_stability_seconds,
            arrival_max_gap_seconds=self.arrival_max_gap_seconds,
        )


@dataclass(frozen=True, slots=True)
class PresenceWake:
    """A redeemed attempt permit for the session lifecycle."""

    reason: str
    candidate: object | None = field(default=None, repr=False)
    observed_at: float | None = None
    advertisement_rssi_dbm: int | None = None


@dataclass(frozen=True, slots=True)
class PresenceEnd:
    """A completed interrupted visit that issued no GATT permit."""

    reason: Literal["absence", "recovery_exhausted"]


class PresenceScanTransitionError(RuntimeError):
    """A scanner transition remained live after bounded cancellation."""


class PresenceScanStopError(PresenceScanTransitionError):
    """The scanner could not be proven stopped before a GATT attempt."""


class PresenceScheduler:
    """Interpret immutable presence decisions without scanner/GATT overlap."""

    def __init__(
        self,
        observer: PresenceObserver,
        *,
        policy: PresencePolicy | None = None,
        scan_health: ScanHealthMonitor | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], object] = asyncio.sleep,
    ) -> None:
        self._observer = observer
        self._scan_health = scan_health
        self._policy = policy or PresencePolicy()
        self._machine_policy = self._policy.machine_policy()
        self._clock = clock
        self._sleep = sleep
        self._state: machine.PresenceState = machine.initial_state(clock(), self._machine_policy)
        self._advertisements: asyncio.Queue[tuple[int, machine.Advertisement]] = asyncio.Queue()
        self._changed = asyncio.Event()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._next_scanner_generation = 0
        self._active_scanner_generation: int | None = None
        self._scanner_transition_lock = asyncio.Lock()
        self._waiter_active = False
        self._force_stop_required = False
        self._scan_window_deadline: float | None = None
        self._scan_pause_until: float | None = None
        self._window_saw_radio: bool = False

    @property
    def policy(self) -> PresencePolicy:
        """Return the immutable timing policy shared with the coordinator."""
        return self._policy

    @property
    def drained_cooldown_remaining_seconds(self) -> float:
        """Return operator telemetry without exposing product state."""
        return machine.drained_cooldown_remaining_seconds(self._state, at=self._clock())

    def resume_interrupted_visit(self) -> None:
        """Arm startup absence recovery without starting a scanner or GATT attempt."""
        if isinstance(self._state, machine.Closed):
            raise RuntimeError("presence scheduler is closed")
        self._scan_pause_until = None
        self._apply(machine.ResumeInterruptedVisit(at=self._clock()))

    async def wait_for_attempt(self) -> PresenceWake | PresenceEnd:
        """Return a permit or close an interrupted visit without a permit."""
        if isinstance(self._state, machine.Closed):
            raise RuntimeError("presence scheduler is closed")
        if isinstance(self._state, machine.Attempting):
            raise RuntimeError("an attempt permit is already outstanding")
        if self._waiter_active:
            raise RuntimeError("only one presence waiter may be active")
        self._waiter_active = True
        self._loop = asyncio.get_running_loop()
        try:
            return await self._wait_for_attempt()
        except asyncio.CancelledError:
            await self._cancel_wait()
            raise
        finally:
            self._waiter_active = False

    async def attempt_finished(self, outcome: machine.AttemptOutcome) -> PresenceEnd | None:
        """Submit the single typed outcome for an outstanding permit."""
        try:
            result = self._apply(machine.AttemptFinished(at=self._clock(), outcome=outcome))
        except machine.UnexpectedAttemptOutcomeError as error:
            self._state = error.closed_state
            self._changed.set()
            await self._best_effort_stop(force=True)
            raise
        if isinstance(result.directive, machine.EndVisit):
            return PresenceEnd(result.directive.reason)
        if isinstance(result.directive, machine.Observe):
            self._scan_pause_until = None
            await self._start_scan()
        return None

    async def close(self) -> None:
        """Idempotently close product state and make one bounded stop attempt."""
        self._close_state()
        await self._best_effort_stop(force=self._force_stop_required)
        if self._scan_health is not None:
            await self._scan_health.flush_recovery()

    async def _wait_for_attempt(self) -> PresenceWake | PresenceEnd:
        while True:
            wake = await self._wait_for_attempt_step()
            if wake is not None:
                return wake

    async def _wait_for_attempt_step(self) -> PresenceWake | PresenceEnd | None:
        if isinstance(self._state, machine.Closed):
            raise RuntimeError("presence scheduler is closed")
        if not self._is_scan_paused():
            await self._start_scan()
        await self._flush_scan_recovery()
        if isinstance(self._state, machine.Closed):
            raise RuntimeError("presence scheduler is closed")
        advertisement = self._next_advertisement()
        if advertisement is not None:
            wake = await self._handle_advertisement(advertisement)
            if wake is not None:
                return wake
            return None
        if await self._pause_if_window_due():
            return None
        deadline = machine.armed_deadline(_waiting_state(self._state))
        if self._clock() >= deadline:
            return await self._handle_timer(deadline)
        wake = await self._wait_until_event(deadline)
        if wake is None:
            await self._flush_scan_recovery()
        return wake

    async def _flush_scan_recovery(self) -> None:
        if self._scan_health is not None:
            await self._scan_health.flush_recovery()

    async def _wait_until_event(self, deadline: float) -> PresenceWake | PresenceEnd | None:
        self._changed.clear()
        advertisement_task = asyncio.create_task(self._advertisements.get())
        wake_deadline = self._next_wake_deadline(deadline)
        timer_task = asyncio.create_task(self._sleep_until(wake_deadline))
        changed_task = asyncio.create_task(self._changed.wait())
        try:
            done, _ = await asyncio.wait(
                {advertisement_task, timer_task, changed_task}, return_when=asyncio.FIRST_COMPLETED
            )
            if advertisement_task in done:
                _, advertisement = advertisement_task.result()
                return await self._handle_advertisement(advertisement)
            if changed_task in done:
                return None
            await _cancel_task(advertisement_task)
            advertisement = self._next_advertisement()
            if advertisement is not None:
                return await self._handle_advertisement(advertisement)
            if await self._restart_silent_scan_or_pause():
                return None
            if self._clock() < deadline:
                return None
            return await self._handle_timer(deadline)
        finally:
            await _cancel_task(advertisement_task)
            await _cancel_task(timer_task)
            await _cancel_task(changed_task)

    async def _restart_silent_scan_or_pause(self) -> bool:
        """Restart a silent discovery session or apply the duty-cycle pause; report whether either happened."""
        if self._scan_health is not None:
            deadline = await self._scan_health.check_deadline(self._clock())
            # A live arrival keeps its scanner, exactly as it keeps the duty-cycle window open.
            if deadline is ScanDeadline.RECYCLE and not self._has_live_arrival():
                _LOGGER.warning("restarting the discovery session after all-device scan silence")
                await self._stop_scan()
                return True
        if await self._pause_if_window_due():
            return True
        if self._scan_pause_until is not None and self._clock() >= self._scan_pause_until:
            self._scan_pause_until = None
            return True
        return False

    def _next_wake_deadline(self, deadline: float) -> float:
        candidates = [deadline]
        if self._scan_health is not None and self._scan_health.next_deadline is not None:
            candidates.append(self._scan_health.next_deadline)
        if self._scan_pause_until is not None:
            candidates.append(self._scan_pause_until)
        pause_deadline = self._scan_pause_deadline()
        if pause_deadline is not None:
            candidates.append(pause_deadline)
        return min(candidates)

    def _is_scan_paused(self) -> bool:
        if self._scan_pause_until is None:
            return False
        if self._clock() >= self._scan_pause_until:
            self._scan_pause_until = None
            return False
        return True

    def _has_live_arrival(self) -> bool:
        if not isinstance(self._state, machine.Searching | machine.CoolingDown):
            return False
        if self._state.arrival_started_at is None or self._state.advertisement is None:
            return False
        return self._clock() < self._state.advertisement.observed_at + self._policy.arrival_max_gap_seconds

    def _duty_cycle_eligible(self) -> bool:
        return (
            self._policy.scan_pause_seconds > 0
            and self._active_scanner_generation is not None
            and isinstance(self._state, machine.Searching | machine.CoolingDown)
        )

    def _scan_pause_deadline(self) -> float | None:
        if not self._duty_cycle_eligible() or self._scan_window_deadline is None:
            return None
        if not self._window_saw_radio and self._scan_health is not None:
            health_deadline = self._scan_health.next_deadline
            if health_deadline is not None and health_deadline > self._scan_window_deadline:
                return None
        if isinstance(self._state, machine.Searching | machine.CoolingDown) and self._has_live_arrival():
            advertisement = self._state.advertisement
            if advertisement is not None:
                return max(self._scan_window_deadline, advertisement.observed_at + self._policy.arrival_max_gap_seconds)
        return self._scan_window_deadline

    async def _pause_if_window_due(self) -> bool:
        pause_deadline = self._scan_pause_deadline()
        if pause_deadline is None or self._clock() < pause_deadline or self._has_live_arrival():
            return False
        await self._pause_scan()
        return True

    async def _pause_scan(self) -> None:
        await self._stop_scan()
        if not isinstance(self._state, machine.Closed):
            self._scan_pause_until = self._clock() + self._policy.scan_pause_seconds

    async def _handle_advertisement(self, advertisement: machine.Advertisement) -> PresenceWake | PresenceEnd | None:
        result = self._apply(machine.AdvertisementObserved(advertisement, processed_at=self._clock()))
        return await self._redeem(result.directive)

    async def _handle_timer(self, deadline: float) -> PresenceWake | PresenceEnd | None:
        state = _waiting_state(self._state)
        result = self._apply(machine.TimerFired(at=self._clock(), deadline=deadline, timer_epoch=state.timer_epoch))
        return await self._redeem(result.directive)

    async def _redeem(self, directive: machine.PresenceDirective) -> PresenceWake | PresenceEnd | None:
        if not isinstance(directive, machine.EndVisit | machine.StopAndBeginAttempt):
            return None
        await self._stop_scan_or_close()
        if isinstance(directive, machine.EndVisit):
            return PresenceEnd(directive.reason)
        if not isinstance(self._state, machine.Attempting):
            raise RuntimeError("presence scheduler lost its outstanding attempt permit")
        return _wake(directive.trigger)

    async def _stop_scan_or_close(self) -> None:
        try:
            await self._stop_scan()
        except asyncio.CancelledError:
            await self._close_after_stop_failure()
            raise
        except Exception:
            await self._close_after_stop_failure()
            raise
        if isinstance(self._state, machine.Closed):
            raise RuntimeError("presence scheduler is closed")

    def _apply(self, event: machine.PresenceEvent) -> machine.TransitionResult:
        result = machine.transition(self._state, event, self._machine_policy)
        self._state = result.state
        self._changed.set()
        return result

    async def _start_scan(self) -> bool:
        async with self._scanner_transition_lock:
            return await self._start_scan_locked()

    async def _start_scan_locked(self) -> bool:
        if self._active_scanner_generation is not None:
            return True
        if isinstance(self._state, machine.Closed):
            return False
        generation = self._next_scanner_generation
        self._next_scanner_generation += 1
        self._active_scanner_generation = generation
        try:
            if self._scan_health is not None:
                await self._scan_health.prepare(generation)
            await _transition(
                self._observer.start(lambda observation: self._receive_advertisement(generation, observation)),
                policy=self._policy,
                operation="start",
                join_seconds=_SCAN_START_RECOVERY_SECONDS,
            )
        except asyncio.CancelledError, FatalInternalAudioStorageError:
            await self._cleanup_interrupted_start(generation)
            raise
        except PresenceScanTransitionError as error:
            try:
                await self._record_scan_start_failure(generation, error)
            finally:
                await self._cleanup_failed_start(hard=True)
            raise
        except Exception as error:  # noqa: BLE001 - a normal scanner-start refusal is soft
            try:
                await self._record_scan_start_failure(generation, error)
            finally:
                await self._cleanup_failed_start(hard=False)
            return False
        if isinstance(self._state, machine.Closed):
            await self._best_effort_stop_locked(force=True)
            return False
        started_at = self._clock()
        self._scan_window_deadline = started_at + self._policy.scan_window_seconds
        self._scan_pause_until = None
        self._window_saw_radio = False
        if self._scan_health is not None:
            self._scan_health.scan_started(generation, started_at)
        return True

    async def _cleanup_failed_start(self, *, hard: bool) -> None:
        self._active_scanner_generation = None
        self._discard_advertisements()
        if hard:
            self._force_stop_required = True
            self._close_state()
        else:
            self._interrupt_presence()
        await self._best_effort_stop_locked(force=True)

    async def _cleanup_interrupted_start(self, generation: int) -> None:
        try:
            await self._cleanup_failed_start(hard=False)
        finally:
            if self._scan_health is not None:
                await self._scan_health.scan_stopped(generation)

    async def _record_scan_start_failure(self, generation: int, error: Exception) -> None:
        self._active_scanner_generation = None
        if self._scan_health is not None:
            await self._scan_health.scan_start_failed(generation, error)

    async def _stop_scan(self, *, force: bool = False) -> None:
        async with self._scanner_transition_lock:
            await self._stop_scan_locked(force=force)

    async def _stop_scan_locked(self, *, force: bool) -> None:
        if self._active_scanner_generation is None and not force:
            return
        generation = self._active_scanner_generation
        self._active_scanner_generation = None
        self._scan_window_deadline = None
        self._window_saw_radio = False
        self._discard_advertisements()
        if self._scan_health is not None and generation is not None:
            self._scan_health.scan_stopping(generation)
        try:
            await _stop_observer(self._observer, self._policy, recover=not force)
        except asyncio.CancelledError:
            self._force_stop_required = True
            self._close_state()
            if self._scan_health is not None and generation is not None:
                await self._scan_health.scan_stopped(generation)
            raise
        except Exception as error:
            self._force_stop_required = True
            if self._scan_health is not None and generation is not None:
                await self._scan_health.scan_stop_failed(generation, error)
            message = str(error) if isinstance(error, PresenceScanTransitionError) else "presence scanner stop failed"
            raise PresenceScanStopError(message) from error
        self._force_stop_required = False
        if self._scan_health is not None and generation is not None:
            await self._scan_health.scan_stopped(generation)

    def _receive_advertisement(self, generation: int, observation: object) -> None:
        if isinstance(observation, ScanRadioActivity):
            loop = self._loop
            if loop is None:
                return
            try:
                callback_loop = asyncio.get_running_loop()
            except RuntimeError:
                loop.call_soon_threadsafe(self._receive_scan_radio_activity, generation, observation.observed_at)
                return
            if callback_loop is loop:
                self._receive_scan_radio_activity(generation, observation.observed_at)
            else:
                loop.call_soon_threadsafe(self._receive_scan_radio_activity, generation, observation.observed_at)
            return
        advertisement = (
            observation if isinstance(observation, PresenceAdvertisement) else PresenceAdvertisement(observation)
        )
        event = machine.Advertisement(
            candidate=advertisement.candidate,
            observed_at=self._clock(),
            rssi_dbm=advertisement.rssi_dbm,
        )
        if self._loop is not None:
            self._loop.call_soon_threadsafe(self._buffer_advertisement, generation, event)

    def _receive_scan_radio_activity(self, generation: int, observed_at: float) -> None:
        if generation != self._active_scanner_generation or isinstance(self._state, machine.Closed):
            return
        self._window_saw_radio = True
        if self._scan_health is not None and self._scan_health.radio_activity(generation, observed_at):
            self._changed.set()

    def _buffer_advertisement(self, generation: int, advertisement: machine.Advertisement) -> None:
        if generation != self._active_scanner_generation or isinstance(self._state, machine.Closed):
            return
        self._advertisements.put_nowait((generation, advertisement))

    def _next_advertisement(self) -> machine.Advertisement | None:
        while not self._advertisements.empty():
            generation, advertisement = self._advertisements.get_nowait()
            if generation == self._active_scanner_generation:
                return advertisement
        return None

    def _discard_advertisements(self) -> None:
        while not self._advertisements.empty():
            self._advertisements.get_nowait()

    def _interrupt_presence(self) -> None:
        if isinstance(self._state, machine.Closed | machine.Attempting):
            return
        self._apply(machine.ScannerInterrupted(at=self._clock()))

    async def _cancel_wait(self) -> None:
        try:
            await self._stop_scan()
            self._interrupt_presence()
        except asyncio.CancelledError:
            await self._close_after_stop_failure()
        except FatalInternalAudioStorageError:
            await self._close_after_stop_failure()
            raise
        except Exception:  # noqa: BLE001 - cancelled waiting must leave no live scanner
            await self._close_after_stop_failure()

    async def _close_after_stop_failure(self) -> None:
        self._close_state()
        await self._best_effort_stop(force=True)

    def _close_state(self) -> None:
        result = machine.transition(self._state, machine.Shutdown(at=self._clock()), self._machine_policy)
        self._state = result.state
        self._changed.set()

    async def _best_effort_stop(self, *, force: bool) -> None:
        async with self._scanner_transition_lock:
            await self._best_effort_stop_locked(force=force)

    async def _best_effort_stop_locked(self, *, force: bool) -> None:
        try:
            await self._stop_scan_locked(force=force)
        except asyncio.CancelledError:
            return
        except FatalInternalAudioStorageError:
            raise
        except Exception:  # noqa: BLE001 - close is intentionally best effort
            return

    async def _sleep_until(self, deadline: float) -> None:
        result = self._sleep(max(0.0, deadline - self._clock()))
        if inspect.isawaitable(result):
            await result


async def _stop_observer(observer: PresenceObserver, policy: PresencePolicy, *, recover: bool) -> None:
    started = time.monotonic()
    try:
        await _transition(observer.stop(), policy=policy, operation="stop")
    except _PresenceTransitionTimeoutError as error:
        elapsed = time.monotonic() - started
        if not recover:
            raise PresenceScanStopError("presence scanner stop recovery is disabled during forced cleanup") from error
        _LOGGER.info(
            "presence scanner stop exceeded transition timeout after %.3fs; joining the same stop operation",
            elapsed,
        )
        try:
            await _transition(
                observer.stop(),
                policy=policy,
                operation="stop recovery",
                timeout_seconds=_SCAN_STOP_RECOVERY_SECONDS,
            )
        except (_PresenceTransitionTimeoutError, PresenceScanTransitionError) as recovery_error:
            _LOGGER.warning(
                "presence scanner stop recovery failed after %.3fs (%s)",
                time.monotonic() - started,
                error_chain_message(recovery_error),
            )
            raise PresenceScanStopError("presence scanner stop remained pending after recovery") from recovery_error
        except Exception as recovery_error:
            _LOGGER.warning(
                "presence scanner stop operation failed during recovery after %.3fs (%s)",
                time.monotonic() - started,
                error_chain_message(recovery_error),
            )
            raise PresenceScanStopError("presence scanner stop failed during recovery") from recovery_error
        _LOGGER.info("presence scanner stop recovered after %.3fs", time.monotonic() - started)


class _PresenceTransitionTimeoutError(TimeoutError):
    """The scheduler stopped waiting; the observer operation may still finish."""


def _waiting_state(state: machine.PresenceState) -> machine.WaitingState:
    if isinstance(state, machine.Attempting | machine.Closed):
        raise RuntimeError("presence scheduler has no waiting deadline")
    return state


def _wake(trigger: machine.AttemptTrigger) -> PresenceWake:
    reason = "advertisement" if isinstance(trigger, machine.AdvertisementTrigger) else "rapid_retry"
    advertisement = trigger.advertisement
    return PresenceWake(
        reason=reason,
        candidate=advertisement.candidate,
        observed_at=advertisement.observed_at,
        advertisement_rssi_dbm=advertisement.rssi_dbm,
    )


async def _join_same_operation(
    task: asyncio.Task[object], *, operation: str, started: float, timeout: float, join_seconds: float
) -> bool:
    """Keep waiting for an operation that outlived its transition timeout instead of cancelling it."""
    _LOGGER.info(
        "presence scanner %s exceeded transition timeout after %.3fs; joining the same operation",
        operation,
        timeout,
    )
    done, _ = await asyncio.wait({task}, timeout=join_seconds)
    if not done:
        _LOGGER.warning(
            "presence scanner %s still pending %.3fs after it began (recovery cap %.3fs)",
            operation,
            time.monotonic() - started,
            join_seconds,
        )
    else:
        _LOGGER.info("presence scanner %s completed %.3fs after it began", operation, time.monotonic() - started)
    return bool(done)


async def _transition(
    awaitable: object,
    *,
    policy: PresencePolicy,
    operation: str,
    timeout_seconds: float | None = None,
    join_seconds: float | None = None,
) -> None:
    """Bound scanner transitions, joining a slow one before detaching cancellation-uncertain work."""
    if not inspect.isawaitable(awaitable):
        return
    timeout = policy.scan_transition_seconds if timeout_seconds is None else timeout_seconds
    task = asyncio.ensure_future(awaitable)
    started = time.monotonic()
    bounded = timeout
    try:
        done, _ = await asyncio.wait({task}, timeout=timeout)
        if not done and join_seconds is not None:
            bounded += join_seconds
            if await _join_same_operation(
                task, operation=operation, started=started, timeout=timeout, join_seconds=join_seconds
            ):
                done = {task}
    except asyncio.CancelledError:
        if not await _cancel_bounded(cast(asyncio.Task[object], task), policy):
            task.add_done_callback(_consume_task)
            raise PresenceScanTransitionError(f"presence scanner {operation} cancellation is uncertain") from None
        raise
    if not done:
        if not await _cancel_bounded(cast(asyncio.Task[object], task), policy):
            task.add_done_callback(_consume_task)
            raise PresenceScanTransitionError(f"presence scanner {operation} cancellation is uncertain")
        raise _PresenceTransitionTimeoutError(f"presence scanner {operation} timed out after {bounded:g}s")
    task.result()


async def _cancel_bounded(task: asyncio.Task[object], policy: PresencePolicy) -> bool:
    task.cancel()
    grace = min(
        policy.scan_cancel_grace_max_seconds,
        max(
            policy.scan_cancel_grace_min_seconds,
            policy.scan_transition_seconds * policy.scan_cancel_grace_fraction,
        ),
    )
    done, _ = await asyncio.wait({task}, timeout=grace)
    return bool(done)


async def _cancel_task(task: asyncio.Task[object]) -> None:
    if task.done():
        return
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


def _consume_task(task: asyncio.Task[object]) -> None:
    with suppress(asyncio.CancelledError, Exception):
        task.result()

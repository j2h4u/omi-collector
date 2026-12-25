from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable

import pytest

from omi_collector.capture.application.ble_scan_health import ScanHealthMonitor, ScanIncidentContext, ScanRadioActivity
from omi_collector.capture.application.presence import (
    PresenceAdvertisement,
    PresencePolicy,
    PresenceScanStopError,
    PresenceScheduler,
    PresenceWake,
)


class ManualClock:
    def __init__(self) -> None:
        self.now = 0.0
        self.sleepers: list[tuple[float, asyncio.Future[None]]] = []

    def __call__(self) -> float:
        return self.now

    async def sleep(self, delay: float) -> None:
        if delay <= 0:
            return
        future = asyncio.get_running_loop().create_future()
        entry = (self.now + delay, future)
        self.sleepers.append(entry)
        try:
            await future
        finally:
            self.sleepers.remove(entry)

    def advance(self, seconds: float) -> None:
        self.now += seconds
        for deadline, future in tuple(self.sleepers):
            if deadline <= self.now and not future.done():
                future.set_result(None)


class FakeObserver:
    def __init__(self, clock: ManualClock, *, start_seconds: float = 0.0, stop_seconds: float = 0.0) -> None:
        self.clock = clock
        self.start_seconds = start_seconds
        self.stop_seconds = stop_seconds
        self.events: list[str] = []
        self.callbacks: list[Callable[[object], object]] = []
        self.on_start: Callable[[Callable[[object], object]], None] | None = None

    async def start(self, callback: Callable[[object], object]) -> None:
        self.callbacks.append(callback)
        self.events.append("start")
        if self.on_start is not None:
            self.on_start(callback)
        self.clock.advance(self.start_seconds)

    async def stop(self) -> None:
        self.events.append("stop")
        self.clock.advance(self.stop_seconds)

    def emit(self, observation: object, generation: int = -1) -> None:
        callback = self.callbacks[generation]
        callback(observation)


class SilentDiagnostics:
    async def prepare(self, generation: int) -> None:
        del generation

    async def close(self, generation: int) -> None:
        del generation

    async def snapshot(self, generation: int) -> dict[str, object]:
        return {"generation": generation}

    def healthy(self, generation: int) -> None:
        del generation


class IncidentSink:
    def __init__(self, *, active: bool = False) -> None:
        self.is_active = active
        self.opened: list[ScanIncidentContext] = []
        self.resolved: list[tuple[int, str]] = []

    async def active(self) -> bool:
        return self.is_active

    async def open(self, context: ScanIncidentContext) -> None:
        self.opened.append(context)
        self.is_active = True

    async def resolve(self, generation: int, reason: str) -> None:
        self.resolved.append((generation, reason))
        self.is_active = False


async def _settle() -> None:
    for _ in range(5):
        await asyncio.sleep(0)


async def _wait_for_events(observer: FakeObserver, count: int) -> None:
    async with asyncio.timeout(1.0):
        while len(observer.events) < count:
            await asyncio.sleep(0)


async def _wait_until(condition: Callable[[], bool]) -> None:
    async with asyncio.timeout(2.0):
        while not condition():
            await asyncio.sleep(0)


def _policy(*, scan_pause_seconds: int = 35) -> PresencePolicy:
    return PresencePolicy(scan_recheck_seconds=300.0, scan_pause_seconds=scan_pause_seconds)


def test_ambient_radio_activity_keeps_one_searching_scan_without_stop() -> None:
    async def scenario() -> None:
        clock = ManualClock()
        observer = FakeObserver(clock)
        scheduler = PresenceScheduler(observer, policy=_policy(scan_pause_seconds=0), clock=clock, sleep=clock.sleep)
        waiter = asyncio.create_task(scheduler.wait_for_attempt())
        try:
            await _wait_for_events(observer, 1)
            await _settle()
            for _ in range(60):
                observer.emit(ScanRadioActivity(clock()))
                clock.advance(1.0)
                await _settle()
            assert observer.events == ["start"]
            assert not waiter.done()
        finally:
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)
            await scheduler.close()

    asyncio.run(scenario())


def test_silent_scan_is_recycled_at_the_health_deadline() -> None:
    async def scenario() -> None:
        clock = ManualClock()
        observer = FakeObserver(clock)
        sink = IncidentSink()
        monitor = ScanHealthMonitor(sink, SilentDiagnostics(), 180.0, clock=clock)
        scheduler = PresenceScheduler(observer, policy=_policy(), scan_health=monitor, clock=clock, sleep=clock.sleep)
        waiter = asyncio.create_task(scheduler.wait_for_attempt())
        try:
            await _parked(observer)
            clock.advance(5.0)
            await _parked(observer)
            assert observer.events == ["start"]
            assert not sink.opened

            clock.advance(175.0)
            await _wait_for_events(observer, 3)
            assert observer.events == ["start", "stop", "start"]
            assert sink.opened[0].reason == "scan_silence"
            assert sink.opened[0].generation == 0
            assert sink.opened[0].active_seconds == 180.0
        finally:
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)
            await scheduler.close()

    asyncio.run(scenario())


def test_target_with_fresh_radio_pairs_requires_30_second_stability() -> None:
    async def scenario() -> None:
        clock = ManualClock()
        observer = FakeObserver(clock)
        scheduler = PresenceScheduler(observer, policy=_policy(), clock=clock, sleep=clock.sleep)
        waiter = asyncio.create_task(scheduler.wait_for_attempt())
        candidate = object()
        try:
            await _wait_for_events(observer, 1)
            await _settle()
            callback = observer.callbacks[0]
            for observed_at in (0.0, 5.0, 10.0, 15.0, 20.0, 25.0):
                clock.advance(observed_at - clock())
                callback(ScanRadioActivity(clock()))
                callback(PresenceAdvertisement(candidate, None))
                await _settle()
                assert not waiter.done()
                assert observer.events == ["start"]

            clock.advance(5.0)
            callback(ScanRadioActivity(clock()))
            callback(PresenceAdvertisement(candidate, None))
            wake = await asyncio.wait_for(waiter, timeout=1.0)

            assert isinstance(wake, PresenceWake)
            assert wake.observed_at == 30.0
            assert wake.candidate is candidate
            assert observer.events == ["start", "stop"]
        finally:
            if not waiter.done():
                waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)
            await scheduler.close()

    asyncio.run(scenario())


def test_configured_duty_cycle_stops_after_window_and_restarts_after_pause() -> None:
    async def scenario() -> None:
        clock = ManualClock()
        observer = FakeObserver(clock)
        scheduler = PresenceScheduler(observer, policy=_policy(), clock=clock, sleep=clock.sleep)
        waiter = asyncio.create_task(scheduler.wait_for_attempt())
        try:
            await _wait_for_events(observer, 1)
            await _settle()
            for _ in range(24):
                observer.emit(ScanRadioActivity(clock()))
                clock.advance(1.0)
                await _settle()
            assert observer.events == ["start"]

            clock.advance(1.0)
            await _wait_for_events(observer, 2)
            await _settle()
            assert observer.events == ["start", "stop"]

            clock.advance(34.0)
            await _settle()
            assert observer.events == ["start", "stop"]

            clock.advance(1.0)
            await _wait_for_events(observer, 3)
            assert observer.events == ["start", "stop", "start"]
            assert not waiter.done()
        finally:
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)
            await scheduler.close()

    asyncio.run(scenario())


def test_duty_cycle_extends_window_for_live_arrival_until_stability() -> None:
    async def scenario() -> None:
        clock = ManualClock()
        observer = FakeObserver(clock)
        scheduler = PresenceScheduler(observer, policy=_policy(), clock=clock, sleep=clock.sleep)
        waiter = asyncio.create_task(scheduler.wait_for_attempt())
        candidate = object()
        try:
            await _wait_for_events(observer, 1)
            await _settle()
            callback = observer.callbacks[0]
            for observed_at in (20.0, 26.0, 34.0, 42.0, 50.0):
                clock.advance(observed_at - clock())
                callback(ScanRadioActivity(clock()))
                callback(PresenceAdvertisement(candidate, None))
                await _settle()
                if observed_at < 50.0:
                    assert observer.events == ["start"]
                    assert not waiter.done()

            wake = await asyncio.wait_for(waiter, timeout=1.0)
            assert isinstance(wake, PresenceWake)
            assert wake.candidate is candidate
            assert observer.events == ["start", "stop"]
        finally:
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)
            await scheduler.close()

    asyncio.run(scenario())


def test_duty_cycle_closes_window_after_transient_pendant_arrival_expires() -> None:
    async def scenario() -> None:
        clock = ManualClock()
        observer = FakeObserver(clock)
        scheduler = PresenceScheduler(observer, policy=_policy(), clock=clock, sleep=clock.sleep)
        waiter = asyncio.create_task(scheduler.wait_for_attempt())
        candidate = object()
        try:
            await _wait_for_events(observer, 1)
            await _settle()
            clock.advance(20.0)
            observer.emit(ScanRadioActivity(clock()))
            observer.emit(PresenceAdvertisement(candidate, None))
            await _settle()

            clock.advance(5.0)
            await _settle()
            assert observer.events == ["start"]

            clock.advance(5.0)
            await _wait_for_events(observer, 2)
            assert observer.events == ["start", "stop"]
            assert not waiter.done()
        finally:
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)
            await scheduler.close()

    asyncio.run(scenario())


def test_duty_cycle_recycles_silence_before_the_window_pause() -> None:
    async def scenario() -> None:
        clock = ManualClock()
        observer = FakeObserver(clock)
        sink = IncidentSink()
        scheduler, monitor, waiter = _silent_scheduler(observer, sink, pause=35)
        try:
            await _recycle_once(observer, monitor)
            assert sink.opened[0].reason == "scan_silence"
            assert observer.events == ["start", "stop", "start"]

            # the fresh generation owns a whole scan window of its own
            clock.advance(24.0)
            await _settle()
            assert observer.events == ["start", "stop", "start"]

            clock.advance(1.0)
            await _wait_for_events(observer, 4)
            assert observer.events == ["start", "stop", "start", "stop"]
            assert not waiter.done()
        finally:
            await _cancel_waiter(scheduler, waiter)

    asyncio.run(scenario())


def test_start_raising_during_join_is_a_soft_failure_with_real_error() -> None:
    async def scenario() -> None:
        clock = ManualClock()

        class LateRefusal(FakeObserver):
            starts = 0

            async def start(self, callback: Callable[[object], object]) -> None:
                self.starts += 1
                if self.starts == 1:
                    # longer than the transition timeout: the scheduler joins the same start
                    await asyncio.sleep(0.05)
                    raise OSError("adapter refused late")
                await super().start(callback)

        observer = LateRefusal(clock)
        sink = IncidentSink()
        monitor = ScanHealthMonitor(sink, SilentDiagnostics(), 15.0, clock=clock)
        policy = PresencePolicy(scan_transition_seconds=0.01, arrival_stability_seconds=0.001)
        scheduler = PresenceScheduler(observer, policy=policy, scan_health=monitor, clock=clock, sleep=clock.sleep)
        waiter = asyncio.create_task(scheduler.wait_for_attempt())
        candidate = object()
        try:
            async with asyncio.timeout(2.0):
                while not sink.opened:
                    await asyncio.sleep(0)
            await _wait_for_events(observer, 1)
            await _settle()
            assert sink.opened[0].reason == "scan_start_failed"
            assert sink.opened[0].error_kind == "OSError"
            assert observer.events == ["stop"]
            assert not waiter.done()

            # a real error is a soft failure: the state machine retries with a fresh scanner generation
            clock.advance(300.0)
            await _wait_for_events(observer, 2)
            assert observer.events == ["stop", "start"]
            callback = observer.callbacks[-1]
            for _ in range(2):
                clock.advance(0.01)
                callback(ScanRadioActivity(clock()))
                callback(PresenceAdvertisement(candidate, None))
                await _settle()

            wake = await asyncio.wait_for(waiter, timeout=2.0)
            assert isinstance(wake, PresenceWake)
            assert wake.candidate is candidate
        finally:
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)
            await scheduler.close()

    asyncio.run(scenario())


def _silent_scheduler(
    observer: FakeObserver, sink: IncidentSink, *, pause: int = 0
) -> tuple[PresenceScheduler, ScanHealthMonitor, asyncio.Task[object]]:
    clock = observer.clock
    monitor = ScanHealthMonitor(sink, SilentDiagnostics(), 15.0, clock=clock)
    scheduler = PresenceScheduler(
        observer, policy=_policy(scan_pause_seconds=pause), scan_health=monitor, clock=clock, sleep=clock.sleep
    )
    return scheduler, monitor, asyncio.create_task(scheduler.wait_for_attempt())


async def _parked(observer: FakeObserver) -> None:
    """Wait until the scheduler sleeps on a pending timer; only then does it see a wake-up."""
    await _wait_until(lambda: any(not future.done() for _, future in observer.clock.sleepers))


async def _arm_scan(observer: FakeObserver, monitor: ScanHealthMonitor) -> None:
    """Let the scheduler register the running scan and park on its silence deadline."""
    await _wait_for_events(observer, 1)
    await _parked(observer)
    assert monitor.next_deadline is not None


async def _recycle_once(observer: FakeObserver, monitor: ScanHealthMonitor) -> None:
    await _arm_scan(observer, monitor)
    observer.clock.advance(15.0)
    await _wait_for_events(observer, 3)
    await _parked(observer)


async def _cancel_waiter(scheduler: PresenceScheduler, waiter: asyncio.Task[object]) -> None:
    waiter.cancel()
    await asyncio.gather(waiter, return_exceptions=True)
    await scheduler.close()


def test_silence_recycles_the_discovery_session_once() -> None:
    async def scenario() -> None:
        clock = ManualClock()
        observer = FakeObserver(clock)
        sink = IncidentSink()
        scheduler, monitor, waiter = _silent_scheduler(observer, sink)
        try:
            await _recycle_once(observer, monitor)
            assert observer.events == ["start", "stop", "start"]
            assert [context.reason for context in sink.opened] == ["scan_silence"]
            assert sink.opened[0].generation == 0
            assert len(observer.callbacks) == 2
            assert not waiter.done()

            # a callback from the replaced generation can neither wake the scheduler nor resolve
            observer.emit(PresenceAdvertisement(object(), None), generation=0)
            observer.emit(ScanRadioActivity(clock()), generation=0)
            await _settle()
            assert not waiter.done()
            assert sink.resolved == []
        finally:
            await _cancel_waiter(scheduler, waiter)

    asyncio.run(scenario())


def test_persistent_silence_after_recycle_does_not_loop() -> None:
    async def scenario() -> None:
        observer = FakeObserver(ManualClock())
        sink = IncidentSink()
        scheduler, monitor, waiter = _silent_scheduler(observer, sink)
        try:
            await _recycle_once(observer, monitor)
            for _ in range(10):
                observer.clock.advance(15.0)
                await _settle()

            assert observer.events == ["start", "stop", "start"]
            # exactly the recycled generation and its silent successor were recorded, nothing more
            assert [context.generation for context in sink.opened] == [0, 1]
            assert sink.resolved == []
            assert not waiter.done()
        finally:
            await _cancel_waiter(scheduler, waiter)

    asyncio.run(scenario())


def test_live_arrival_defers_the_silence_recycle() -> None:
    async def scenario() -> None:
        clock = ManualClock()
        observer = FakeObserver(clock)
        sink = IncidentSink()
        candidate = object()
        # a silence threshold shorter than the arrival gap is the only way both can coincide
        monitor = ScanHealthMonitor(sink, SilentDiagnostics(), 5.0, clock=clock)
        policy = PresencePolicy(scan_pause_seconds=0, arrival_max_gap_seconds=20.0)
        scheduler = PresenceScheduler(observer, policy=policy, scan_health=monitor, clock=clock, sleep=clock.sleep)
        waiter = asyncio.create_task(scheduler.wait_for_attempt())
        try:
            await _parked(observer)
            clock.advance(1.0)
            observer.emit(ScanRadioActivity(clock()))
            observer.emit(PresenceAdvertisement(candidate, None))

            await _parked(observer)
            clock.advance(5.0)
            await _parked(observer)
            assert [context.reason for context in sink.opened] == ["scan_silence"]
            assert observer.events == ["start"]
            assert not waiter.done()
        finally:
            await _cancel_waiter(scheduler, waiter)

    asyncio.run(scenario())


def test_radio_after_recycle_resolves_incident_and_rearms_one_recycle() -> None:
    async def scenario() -> None:
        clock = ManualClock()
        observer = FakeObserver(clock)
        sink = IncidentSink()
        scheduler, monitor, waiter = _silent_scheduler(observer, sink)
        try:
            await _recycle_once(observer, monitor)

            clock.advance(1.0)
            observer.emit(ScanRadioActivity(clock()), generation=1)
            await _wait_until(lambda: bool(sink.resolved))
            assert sink.resolved == [(1, "advertisements_resumed")]

            # the next outage is a new episode and earns exactly one more recycle
            clock.advance(15.0)
            await _wait_for_events(observer, 5)
            assert observer.events == ["start", "stop", "start", "stop", "start"]
            assert not waiter.done()
        finally:
            await _cancel_waiter(scheduler, waiter)

    asyncio.run(scenario())


def test_persistence_retry_deadline_does_not_recycle_again() -> None:
    async def scenario() -> None:
        clock = ManualClock()
        observer = FakeObserver(clock)

        class FailOnce(IncidentSink):
            failures = 1

            async def open(self, context: ScanIncidentContext) -> None:
                if self.failures:
                    self.failures -= 1
                    raise OSError("state database busy")
                await super().open(context)

        sink = FailOnce()
        scheduler, monitor, waiter = _silent_scheduler(observer, sink)
        try:
            # the recycle follows the silence even though the first incident write failed
            await _recycle_once(observer, monitor)
            await asyncio.sleep(0)
            assert observer.events == ["start", "stop", "start"]
            assert not sink.opened

            # the retried write succeeds without touching the scanner again
            for _ in range(5):
                clock.advance(1.0)
                await _settle()
                if sink.opened:
                    break
            assert [context.reason for context in sink.opened] == ["scan_silence"]
            assert observer.events == ["start", "stop", "start"]
        finally:
            await _cancel_waiter(scheduler, waiter)

    asyncio.run(scenario())


def test_persistence_retry_without_silence_does_not_recycle() -> None:
    async def scenario() -> None:
        clock = ManualClock()
        observer = FakeObserver(clock)
        attempted = asyncio.Event()

        class ActiveIncident(IncidentSink):
            async def resolve(self, generation: int, reason: str) -> None:
                if not attempted.is_set():
                    attempted.set()
                    raise OSError("state database busy")
                await super().resolve(generation, reason)

        sink = ActiveIncident(active=True)
        scheduler, monitor, waiter = _silent_scheduler(observer, sink)
        try:
            await _arm_scan(observer, monitor)

            # radio resolves the incident left open by an earlier run; the first write fails
            observer.emit(ScanRadioActivity(clock()))
            await asyncio.wait_for(attempted.wait(), timeout=2.0)

            # stepping the clock reaches the retry whatever turn recorded the failure
            for _ in range(5):
                await _settle()
                clock.advance(1.0)
                await _settle()
                if sink.resolved:
                    break
            assert sink.resolved == [(0, "advertisements_resumed")]
            assert observer.events == ["start"]
            assert not waiter.done()
        finally:
            await _cancel_waiter(scheduler, waiter)

    asyncio.run(scenario())


def test_silence_is_recycled_while_a_resolution_retry_is_pending() -> None:
    async def scenario() -> None:
        clock = ManualClock()
        observer = FakeObserver(clock)
        attempted = asyncio.Event()

        class StuckResolve(IncidentSink):
            async def resolve(self, generation: int, reason: str) -> None:
                del generation, reason
                attempted.set()
                raise OSError("state database busy")

        sink = StuckResolve(active=True)
        scheduler, monitor, waiter = _silent_scheduler(observer, sink)
        try:
            await _arm_scan(observer, monitor)

            # radio returns but the resolution of the earlier incident never gets written
            observer.emit(ScanRadioActivity(clock()))
            await asyncio.wait_for(attempted.wait(), timeout=2.0)
            for _ in range(15):
                await _parked(observer)
                clock.advance(1.0)
                await _settle()

            await _wait_for_events(observer, 3)
            assert observer.events == ["start", "stop", "start"]
            assert sink.resolved == []
        finally:
            await _cancel_waiter(scheduler, waiter)

    asyncio.run(scenario())


def test_cancellation_during_a_failing_owned_resolution_is_kept() -> None:
    async def scenario() -> None:
        clock = ManualClock()
        observer = FakeObserver(clock)
        resolving = asyncio.Event()
        release = asyncio.Event()

        class StuckResolve(IncidentSink):
            async def resolve(self, generation: int, reason: str) -> None:
                del generation, reason
                resolving.set()
                await release.wait()
                raise OSError("state database busy")

        sink = StuckResolve(active=True)
        scheduler, monitor, waiter = _silent_scheduler(observer, sink)
        try:
            await _arm_scan(observer, monitor)
            observer.emit(ScanRadioActivity(clock()))
            await asyncio.wait_for(resolving.wait(), timeout=2.0)
            waiter.cancel()
            await asyncio.sleep(0)
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(waiter, timeout=2.0)

            assert observer.events == ["start", "stop"]
            assert monitor.next_deadline is not None and monitor.next_deadline <= clock() + 1.0
            assert sink.resolved == []
        finally:
            release.set()
            await _cancel_waiter(scheduler, waiter)

    asyncio.run(scenario())


def test_recycle_stop_failure_raises_the_scan_stop_error(caplog: pytest.LogCaptureFixture) -> None:
    async def scenario() -> None:
        class RefusingStop(FakeObserver):
            async def stop(self) -> None:
                await super().stop()
                raise OSError("scanner stop refused")

        observer = RefusingStop(ManualClock())
        sink = IncidentSink()
        scheduler, monitor, waiter = _silent_scheduler(observer, sink)
        try:
            await _arm_scan(observer, monitor)
            observer.clock.advance(15.0)
            with pytest.raises(PresenceScanStopError, match="presence scanner stop failed") as raised:
                await asyncio.wait_for(waiter, timeout=2.0)
            assert isinstance(raised.value.__cause__, OSError)
            assert observer.events == ["start", "stop"]

            # one incident per failure: the open silence incident stays, the stop failure is logged
            assert [context.reason for context in sink.opened] == ["scan_silence"]
        finally:
            await scheduler.close()

    with caplog.at_level(logging.WARNING):
        asyncio.run(scenario())
    assert "BLE scan stop failed (generation 0): OSError: scanner stop refused" in caplog.text


def test_default_policy_keeps_one_continuous_session() -> None:
    async def scenario() -> None:
        clock = ManualClock()
        observer = FakeObserver(clock)
        scheduler = PresenceScheduler(observer, policy=PresencePolicy(), clock=clock, sleep=clock.sleep)
        waiter = asyncio.create_task(scheduler.wait_for_attempt())
        try:
            await _wait_for_events(observer, 1)
            await _settle()
            for _ in range(600):
                observer.emit(ScanRadioActivity(clock()))
                clock.advance(1.0)
                await _settle()

            assert observer.events == ["start"]
            assert not waiter.done()
        finally:
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)
            await scheduler.close()

    asyncio.run(scenario())

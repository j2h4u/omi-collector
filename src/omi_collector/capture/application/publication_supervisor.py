"""Async publication task, timer, fatal-error latch, and capture-priority supervision."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Coroutine

from .owned_work import join_owned, joined_to_thread
from .ports import CaptureRuntimePort, PublicationOutcomeShape, StagingPort
from .storage_fault import FatalInternalAudioStorageError


class PublicationTaskSupervisor:
    """Supervise background publication retries, timers, effect tasks, and capture priority."""

    def __init__(
        self,
        staging: StagingPort,
        runtime: CaptureRuntimePort,
        *,
        run_publication: Callable[[], Coroutine[object, object, PublicationOutcomeShape]] | None = None,
        on_arm_timer: Callable[[], None] | None = None,
    ) -> None:
        self._staging = staging
        self._runtime = runtime
        self._run_publication = run_publication
        self._on_arm_timer = on_arm_timer
        self._retry_handle: asyncio.TimerHandle | None = None
        self._retry_task: asyncio.Task[PublicationOutcomeShape] | None = None
        self._background_effect_tasks: set[asyncio.Task[object]] = set()
        self._fatal: FatalInternalAudioStorageError | None = None
        self._fatal_event = asyncio.Event()

    @property
    def retry_handle(self) -> asyncio.TimerHandle | None:
        """Expose the pending asyncio timer handle for retry inspection."""
        return self._retry_handle

    @property
    def retry_task(self) -> asyncio.Task[PublicationOutcomeShape] | None:
        """Expose the active background publication retry task."""
        return self._retry_task

    @property
    def fatal_error(self) -> FatalInternalAudioStorageError | None:
        """Expose any latched fatal internal audio storage error."""
        return self._fatal

    @property
    def fatal_event(self) -> asyncio.Event:
        """Expose the event signalled when a fatal storage error is latched."""
        return self._fatal_event

    def raise_fatal(self) -> None:
        """Re-raise a latched fatal SQLite storage fault if present."""
        if self._fatal is not None:
            raise self._fatal

    def record_storage_fatal(self, error: FatalInternalAudioStorageError) -> None:
        """Wake the owner when an auxiliary writer observes corrupt SQLite."""
        if self._fatal is None:
            self._fatal = error
            self._fatal_event.set()

    async def run_background_effect[T](self, effect: Callable[..., T], should_defer: Callable[[], bool]) -> T:
        """Run one cancellable blocking maintenance effect inside the tracked task set."""
        task = asyncio.create_task(joined_to_thread(effect, should_defer=should_defer))
        self._background_effect_tasks.add(task)
        try:
            return await join_owned(task)
        finally:
            self._background_effect_tasks.discard(task)

    async def recover_and_publish(self) -> PublicationOutcomeShape:
        """Reconcile sealed framing and run one tracked publication effect."""
        self.raise_fatal()
        await joined_to_thread(self._staging.reconcile_sealed_framing)
        task = asyncio.create_task(joined_to_thread(self._staging.recover_and_publish))
        self._background_effect_tasks.add(task)
        try:
            outcome = await join_owned(task)
        finally:
            self._background_effect_tasks.discard(task)
        await self._report_outcome(outcome)
        # A successful publication can be followed by deferred compaction.
        # The reducer owns that retry even when the publication result is published.
        if self._staging.publication_retry_schedule() is not None:
            self._trigger_arm_timer()
        return outcome

    def _trigger_arm_timer(self) -> None:
        if self._on_arm_timer is not None:
            self._on_arm_timer()
        else:
            self.arm_timer()

    async def _report_outcome(self, outcome: PublicationOutcomeShape) -> None:
        state = getattr(outcome, "state", None)
        if state == "published":
            await joined_to_thread(self._runtime.debug_event, "ready_publication_published")
        elif state == "blocked":
            await joined_to_thread(
                self._runtime.debug_event, "ready_publication_blocked", reason=getattr(outcome, "reason", None)
            )
        elif state == "transient":
            await joined_to_thread(
                self._runtime.debug_event, "ready_publication_transient", reason=getattr(outcome, "reason", None)
            )
        else:
            await joined_to_thread(
                self._runtime.debug_event, "ready_publication_waiting", reason=getattr(outcome, "reason", None)
            )

    def schedule_retry(self) -> None:
        """Dispatch the canonical owner after a durable input event."""
        self.raise_fatal()
        if self._staging.publication_wake_admitted():
            self.start_retry()

    def arm_timer(self) -> None:
        """Schedule the next reducer-owned publication retry deadline."""
        schedule = self._staging.publication_retry_schedule()
        if schedule is None:
            return
        generation, deadline = schedule
        if self._retry_handle is not None:
            self._retry_handle.cancel()
        self._retry_handle = asyncio.get_running_loop().call_at(deadline, self._timer_fired, generation, deadline)

    def _cancel_timer(self) -> None:
        if self._retry_handle is not None:
            self._retry_handle.cancel()
            self._retry_handle = None

    async def _cancel_and_join_tasks(self, task: asyncio.Task[object] | None) -> None:
        if task is not None and not task.done():
            task.cancel()
        active = tuple(self._background_effect_tasks)
        for effect in active:
            effect.cancel()
        if task is not None or active:
            await join_owned(asyncio.gather(*(active + ((task,) if task is not None else ())), return_exceptions=True))

    def _timer_fired(self, generation: int, deadline: float) -> None:
        self._retry_handle = None
        if self._fatal is not None:
            return
        if self._staging.publication_timer_fired(generation, deadline):
            self.start_retry()
        else:
            self._trigger_arm_timer()

    def start_retry(self) -> None:
        """Start one background publication retry task if none is currently active."""
        if self._fatal is not None:
            return
        if self._retry_task is not None and not self._retry_task.done():
            return
        runner = self._run_publication if self._run_publication is not None else self.recover_and_publish
        task = asyncio.create_task(runner())
        self._retry_task = task
        task.add_done_callback(self._consume_retry)

    def _consume_retry(self, task: asyncio.Task[PublicationOutcomeShape]) -> None:
        if self._retry_task is task:
            self._retry_task = None
        try:
            task.result()
        except FatalInternalAudioStorageError as error:
            self.record_storage_fatal(error)
            return
        except asyncio.CancelledError:
            pass
        except Exception as error:  # noqa: BLE001 - unexpected retry failures remain visible
            self._runtime.debug_exception("ready_publication_retry_failed", error)
        if self._staging.publication_followup_due():
            self.start_retry()

    async def enter_capture_priority(self) -> None:
        """Stop background publication and revoke stale drain permission before capture."""
        self.raise_fatal()
        self._staging.publication_capture_begin()
        try:
            self._cancel_timer()
            await self._cancel_and_join_tasks(self._retry_task)
            self.raise_fatal()
            self._staging.publication_quiesced()
            await joined_to_thread(self._staging.begin_ready_visit)
        except BaseException:
            await self.exit_capture_priority()
            raise

    async def exit_capture_priority(self) -> None:
        """Release foreground priority and resume one deferred publication."""
        if await joined_to_thread(self._staging.publication_capture_end):
            self.start_retry()

    async def close(self) -> None:
        """Cancel and join local publication retry work before loop shutdown."""
        self._staging.publication_shutdown()
        self._cancel_timer()
        task = self._retry_task
        self._retry_task = None
        await self._cancel_and_join_tasks(task)

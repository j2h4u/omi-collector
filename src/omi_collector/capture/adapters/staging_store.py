"""Sequencing facade for durable staging attempts."""

from __future__ import annotations

import os
import sqlite3
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from functools import partial
from pathlib import Path
from threading import Event
from time import monotonic
from typing import cast
from uuid import uuid4

from ..application.ports import StagingWriterTargetPort, StorageLeasePort
from ..domain.clock_state import ClockState, ClockStateError
from ..domain.quarantine_machine import QuarantineState
from ..domain.ready_machine import PublicationCommand, PublicationEvent, recovered_closure
from ..domain.ring_protocol import RingInfo
from . import framing_incidents, quarantine, ready_closures, staging_inventory
from .attempts import SqliteAttemptInspection, SqliteStagedAttempt, durable_prefix
from .collector_state_db import StateDB, StateDBError, StateKind, StateTransaction
from .confirmed_loss import ConfirmedLossError, ConfirmedLossLedger
from .debug_logging import configure_debug_logging, debug_event
from .internal_audio_store import (
    AUDIO_RECORD_SIZE,
    CaptureSource,
    InternalAudioStore,
    InternalAudioStoreError,
    authenticate_capture_source,
    capture_space_requirement,
)
from .ordered_physical_plan import publish_next_ordered_physical
from .ordered_retirement import retire_one_ordered_physical_page
from .physical_stage import resume_physical_stage
from .public_drain import AcceptedDrainCustody, PublicDrainProjection
from .publication_coordinator import PublicationCoordinator, PublicationHooks
from .ready_admission import typed_source_admissions
from .ready_bundles import (
    PublicAudioV2Options,
    ReadyBundleError,
    ReadyCustodyCache,
    ReadyOutcome,
    ReadyOutcomeState,
    ReadySpaceError,
    SqlitePublicationSource,
    acknowledged_public_audio_v2,
    acknowledged_public_audio_v2_needs_retirement,
    finalize_public_audio_v2,
    historical_admission_frontier,
    resume_retired_public_audio_v2,
    retire_acknowledged_public_audio_v2,
    retire_one_covered_typed_source,
    source_revision,
)
from .sqlite_compaction import pending_compaction_generation, vacuum_pending
from .staging_contract import (
    AttemptDescriptor,
    AttemptStateError,
    DiskSpaceError,
    PendingAttemptError,
    StagingError,
    validate_attempt_id,
    validate_nonnegative_int,
    validate_packet_count,
)
from .staging_filesystem import (
    DEFAULT_STAGING_IO,
    DeviceLock,
    StagingFilesystem,
    StagingIO,
    StagingPaths,
    never_defer,
)
from .staging_writer import StagingWriter
from .utc_projection import refresh_utc_projection

_PUBLICATION_ERROR_PATH_LIMIT = 256


def _log_terminal_publication_rejection(root: Path, phase: str, error: Exception) -> None:
    if isinstance(error, ReadyBundleError):
        logger = configure_debug_logging(root)
        logger.warning(
            "diagnostic",
            exc_info=error,
            extra={"debug_event": "ready_publication_failure", "debug_fields": {"phase": phase}},
        )


def _debug_publication_failure(
    error: BaseException,
    *,
    phase: str,
    path: Path | None = None,
) -> None:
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


def _db_one(cursor: sqlite3.Cursor) -> sqlite3.Row | tuple[object, ...] | None:
    try:
        return cast(sqlite3.Row | tuple[object, ...] | None, cursor.fetchone())
    finally:
        cursor.close()


def _db_all(cursor: sqlite3.Cursor) -> list[sqlite3.Row] | list[tuple[object, ...]]:
    try:
        return cursor.fetchall()
    finally:
        cursor.close()


def _ordered_publication_outcome(store: InternalAudioStore, root: Path, outcome: ReadyOutcome) -> ReadyOutcome:
    try:
        physical = publish_next_ordered_physical(store, root)
    except ValueError as error:
        return ReadyOutcome(
            ReadyOutcomeState.BLOCKED,
            published=outcome.published,
            reason=str(error),
            remaining_at_frontier=True,
            custody_cache=outcome.custody_cache,
        )
    if physical is None:
        return outcome
    if physical is True:
        return ReadyOutcome(
            ReadyOutcomeState.PUBLISHED,
            published=outcome.published,
            remaining_at_frontier=True,
            custody_cache=outcome.custody_cache,
        )
    return ReadyOutcome(
        ReadyOutcomeState.PUBLISHED,
        published=(*outcome.published, physical),
        remaining_at_frontier=True,
        custody_cache=outcome.custody_cache,
    )


class StagingStore:
    """Stage transport state in spool and publish bundles in capture_root."""

    def __init__(
        self,
        spool: Path,
        capture_root: Path,
        *,
        state_db: StateDB,
        io: StagingIO = DEFAULT_STAGING_IO,
    ) -> None:
        self._config = io.config
        self._state_db = state_db
        self._public_drain = PublicDrainProjection(state_db, state_db.path.parent / "public" / "pendant-drain.json")
        self._filesystem = StagingFilesystem(spool, capture_root, state_db=state_db, io=io)
        self._publication_root: Path | None = None
        self._ready_custody_cache: ReadyCustodyCache | None = None
        self._retired_recovery_done = False
        self._publication = PublicationCoordinator(
            state_db,
            PublicationHooks(
                get_config=lambda: self._config,
                has_root=lambda: self._publication_root is not None,
                get_lock_path=lambda: self._filesystem.lock_path,
                require_device_lock=lambda lease: self._filesystem.require_device_lock(lease),
                device_lock=lambda operation: self.device_lock(operation=operation),
                publish_unlocked=lambda: self._recover_and_publish_unlocked(),
                revision=lambda: self._publication_revision(),
                clock=lambda: monotonic(),
                pending_compaction=lambda db: pending_compaction_generation(db),
                run_vacuum=lambda db, generation, interrupt, should_defer: vacuum_pending(
                    db, generation, interrupt, should_defer
                ),
                statvfs_fn=lambda path: os.statvfs(path),
                debug_failure=_debug_publication_failure,
                log_terminal_rejection=_log_terminal_publication_rejection,
                dispatch_event=lambda event: self._publication_event(event),
                available_compaction_space=lambda: self._available_compaction_space(),
            ),
        )

    @property
    def publication_coordinator(self) -> PublicationCoordinator:
        """Expose the extracted publication coordinator."""
        return self._publication

    @property
    def _publication_space(self) -> tuple[object, tuple[tuple[Path, int], ...], int] | None:
        return self._publication.publication_space

    @property
    def _compaction_interrupt(self) -> Event:
        return self._publication.compaction_interrupt

    @classmethod
    def from_paths(
        cls,
        paths: StagingPaths,
        *,
        state_db: StateDB,
        io: StagingIO = DEFAULT_STAGING_IO,
        publication_root: Path | None = None,
    ) -> StagingStore:
        """Build a store from the external layout authority."""
        store = cls(paths.root, paths.capture_root, state_db=state_db, io=io)
        store._filesystem = StagingFilesystem.from_paths(paths, state_db=state_db, io=io)
        store._publication_root = publication_root
        return store

    @property
    def public_drain(self) -> PublicDrainProjection:
        """Expose the private drain recorder to the coordinator composition."""
        return self._public_drain

    def publish_ready(self, held_lease: DeviceLock | None = None) -> ReadyOutcome:
        """Publish a complete normalized view when this store has an external boundary."""
        return self._publication.publish_ready(held_lease)

    def _publication_event(self, event: PublicationEvent) -> PublicationCommand:
        return self._publication.apply_event(event)

    def _available_compaction_space(self) -> int:
        return self._publication.available_compaction_space()

    def compact_after_cleanup(self, *, should_defer: Callable[[], bool]) -> ReadyOutcome | None:
        """Attempt one due compaction after the scheduled cleanup phases."""
        return self._publication.compact_after_cleanup(should_defer=should_defer)

    def _publication_revision(self) -> object:
        if self._publication_root is None:
            return ()
        checkpoint_path = self._publication_root.parent / "work" / "omi-ready-checkpoint.json"
        return (
            self._state_db.get_generation(),
            source_revision(self._publication_root, extras=(checkpoint_path,)),
        )

    def publication_retry_schedule(self) -> tuple[int, float] | None:
        """Project the current reducer-owned deadline for the async timer handle."""
        return self._publication.retry_schedule()

    def publication_followup_due(self) -> bool:
        """Report a reducer-issued input check that has not been consumed."""
        return self._publication.followup_due()

    def publication_wake_admitted(self) -> bool:
        return self._publication.wake_admitted()

    def publication_timer_fired(self, generation: int, deadline: float) -> bool:
        return self._publication.timer_fired(generation, deadline)

    def publication_capture_begin(self) -> None:
        self._publication.capture_begin()

    def publication_capture_intent(self) -> None:
        """Interrupt compaction before readiness or a pending presence join."""
        self._publication.capture_intent()

    def publication_maintenance_interrupted(self) -> bool:
        """Expose capture intent to cooperative maintenance effects."""
        return self._publication.maintenance_interrupted()

    def publication_quiesced(self) -> None:
        self._publication.quiesced()

    def publication_capture_end(self) -> bool:
        return self._publication.capture_end()

    def publication_shutdown(self) -> None:
        self._publication.shutdown()

    def publication_input_changed(self) -> bool:
        return self._publication.input_changed()

    def recover_and_publish(self) -> ReadyOutcome:
        """Replay native durable clock evidence and publish without a BLE connection."""
        return self._publication.recover_and_publish()

    def inspect_recovery(self) -> tuple[bool, bool]:
        """Report sealed SQL prefixes and orphan-draft evidence under the lease."""
        with self.device_lock(operation="inspect_recovery"):
            closures = ready_closures.coalesce(self._state_db)
            closed_frontier = closures[-1].next_sequence if closures else None
            recoverable_prefix = any(
                prefix.record_count > 0 and (closed_frontier is None or prefix.next_sequence > closed_frontier)
                for source in staging_inventory.typed_attempt_sources(self._state_db, include_sealed=True)
                if source.lifecycle == "sealed_waiting"
                for prefix in (durable_prefix(source, self._state_db),)
            )
            frontier = staging_inventory.cached_draft_frontier(self._state_db)
            unclosed_drafts = frontier is not None and (not closures or frontier > closures[-1].next_sequence)
            return recoverable_prefix, unclosed_drafts

    def append_ready_closure(
        self,
        next_sequence: int,
        reason: str,
        *,
        verified_drain: tuple[RingInfo, str] | None = None,
        completed_at: str | None = None,
    ) -> ready_closures.ReadyClosure:
        """Durably close one physical visit before allowing ready publication."""
        with self.device_lock(operation="ready_closure") as lease:
            return self._append_ready_closure_unlocked(
                lease, next_sequence, reason, verified_drain=verified_drain, completed_at=completed_at
            )

    def begin_ready_visit(self) -> ready_closures.ReadyClosure | None:
        """Fence an older drain permit before a new physical visit can run."""
        if self._publication.is_available():
            self.publication_capture_begin()
        active = self._filesystem.active_lease
        if active is not None:
            self._filesystem.require_device_lock(active)
            return ready_closures.begin_visit(self._state_db)
        with self.device_lock(operation="ready_visit_begin"):
            return ready_closures.begin_visit(self._state_db)

    def record_salvage_drain(self, info: RingInfo, drain_cursor: int) -> None:
        """Record the observed empty ring and the READs completed before that observation."""
        with self.device_lock(operation="salvage_drain"), self._state_db.transaction() as state:
            self._record_salvage_drain_in_transaction(state, info, drain_cursor)
        self.publication_input_changed()

    @staticmethod
    def _record_salvage_drain_in_transaction(state: StateTransaction, info: RingInfo, drain_cursor: int) -> None:
        if (
            type(drain_cursor) is not int
            or drain_cursor < 0
            or info.read_sequence != drain_cursor
            or info.write_sequence != drain_cursor
        ):
            raise StagingError("salvage drain requires a matching empty INFO")
        counter = state.get(StateKind.CAPTURE_READ_ORDER, "next")
        if counter is None:
            return
        watermark = counter.get("value")
        if type(watermark) is not int or not 0 <= watermark < 2**63:
            raise StagingError("salvage drain READ order is invalid")
        state.put(
            StateKind.SALVAGE_DRAIN_PERMIT,
            "current",
            {
                "version": 1,
                "observed_head": drain_cursor,
                "read_order_limit": watermark,
            },
        )
        state.mark_publication_changed()

    def close_orphaned_drafts(
        self,
        reason: str,
        *,
        drain_cursor: int | None = None,
        verified_drain: tuple[RingInfo, str] | None = None,
        completed_at: str | None = None,
    ) -> ready_closures.ReadyClosure | None:
        """Create a restart closure for authenticated drafts without a pending attempt."""
        with self.device_lock(operation="close_orphaned_drafts") as lease:
            frontier = staging_inventory.cached_draft_frontier(self._state_db)
            drain_completion = (verified_drain, completed_at) if verified_drain is not None else None
            return self._merge_recovered_closure_unlocked(lease, frontier, reason, drain_cursor, drain_completion)

    def close_pending_prefix(
        self,
        reason: str,
        *,
        include_unpublished: bool = True,
        drain_cursor: int | None = None,
        verified_drain: tuple[RingInfo, str] | None = None,
        completed_at: str | None = None,
    ) -> ready_closures.ReadyClosure | None:
        """Seal the durable SQL prefix and append its recovered closure."""
        with self.device_lock(operation="close_pending_prefix") as lease:
            self._validate_recovery_cursor_unlocked(lease, reason, drain_cursor)
            sources = tuple(
                source
                for source in staging_inventory.typed_attempt_sources(self._state_db, include_sealed=True)
                if include_unpublished or source.lifecycle == "sealed_waiting"
            )
            if not sources:
                return None
            orphan_frontier = staging_inventory.cached_draft_frontier(self._state_db) if reason == "drained" else None
            verified = [(source, durable_prefix(source, self._state_db)) for source in sources]
            frontiers = [prefix.next_sequence for _, prefix in verified if prefix.record_count]
            if orphan_frontier is not None:
                frontiers.append(orphan_frontier)
            frontier = max(frontiers) if frontiers else None
            if frontier is None:
                return None
            decision, existing = self._decide_recovered_closure_unlocked(lease, frontier, reason, drain_cursor)
            for source, prefix in verified:
                if source.lifecycle != "sealed_waiting" and prefix.record_count and not prefix.has_unconfirmed:
                    self.terminalize_prefix_attempt_held(source.source_id, lease)
            if sources:
                self.publication_input_changed()
            if decision is None:
                if existing is not None:
                    self._complete_recovered_drain_unlocked(existing, verified_drain, completed_at)
                return existing
            return self._append_ready_closure_unlocked(
                lease, *decision, verified_drain=verified_drain, completed_at=completed_at
            )

    def _validate_recovery_cursor_unlocked(self, lease: DeviceLock, reason: str, drain_cursor: int | None) -> None:
        self._filesystem.require_device_lock(lease)
        closures = ready_closures.load(self._state_db)
        existing = closures[-1] if closures else None
        try:
            recovered_closure(
                existing=None if existing is None else (existing.next_sequence, existing.reason),
                recovered_frontier=None,
                reason=reason,
                drain_cursor=drain_cursor,
            )
        except ValueError as error:
            raise ready_closures.ReadyClosureError(str(error)) from error

    def _decide_recovered_closure_unlocked(
        self, lease: DeviceLock, frontier: int | None, reason: str, drain_cursor: int | None
    ) -> tuple[tuple[int, str] | None, ready_closures.ReadyClosure | None]:
        self._filesystem.require_device_lock(lease)
        closures = ready_closures.load(self._state_db)
        existing = closures[-1] if closures else None
        try:
            decision = recovered_closure(
                existing=None if existing is None else (existing.next_sequence, existing.reason),
                recovered_frontier=frontier,
                reason=reason,
                drain_cursor=drain_cursor,
            )
        except ValueError as error:
            raise ready_closures.ReadyClosureError(str(error)) from error
        closures = ready_closures.coalesce(self._state_db)
        existing = closures[-1] if closures else None
        return decision, existing

    def _merge_recovered_closure_unlocked(
        self,
        lease: DeviceLock,
        frontier: int | None,
        reason: str,
        drain_cursor: int | None,
        drain_completion: tuple[tuple[RingInfo, str], str | None] | None,
    ) -> ready_closures.ReadyClosure | None:
        verified_drain = None if drain_completion is None else drain_completion[0]
        completed_at = None if drain_completion is None else drain_completion[1]
        decision, existing = self._decide_recovered_closure_unlocked(lease, frontier, reason, drain_cursor)
        if decision is None:
            if existing is not None:
                self._complete_recovered_drain_unlocked(existing, verified_drain, completed_at)
            return existing if frontier is not None else None
        next_sequence, closure_reason = decision
        return self._append_ready_closure_unlocked(
            lease,
            next_sequence,
            closure_reason,
            verified_drain=verified_drain,
            completed_at=completed_at,
        )

    def _append_ready_closure_unlocked(
        self,
        lease: DeviceLock,
        next_sequence: int,
        reason: str,
        *,
        verified_drain: tuple[RingInfo, str] | None = None,
        completed_at: str | None = None,
    ) -> ready_closures.ReadyClosure:
        self._filesystem.require_device_lock(lease)
        callback: Callable[[StateTransaction], None] | None = None
        if reason == "drained" and verified_drain is not None:
            custody = self._accepted_public_custody(verified_drain, next_sequence) if completed_at is not None else None
            callback = partial(
                self._complete_drain_in_transaction,
                completion=(verified_drain, completed_at, custody),
                closure_frontier=next_sequence,
            )
        closure = ready_closures.append(self._state_db, next_sequence, reason, on_commit=callback)
        self._public_drain.wake()
        self.publication_input_changed()
        return closure

    def _complete_recovered_drain_unlocked(
        self,
        closure: ready_closures.ReadyClosure,
        verified_drain: tuple[RingInfo, str] | None,
        completed_at: str | None,
    ) -> None:
        if closure.reason != "drained" or verified_drain is None:
            return
        custody = (
            self._accepted_public_custody(verified_drain, closure.next_sequence) if completed_at is not None else None
        )
        with self._state_db.transaction() as transaction:
            self._complete_drain_in_transaction(
                transaction, completion=(verified_drain, completed_at, custody), closure_frontier=closure.next_sequence
            )
        self._public_drain.wake()

    def _complete_drain_in_transaction(
        self,
        state: StateTransaction,
        *,
        completion: tuple[tuple[RingInfo, str], str | None, AcceptedDrainCustody | None],
        closure_frontier: int,
    ) -> None:
        verified_drain, completed_at, custody = completion
        info, _ = verified_drain
        self._record_salvage_drain_in_transaction(state, info, info.read_sequence)
        if completed_at is not None:
            self._public_drain.complete_in_transaction(
                state,
                verified_drain=verified_drain,
                completed_at=completed_at,
                closure_frontier=closure_frontier,
                accepted_custody=custody,
            )

    def _accepted_public_custody(
        self,
        verified_drain: tuple[RingInfo, str],
        closure_frontier: int,
    ) -> AcceptedDrainCustody | None:
        accepted_custody = self._accepted_drain_binding(closure_frontier)
        info, _observed_at = verified_drain
        if (
            accepted_custody is None
            or accepted_custody != self._public_drain.pending_binding()
            or accepted_custody[1] != closure_frontier
            or info.read_sequence != info.write_sequence
            or info.read_sequence <= closure_frontier
        ):
            return None if accepted_custody is None else AcceptedDrainCustody(*accepted_custody)
        matches = tuple(
            fact
            for fact in ConfirmedLossLedger(self._state_db).read()
            if fact.attempt_id == accepted_custody[0]
            and fact.start_sequence == closure_frontier
            and fact.end_sequence == info.read_sequence
        )
        confirmed_loss_end = info.read_sequence if len(matches) == 1 else None
        return AcceptedDrainCustody(*accepted_custody, confirmed_loss_end=confirmed_loss_end)

    def _accepted_drain_binding(self, closure_frontier: int) -> tuple[str, int] | None:
        binding = self._public_drain.pending_binding()
        if binding is None:
            return None
        source_id, durable_frontier = binding
        try:
            with InternalAudioStore(
                self._state_db,
                chunk_limit=self._config.writer.chunk_records,
            ) as audio_store:
                reader = SqlitePublicationSource(audio_store, source_id)
                admissions = typed_source_admissions(audio_store, (reader,), closure_frontier)
        except InternalAudioStoreError, ReadyBundleError, StateDBError:
            return None
        if len(admissions) != 1:
            return None
        admitted = admissions[0]
        admitted_frontier = admitted.snapshot.sequence_start + admitted.admitted_count
        if admitted.snapshot.source_id != source_id or admitted_frontier != durable_frontier:
            return None
        return source_id, admitted_frontier

    def _publication_clock_state(self) -> ClockState:
        try:
            from .clock_state_store import ClockStateStore

            return ClockStateStore(self._state_db).state()
        except (ClockStateError, ValueError) as error:
            raise ReadyBundleError("clock metadata unavailable for public audio v2") from error

    def _recover_and_publish_unlocked(self) -> ReadyOutcome:
        publication_root = self._publication_root
        if publication_root is None:
            return ReadyOutcome(ReadyOutcomeState.WAITING, reason="publication_unconfigured")
        checkpoint_path = publication_root.parent / "work" / "omi-ready-checkpoint.json"
        clock_state = self._publication_clock_state()
        if not self._retired_recovery_done:
            resume_retired_public_audio_v2(publication_root, self._state_db)
            self._retired_recovery_done = True
        acknowledged = acknowledged_public_audio_v2(checkpoint_path)
        acknowledged_public_audio_v2_needs_retirement(self._state_db, acknowledged)
        closures = ready_closures.coalesce(self._state_db)
        closure = closures[-1] if closures else None
        unresolved_frontier = framing_incidents.active_framing_frontier(self._state_db)
        publication_closure, preserved_permit = ready_closures.publication_closure(
            self._state_db, closure, unresolved_frontier
        )
        frontier = None if publication_closure is None else publication_closure.next_sequence
        if frontier is not None and unresolved_frontier is not None:
            frontier = min(frontier, unresolved_frontier)
        source_ids = staging_inventory.typed_publication_source_ids(self._state_db)
        frontier = historical_admission_frontier(self._state_db, frontier, frozenset(source_ids))
        drained = publication_closure is not None and publication_closure.reason == "drained"
        try:
            with InternalAudioStore(
                self._state_db,
                chunk_limit=self._config.writer.chunk_records,
            ) as audio_store:
                resume_physical_stage(audio_store, publication_root)
                sources = tuple(SqlitePublicationSource(audio_store, source_id) for source_id in source_ids)
                outcome = finalize_public_audio_v2(
                    audio_store,
                    sources,
                    publication_root,
                    PublicAudioV2Options(
                        self._filesystem.ready_root,
                        clock_state,
                        frontier,
                        drained,
                        self._config.writer.chunk_records,
                        self._ready_custody_cache,
                    ),
                )
                if outcome.custody_cache is not None:
                    self._ready_custody_cache = outcome.custody_cache
                outcome = _ordered_publication_outcome(audio_store, publication_root, outcome)
        except ReadySpaceError:
            raise
        except ReadyBundleError as error:
            _log_terminal_publication_rejection(self._state_db.path.parent, "publication_effect", error)
            outcome = ReadyOutcome(ReadyOutcomeState.BLOCKED, reason=str(error), remaining_at_frontier=True)
        if (
            publication_closure is not None
            and frontier == publication_closure.next_sequence
            and not outcome.remaining_at_frontier
        ):
            if preserved_permit:
                ready_closures.remove_drained_permit(self._state_db, publication_closure)
            else:
                ready_closures.remove(self._state_db, publication_closure)
        return outcome

    def retire_acknowledged_ready(self, *, should_defer: Callable[[], bool]) -> int:
        """Retire a validated ACK group in the scheduled maintenance window."""
        publication_root = self._publication_root
        if publication_root is None or should_defer():
            return 0
        checkpoint_path = publication_root.parent / "work" / "omi-ready-checkpoint.json"
        with self.device_lock(operation="ready_ack_retirement"):
            if not self._retired_recovery_done:
                resume_retired_public_audio_v2(publication_root, self._state_db)
                self._retired_recovery_done = True
            acknowledged = acknowledged_public_audio_v2(checkpoint_path)
            needs_retirement = acknowledged_public_audio_v2_needs_retirement(self._state_db, acknowledged)
            if not needs_retirement or should_defer():
                return 0
            try:
                retired = retire_acknowledged_public_audio_v2(
                    publication_root,
                    self._state_db,
                    checkpoint_path,
                    custody_cache=self._ready_custody_cache,
                    should_defer=should_defer,
                )
            except BaseException:
                self._retired_recovery_done = False
                raise
            if retired:
                self._ready_custody_cache = None
                self.publication_input_changed()
            return len(retired)

    def retire_covered_raw_page(self, *, should_defer: Callable[[], bool]) -> bool:
        """Delete at most one fully covered typed raw page in scheduled cleanup."""
        if should_defer():
            return False
        with (
            self.device_lock(operation="ready_raw_retirement"),
            InternalAudioStore(
                self._state_db,
                chunk_limit=self._config.writer.chunk_records,
            ) as audio_store,
        ):
            if retire_one_covered_typed_source(audio_store, self._config.writer.chunk_records, should_defer):
                return True
            if should_defer():
                return False
            return retire_one_ordered_physical_page(audio_store, self._config.writer.chunk_records)

    @property
    def capture_root(self) -> Path:
        return self._filesystem.capture_root

    @property
    def attempts_root(self) -> Path:
        return self._filesystem.attempts_root

    @property
    def state_db(self) -> StateDB:
        return self._state_db

    @property
    def paths(self) -> StagingPaths:
        """Return the currently validated storage authority."""
        return self._filesystem.paths

    def preflight_storage(self) -> None:
        """Validate and durably probe storage before any device operation starts."""
        self._filesystem.preflight_storage()
        if self._state_db.get(StateKind.CONFIRMED_LOSS, "ledger") is not None:
            ConfirmedLossLedger(self._state_db).read()
        elif self._state_db.get(StateKind.OPERATIONAL_STATUS, "current") is not None:
            raise ConfirmedLossError("confirmed-loss ledger is missing after status initialization")

    def require_capture_space(self, record_count: int) -> None:
        """Refresh the bounded SQLite growth and journal reserve before READ."""
        required, available = capture_space_requirement(
            self._state_db,
            record_count,
            self._config.writer.chunk_records,
        )
        raw_bytes = record_count * AUDIO_RECORD_SIZE
        safety = max(
            self._config.durability.staging_headroom_bytes,
            int(raw_bytes * self._config.durability.staging_overhead_fraction),
        )
        required += safety
        if available < required:
            raise DiskSpaceError(f"need {required} bytes of capture space; only {available} bytes available")

    def initialize_confirmed_loss_ledger(self) -> None:
        """Initialize only before the first operational snapshot exists."""
        with self.clock_mutation_lease():
            ConfirmedLossLedger(self._state_db).initialize(
                allow_create=self._state_db.get(StateKind.OPERATIONAL_STATUS, "current") is None
            )

    def record_confirmed_loss(
        self,
        attempt_id: str,
        start_sequence: int,
        end_sequence: int,
        occurred_at: str,
    ) -> str:
        """Durably record one confirmed half-open interval under the device lease."""
        with self.clock_mutation_lease():
            return ConfirmedLossLedger(self._state_db).record(
                attempt_id,
                start_sequence,
                end_sequence,
                occurred_at,
            )

    def has_framing_uncertainty(self, start: int, end: int) -> bool:
        from .framing_incidents import has_framing_uncertainty

        return has_framing_uncertainty(self._state_db, start, end)

    def extend_uncertain_framing(self, start: int, info: RingInfo) -> tuple[str, ...]:
        from .framing_incidents import extend_uncertain_framing

        return extend_uncertain_framing(self._state_db, start, info.read_sequence, info.write_sequence)

    def reconcile_sealed_framing(self) -> tuple[str, ...]:
        """Finish any recovery settlement interrupted after a successful source seal."""
        return self.settle_recovered_framing(None)

    def settle_recovered_framing(self, source_id: str | None) -> tuple[str, ...]:
        """Resolve gaps fully covered by a new independent completed READ."""
        from .framing_incidents import settle_recovered

        result = settle_recovered(self._state_db, source_id)
        self._public_drain.wake()
        if result:
            self.publication_input_changed()
        return result

    def settle_unavailable_framing(self, info: RingInfo) -> tuple[str, ...]:
        """Record gaps made unavailable by one freshly observed device range."""
        from .framing_incidents import settle_unavailable

        result = settle_unavailable(self._state_db, info.read_sequence, info.write_sequence)
        self._public_drain.wake()
        if result:
            self.publication_input_changed()
        return result

    def quarantine_pending(self, reason: str) -> tuple[str, ...]:
        if not isinstance(reason, str) or not reason.strip():
            raise AttemptStateError("quarantine reason must be a non-empty string")
        retained = tuple(
            source.source_id
            for source in staging_inventory.typed_attempt_sources(self._state_db)
            if self._quarantine_provisional_source(source)
        )
        return (*retained, *quarantine.quarantine_pending(self._filesystem, reason))

    def quarantine_attempt_source(self, attempt_id: str) -> str:
        for source in staging_inventory.typed_attempt_sources(self._state_db):
            if source.source_id == attempt_id and self._quarantine_provisional_source(source):
                return attempt_id
        return quarantine.quarantine_attempt_source(self._filesystem, attempt_id)

    def _quarantine_provisional_source(self, source: CaptureSource) -> bool:
        if not durable_prefix(source, self._state_db).has_unconfirmed:
            return False
        with InternalAudioStore(self._state_db, chunk_limit=self._config.writer.chunk_records) as audio_store:
            audio_store.quarantine_unconfirmed(source.source_id)
        self._public_drain.wake()
        self.publication_input_changed()
        return True

    def terminalize_prefix_attempt(self, attempt_id: str) -> None:
        quarantine.terminalize_prefix_attempt(
            self._filesystem,
            attempt_id,
        )

    def terminalize_prefix_attempt_held(self, attempt_id: str, lease: DeviceLock) -> None:
        """Terminalize a prefix under the writer's already-held device lease."""
        quarantine.terminalize_prefix_attempt_held(self._filesystem, attempt_id, lease)

    def quarantined_attempts(self, *, should_defer: Callable[[], bool] | None = None) -> tuple[str, ...]:
        return quarantine.quarantined_attempts(
            self._filesystem,
            should_defer=should_defer or never_defer,
        )

    def quarantine_state(self, source: str) -> QuarantineState:
        return quarantine.quarantine_state(self._filesystem, source)

    def admit_quarantined_prefix(
        self, source: str, *, should_defer: Callable[[], bool] = never_defer
    ) -> quarantine.QuarantinePrefixAdmission:
        """Admit a certified SQL prefix to the normal publication scheduler."""
        active_lease = self._filesystem.active_lease
        if active_lease is None:
            with self.device_lock(operation="admit_quarantined_prefix"):
                admitted = quarantine.admit_quarantined_prefix(
                    self._filesystem,
                    source,
                    should_defer=should_defer,
                    page_limit=self._config.writer.chunk_records,
                )
        else:
            self._filesystem.require_device_lock(active_lease)
            admitted = quarantine.admit_quarantined_prefix(
                self._filesystem,
                source,
                should_defer=should_defer,
                page_limit=self._config.writer.chunk_records,
            )
        self.publication_input_changed()
        return admitted

    def sweep_terminal_quarantine(self, *, should_defer: Callable[[], bool] | None = None) -> quarantine.SweepResult:
        generation = self._state_db.get_generation()
        result = quarantine.sweep_terminal_quarantine(
            self._filesystem,
            should_defer=should_defer or never_defer,
            chunk_limit=self._config.writer.chunk_records,
        )
        if self._state_db.get_generation() != generation:
            self.publication_input_changed()
        return result

    def refresh_utc_projection(self) -> int:
        """Refresh one bounded chunk of queryable UTC metadata during idle maintenance."""

        return refresh_utc_projection(self._state_db, chunk_limit=self._config.writer.chunk_records)

    def assert_no_pending(self) -> None:
        quarantine.assert_no_pending(self._filesystem)

    @staticmethod
    def _typed_descriptor(source: CaptureSource) -> AttemptDescriptor:
        return AttemptDescriptor(
            source.source_id,
            2,
            source.sequence_start,
            source.sequence_limit - source.sequence_start,
            read_begin_start=source.read_begin_start,
            read_begin_count=source.read_begin_count,
        )

    def prepare_streaming_attempt(self, start_sequence: int, packet_count: int) -> SqliteStagedAttempt:
        """Prepare a restart-safe typed source before issuing READ."""
        # Mirrors the app's buffered/full-read transfer model:
        # https://github.com/BasedHardware/omi/blob/6f7c57ac1545c1931c806a01605646405d398198/app/lib/services/wals/ring_storage_sync.dart#L545-L608
        validate_nonnegative_int(start_sequence, "start_sequence")
        validate_packet_count(packet_count)
        source_id = uuid4().hex
        try:
            audio_store = InternalAudioStore(
                self._state_db,
                chunk_limit=self._config.writer.chunk_records,
                terminal_retention_seconds=self._config.staging_retention.terminal_retention_seconds,
            )
        except InternalAudioStoreError as error:
            raise AttemptStateError(str(error)) from error
        try:
            source = audio_store.create_source(source_id, "attempt", start_sequence, start_sequence + packet_count)
        except InternalAudioStoreError as error:
            audio_store.close()
            raise AttemptStateError(str(error)) from error
        return SqliteStagedAttempt(audio_store, source, self._typed_descriptor(source), close_store=True)

    def make_staging_writer(self, start: int, count: int) -> StagingWriterTargetPort:
        """Construct the sole writer target without exposing this concrete store to runtime composition."""
        return StagingWriter(self, start, count)

    def open_attempt(self, attempt_id: str) -> SqliteAttemptInspection:
        """Open one immutable SQL snapshot without creating a persistent writer."""
        validate_attempt_id(attempt_id)
        try:
            typed = authenticate_capture_source(
                self._state_db,
                attempt_id,
                page_limit=self._config.writer.chunk_records,
            )
        except InternalAudioStoreError as error:
            raise AttemptStateError(str(error)) from error
        if typed is not None and typed.source_type == "attempt":
            return SqliteAttemptInspection(typed, self._typed_descriptor(typed), self._state_db)
        raise AttemptStateError("typed audio source does not exist")

    def resume_streaming_attempt(self, lease: StorageLeasePort) -> SqliteStagedAttempt | None:
        """Validate and reopen the unique streaming partial under an active lease.

        ``open_attempt`` is deliberately inspection-only.  This consuming seam
        requires the same process's device lease and is the only path that can
        promote complete raw tail records into the durable checkpoint.
        """
        if not isinstance(lease, DeviceLock):
            raise AttemptStateError("resume requires an active device lease")
        lease.require_active()
        if lease.filesystem is not self._filesystem:
            raise AttemptStateError("resume requires the active spool lock")
        typed_candidates = staging_inventory.typed_attempt_sources(self._state_db)
        if len(typed_candidates) > 1:
            raise PendingAttemptError("multiple partial typed attempts block resume")
        if typed_candidates:
            source = typed_candidates[0]
            try:
                audio_store = InternalAudioStore(
                    self._state_db,
                    chunk_limit=self._config.writer.chunk_records,
                    terminal_retention_seconds=self._config.staging_retention.terminal_retention_seconds,
                )
            except InternalAudioStoreError as error:
                raise AttemptStateError(str(error)) from error
            try:
                if source.lifecycle == "receiving":
                    source = audio_store.interrupt(source.source_id)
                    self._public_drain.wake()
            except InternalAudioStoreError as error:
                audio_store.close()
                raise AttemptStateError(str(error)) from error
            attempt = SqliteStagedAttempt(
                audio_store,
                source,
                self._typed_descriptor(source),
                close_store=True,
            )
            try:
                attempt.activate_for_resume(lease)
            except BaseException:
                attempt.close()
                raise
            return attempt
        return None

    def pending_attempts(self) -> tuple[AttemptDescriptor, ...]:
        typed = staging_inventory.typed_attempt_sources(self._state_db)
        if typed:
            return tuple(self._typed_descriptor(source) for source in typed)
        return quarantine.pending_attempts(self._filesystem)

    @contextmanager
    def device_lock(
        self,
        *,
        operation: str = "unknown",
    ) -> Iterator[DeviceLock]:
        """Acquire the filesystem lease for one typed storage mutation."""
        with self._filesystem.device_lock(operation=operation) as lease:
            yield lease

    @contextmanager
    def clock_mutation_lease(self) -> Iterator[DeviceLock]:
        """Protect clock files with the active writer lease or a newly acquired store lease."""
        active = self._filesystem.active_lease
        if active is not None:
            self._filesystem.require_device_lock(active)
            yield active
            return
        with self.device_lock(operation="clock_mutation") as lease:
            yield lease

    def require_device_lock(self, lease: DeviceLock) -> None:
        """Reject consuming operations that are not protected by this active lease."""
        self._filesystem.require_device_lock(lease)

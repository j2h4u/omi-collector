"""Quarantine admission, retention, and terminal evidence lifecycle."""

from __future__ import annotations

import sqlite3
import time
from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass
from hashlib import sha256
from typing import cast

from ..application.storage_fault import FatalInternalAudioStorageError, TransientInternalAudioStorageError
from ..domain.internal_audio_machine import (
    QUARANTINE_CUSTODY_HOLD_REASONS,
    AudioAction,
    AudioPhase,
    AuthenticatedConflict,
    CertifiedPrefix,
    QuarantineAction,
    QuarantineDisposition,
    SourceIntegrityHold,
    TerminalPrefix,
    quarantine_transition,
)
from ..domain.internal_audio_machine import (
    transition as audio_transition,
)
from ..domain.quarantine_disposition import classify_conflict
from ..domain.quarantine_machine import (
    QuarantineState,
)
from . import quarantine_expiry
from .collector_state_db import (
    StateDBError,
    raise_if_sqlite_corrupt,
    raise_if_sqlite_storage_fault,
)
from .internal_audio_store import (
    DEFAULT_CHUNK_LIMIT,
    CaptureSourceIntegrityError,
    InternalAudioStore,
    InternalAudioStoreError,
    authenticate_capture_source,
)
from .quarantine_expiry import SweepResult
from .staging_contract import (
    AttemptDescriptor,
    AttemptStateError,
    PendingAttemptError,
    StagingError,
    _validate_attempt_id,
)
from .staging_filesystem import (
    DeviceLock,
    StagingFilesystem,
    _never_defer,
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


class QuarantinePublishError(ValueError):
    """Typed quarantine evidence cannot authenticate a scheduler prefix."""


class QuarantineCustodyHoldError(QuarantinePublishError):
    """Unresolved audio custody keeps canonical SQL bytes pending review."""


class QuarantineSourceRetryableError(StagingError):
    """One source could not be read; its evidence remains unchanged."""


_CUSTODY_HOLD_SQL = "(" + ",".join(f"'{reason}'" for reason in sorted(QUARANTINE_CUSTODY_HOLD_REASONS)) + ")"


class QuarantineSalvageDeferredError(Exception):
    """Cooperative maintenance deferred before SQL admission committed."""


def _wall_clock_ns() -> int:
    return time.time_ns()


def _seconds_to_nanoseconds(seconds: float) -> int:
    return int(seconds * 1_000_000_000)


def _typed_salvage_source_ids(filesystem: StagingFilesystem) -> tuple[str, ...]:
    """Return only parseable typed quarantine sources; opaque evidence is terminal."""
    try:
        with (
            closing(filesystem.state_db.open_connection(read_only=True)) as connection,
            filesystem.state_db.access(connection),
        ):
            rows = _db_all(
                connection.execute(
                    "SELECT source_id FROM capture_source "
                    "WHERE source_type = 'quarantine' AND COALESCE(quarantine_opaque, 0) = 0 "
                    "AND COALESCE(quarantine_disposition, '') NOT IN ('published_prefix', 'unprocessable') "
                    "AND COALESCE(block_reason, '') NOT IN " + _CUSTODY_HOLD_SQL + " "
                    "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody h "
                    "WHERE h.source_id=capture_source.source_id AND h.disposition='pending') "
                    "ORDER BY source_id"
                )
            )
    except (OSError, sqlite3.DatabaseError, StateDBError) as error:
        raise_if_sqlite_storage_fault(error)
        raise StagingError("typed quarantine inventory is unreadable") from error
    typed_rows = cast(list[tuple[object]], rows)
    return tuple(str(row[0]) for row in typed_rows)


def _typed_quarantine_pending(filesystem: StagingFilesystem, reason: str) -> tuple[str, ...]:
    try:
        with filesystem.state_db.typed_write_transaction() as connection:
            rows = cast(
                list[tuple[object, object]],
                _db_all(
                    connection.execute(
                        "SELECT source_id, lifecycle FROM capture_source "
                        "WHERE source_type = 'attempt' AND lifecycle IN "
                        "('prepared','leg_prepared','receiving','interrupted') "
                        "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody h "
                        "WHERE h.source_id=capture_source.source_id AND h.disposition='pending') ORDER BY source_id"
                    )
                ),
            )
            source_ids = tuple(str(row[0]) for row in rows)
            for row in rows:
                _typed_quarantine_row(
                    connection,
                    str(row[0]),
                    str(row[1]),
                    reason,
                    filesystem.terminal_retention_seconds,
                )
    except (OSError, sqlite3.DatabaseError, StateDBError) as error:
        raise_if_sqlite_storage_fault(error)
        raise StagingError("typed quarantine admission failed") from error
    return source_ids


def _require_separated_custody(committed: object, confirmed: object, has_evidence: object) -> None:
    if committed != confirmed or has_evidence:
        raise AttemptStateError("provisional bytes require separate quarantine custody")


def _typed_quarantine_row(
    connection: sqlite3.Connection,
    source_id: str,
    lifecycle: str,
    reason: str,
    retention_seconds: float,
) -> None:
    """Block one exact active attempt snapshot without rewriting terminal rows."""
    try:
        phase = AudioPhase(lifecycle)
    except ValueError as error:
        raise AttemptStateError("typed attempt lifecycle is unsupported") from error
    decision = audio_transition(phase, AuthenticatedConflict())
    if decision.action is not AudioAction.BLOCK or decision.next_phase is not AudioPhase.BLOCKED:
        raise AttemptStateError(decision.reason)
    row = cast(
        tuple[object, object, object, object] | None,
        _db_one(
            connection.execute(
                "SELECT committed_count, EXISTS (SELECT 1 FROM capture_record WHERE source_id = ?), "
                "COALESCE((SELECT MAX(verified_count) FROM capture_read_leg WHERE source_id=capture_source.source_id),0), "
                "EXISTS (SELECT 1 FROM capture_tail WHERE source_id=capture_source.source_id) OR "
                "EXISTS (SELECT 1 FROM capture_conflict WHERE source_id=capture_source.source_id) OR "
                "EXISTS (SELECT 1 FROM capture_observation WHERE source_id=capture_source.source_id) "
                "FROM capture_source "
                "WHERE source_id = ? AND source_type = 'attempt' AND lifecycle = ?",
                (source_id, source_id, lifecycle),
            )
        ),
    )
    if row is None:
        raise AttemptStateError("typed attempt changed before quarantine classification")
    if type(row[0]) is not int:
        raise AttemptStateError("typed attempt committed count is invalid")
    _require_separated_custody(row[0], row[2], row[3])
    has_records = bool(row[1])
    conflict = classify_conflict(cast(int, row[0]), has_records, reason)
    classification = conflict.classification
    if classification.action not in {QuarantineAction.KEEP, QuarantineAction.MARK_UNPROCESSABLE}:
        raise AttemptStateError(classification.reason)
    assert classification.next_disposition is not None
    terminal = classification.action is QuarantineAction.MARK_UNPROCESSABLE
    now = _wall_clock_ns() if terminal else None
    deadline = None if now is None else now + _seconds_to_nanoseconds(retention_seconds)
    cursor = connection.execute(
        "UPDATE capture_source SET source_type = 'quarantine', lifecycle = ?, "
        "block_reason = ?, quarantine_disposition = ?, quarantine_opaque = 0, "
        "terminal_reason = ?, "
        "terminal_time = ?, retention_deadline = ?, "
        "certified_prefix_count = NULL, coverage_digest = NULL "
        "WHERE source_id = ? AND source_type = 'attempt' AND lifecycle = ?",
        (
            decision.next_phase.value,
            conflict.block_reason,
            classification.next_disposition.value,
            "quarantine contains no canonical records" if terminal else None,
            str(now) if now is not None else None,
            str(deadline) if deadline is not None else None,
            source_id,
            lifecycle,
        ),
    )
    if cursor.rowcount != 1:
        raise AttemptStateError("typed attempt changed during quarantine admission")


@dataclass(frozen=True, slots=True)
class QuarantinePrefixAdmission:
    """A certified SQL prefix admitted to the normal publication scheduler."""

    source_id: str
    start_sequence: int
    next_sequence: int
    record_count: int
    raw_sha256: str
    lifecycle: str


@dataclass(frozen=True, slots=True)
class _TypedAdmissionSnapshot:
    lifecycle: str
    start_sequence: int
    record_count: int
    raw_sha256: str
    disposition: object
    terminal_time: object
    retention_deadline: object
    certification_consistent: bool
    physical_count: int
    physical_sha256: str


def _typed_admission_snapshot(row: tuple[object, ...]) -> _TypedAdmissionSnapshot:
    if row[10] in QUARANTINE_CUSTODY_HOLD_REASONS:
        raise QuarantineCustodyHoldError("unresolved custody cannot be admitted as a quarantine prefix")
    lifecycle = str(row[0])
    physical_count, physical_digest = row[2], row[3]
    count = 0 if row[11] is None else row[11]
    digest = sha256().hexdigest() if row[12] is None else row[12]
    if row[6] == 1:
        raise QuarantinePublishError("opaque typed quarantine evidence cannot be admitted")
    if lifecycle not in {"blocked", "covered", "retiring"}:
        raise QuarantinePublishError("typed quarantine source is not eligible for prefix admission")
    if type(count) is not int or count < 0 or not isinstance(digest, str):
        raise QuarantinePublishError("typed quarantine source has no verified prefix")
    if type(physical_count) is not int or count > physical_count or not isinstance(physical_digest, str):
        raise QuarantinePublishError("typed quarantine source has no verified prefix")
    if row[7] not in {None, "unclassified", "published_prefix"}:
        raise QuarantinePublishError("typed quarantine source is already terminally unprocessable")
    return _TypedAdmissionSnapshot(
        lifecycle,
        int.from_bytes(cast(bytes, row[1]), "big"),
        count,
        digest,
        row[7],
        row[8],
        row[9],
        row[4] in {None, count} and row[5] in {None, digest},
        physical_count,
        physical_digest,
    )


def _persist_typed_admission(
    connection: sqlite3.Connection,
    source_id: str,
    snapshot: _TypedAdmissionSnapshot,
    terminal_time: str,
    deadline: str,
) -> None:
    if snapshot.disposition == "published_prefix":
        if snapshot.terminal_time is None or snapshot.retention_deadline is None:
            raise QuarantinePublishError("typed quarantine retention evidence is incomplete")
        return
    retained_terminal_time, retained_deadline = _retention_clock_or_default(
        snapshot.terminal_time,
        snapshot.retention_deadline,
        terminal_time,
        deadline,
    )
    decision = quarantine_transition(
        QuarantineDisposition.UNCLASSIFIED,
        CertifiedPrefix(checkpoint_certified=True, salvage_eligible=True),
    )
    if decision.action is not QuarantineAction.PUBLISH_PREFIX:
        raise QuarantinePublishError(decision.reason)
    changed = connection.execute(
        "UPDATE capture_source SET certified_prefix_count = ?, coverage_digest = ?, "
        "quarantine_disposition = 'published_prefix', terminal_reason = NULL, "
        "terminal_time = ?, retention_deadline = ? "
        "WHERE source_id = ? AND source_type = 'quarantine' AND lifecycle = ? "
        "AND quarantine_disposition IN ('unclassified') "
        "AND COALESCE(block_reason, '') NOT IN " + _CUSTODY_HOLD_SQL,
        (
            snapshot.record_count,
            snapshot.raw_sha256,
            retained_terminal_time,
            retained_deadline,
            source_id,
            snapshot.lifecycle,
        ),
    )
    if changed.rowcount != 1:
        raise AttemptStateError("typed quarantine source changed during prefix admission")


def _retention_clock_or_default(
    terminal_time: object,
    retention_deadline: object,
    default_terminal_time: str,
    default_deadline: str,
) -> tuple[str, str]:
    if isinstance(terminal_time, str) and isinstance(retention_deadline, str):
        try:
            if 0 <= int(terminal_time) <= int(retention_deadline):
                return terminal_time, retention_deadline
        except ValueError:
            pass
    return default_terminal_time, default_deadline


def _read_typed_admission_snapshot(connection: sqlite3.Connection, source_id: str) -> _TypedAdmissionSnapshot:
    row = cast(
        tuple[object, ...] | None,
        _db_one(
            connection.execute(
                "SELECT lifecycle, sequence_start, committed_count, committed_sha256, "
                "certified_prefix_count, coverage_digest, quarantine_opaque, quarantine_disposition, "
                "terminal_time, retention_deadline, block_reason, "
                "(SELECT verified_count FROM capture_read_leg WHERE source_id=capture_source.source_id "
                "AND verified_count IS NOT NULL ORDER BY verified_count DESC,done_next DESC LIMIT 1), "
                "(SELECT verified_sha256 FROM capture_read_leg WHERE source_id=capture_source.source_id "
                "AND verified_count IS NOT NULL ORDER BY verified_count DESC,done_next DESC LIMIT 1) FROM capture_source "
                "WHERE source_id = ? AND source_type = 'quarantine' "
                "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody h "
                "WHERE h.source_id=capture_source.source_id AND h.disposition='pending')",
                (source_id,),
            )
        ),
    )
    if row is None:
        raise QuarantinePublishError("typed quarantine source does not exist")
    return _typed_admission_snapshot(row)


def _quarantine_admission(source_id: str, snapshot: _TypedAdmissionSnapshot) -> QuarantinePrefixAdmission:
    return QuarantinePrefixAdmission(
        source_id,
        snapshot.start_sequence,
        snapshot.start_sequence + snapshot.record_count,
        snapshot.record_count,
        snapshot.raw_sha256,
        snapshot.lifecycle,
    )


def _require_authenticated_admission(
    source_id: str, snapshot: _TypedAdmissionSnapshot, filesystem: StagingFilesystem, page_limit: int
) -> None:
    try:
        source = authenticate_capture_source(filesystem.state_db, source_id, page_limit=page_limit)
    except CaptureSourceIntegrityError as error:
        _hold_source_authentication_mismatch(filesystem, source_id, snapshot)
        raise QuarantineCustodyHoldError("typed source record checkpoint requires custody review") from error
    except InternalAudioStoreError as error:
        if isinstance(error.__cause__, OSError):
            raise QuarantineSourceRetryableError("typed quarantine source read failed") from error
        raise StagingError("typed quarantine prefix authentication is unavailable") from error
    if (
        source.source_type != "quarantine"
        or source.lifecycle != snapshot.lifecycle
        or source.sequence_start != snapshot.start_sequence
        or source.committed_count != snapshot.physical_count
        or source.committed_sha256 != snapshot.physical_sha256
    ):
        raise StagingError("typed quarantine source changed during prefix authentication")
    try:
        with InternalAudioStore(filesystem.state_db, chunk_limit=page_limit) as audio_store:
            prefix_digest = audio_store.prefix_digest(source_id, snapshot.record_count)
    except InternalAudioStoreError as error:
        raise StagingError("typed quarantine prefix authentication is unavailable") from error
    if prefix_digest != snapshot.raw_sha256:
        _hold_source_authentication_mismatch(filesystem, source_id, snapshot)
        raise QuarantineCustodyHoldError("typed verified prefix checksum requires custody review")


_SOURCE_AUTHENTICATION_HOLD = "source_authentication_mismatch"
_SOURCE_HOLD_CHANGES: dict[str, object] = {
    "source_type": "quarantine",
    "lifecycle": "blocked",
    "block_reason": _SOURCE_AUTHENTICATION_HOLD,
    "quarantine_disposition": "unclassified",
    "quarantine_opaque": 0,
    "terminal_reason": None,
    "terminal_time": None,
    "retention_deadline": None,
    "certified_prefix_count": None,
    "coverage_digest": None,
    "retirement_cursor": None,
}


def _source_row(connection: sqlite3.Connection, source_id: str) -> tuple[tuple[str, ...], tuple[object, ...]] | None:
    cursor = connection.execute("SELECT * FROM capture_source WHERE source_id = ?", (source_id,))
    try:
        row = cast(tuple[object, ...] | None, cursor.fetchone())
        if row is None:
            return None
        return tuple(column[0] for column in cursor.description), tuple(row)
    finally:
        cursor.close()


def _hold_source_authentication_mismatch(
    filesystem: StagingFilesystem, source_id: str, inspected: _TypedAdmissionSnapshot
) -> None:
    before: tuple[object, ...] | None = None
    proposed: tuple[object, ...] | None = None
    try:
        with filesystem.state_db.typed_write_transaction() as connection:
            current = _read_typed_admission_snapshot(connection, source_id)
            if current != inspected:
                raise StagingError("typed quarantine source changed before integrity hold")
            full_row = _source_row(connection, source_id)
            if full_row is None:
                raise StagingError("typed quarantine source vanished before integrity hold")
            columns, before = full_row
            phase = AudioPhase(str(before[columns.index("lifecycle")]))
            decision = audio_transition(phase, SourceIntegrityHold())
            if decision.action is not AudioAction.BLOCK or decision.next_phase is not AudioPhase.BLOCKED:
                raise StagingError(decision.reason)
            proposed = tuple(
                _SOURCE_HOLD_CHANGES.get(column, value) for column, value in zip(columns, before, strict=True)
            )
            assignments = ", ".join(f"{column} = ?" for column in _SOURCE_HOLD_CHANGES)
            predicates = " AND ".join(f"{column} IS ?" for column in columns)
            changed = connection.execute(
                f"UPDATE capture_source SET {assignments} WHERE {predicates}",
                (*_SOURCE_HOLD_CHANGES.values(), *before),
            )
            if changed.rowcount != 1:
                raise StagingError("typed quarantine source changed during integrity hold")
    except (OSError, sqlite3.DatabaseError, StateDBError) as error:
        raise_if_sqlite_corrupt(error)
        _reconcile_source_authentication_hold(filesystem, source_id, before, proposed, error)


def _reconcile_source_authentication_hold(
    filesystem: StagingFilesystem,
    source_id: str,
    before: tuple[object, ...] | None,
    proposed: tuple[object, ...] | None,
    error: BaseException,
) -> None:
    if before is None or proposed is None:
        raise_if_sqlite_storage_fault(error)
        raise StagingError("typed quarantine integrity hold failed before mutation") from error
    try:
        with (
            closing(filesystem.state_db.open_connection(read_only=True)) as connection,
            filesystem.state_db.access(connection),
        ):
            durable_row = _source_row(connection, source_id)
    except (OSError, sqlite3.DatabaseError, StateDBError, TransientInternalAudioStorageError) as inspect_error:
        raise_if_sqlite_corrupt(inspect_error)
        raise FatalInternalAudioStorageError("typed quarantine integrity hold outcome is unreadable") from inspect_error
    durable = None if durable_row is None else durable_row[1]
    if proposed is not None and durable == proposed:
        return
    if before is not None and durable == before:
        raise_if_sqlite_storage_fault(error)
        raise StagingError("typed quarantine integrity hold rolled back") from error
    raise FatalInternalAudioStorageError("typed quarantine integrity hold has an ambiguous third state") from error


def admit_quarantined_prefix(
    filesystem: StagingFilesystem,
    source_id: str,
    *,
    page_limit: int = DEFAULT_CHUNK_LIMIT,
    should_defer: Callable[[], bool] = _never_defer,
) -> QuarantinePrefixAdmission:
    """Certify one parseable prefix and start retention for its residual evidence."""
    _validate_attempt_id(source_id)
    if should_defer():
        raise QuarantineSalvageDeferredError("quarantine admission deferred")
    try:
        with (
            closing(filesystem.state_db.open_connection(read_only=True)) as connection,
            filesystem.state_db.access(connection),
        ):
            inspected = _read_typed_admission_snapshot(connection, source_id)
        if not inspected.certification_consistent:
            _hold_source_authentication_mismatch(filesystem, source_id, inspected)
            raise QuarantineCustodyHoldError("typed quarantine prefix certification requires custody review")
        if inspected.disposition == "published_prefix":
            if inspected.terminal_time is None or inspected.retention_deadline is None:
                raise QuarantinePublishError("typed quarantine retention evidence is incomplete")
            return _quarantine_admission(source_id, inspected)
        _require_authenticated_admission(source_id, inspected, filesystem, page_limit)
        if inspected.record_count == 0:
            raise QuarantinePublishError("typed quarantine source has no canonical prefix")
        if should_defer():
            raise QuarantineSalvageDeferredError("quarantine admission deferred")
        now_ns = _wall_clock_ns()
        terminal_time = str(now_ns)
        deadline = str(now_ns + _seconds_to_nanoseconds(filesystem.terminal_retention_seconds))
        with filesystem.state_db.typed_write_transaction() as connection:
            snapshot = _read_typed_admission_snapshot(connection, source_id)
            if snapshot.disposition != "published_prefix" and snapshot != inspected:
                raise AttemptStateError("typed quarantine source changed during prefix admission")
            _persist_typed_admission(connection, source_id, snapshot, terminal_time, deadline)
            return _quarantine_admission(source_id, snapshot)
    except AttemptStateError, QuarantinePublishError, QuarantineSalvageDeferredError:
        raise
    except (OSError, sqlite3.DatabaseError, StateDBError, TypeError, ValueError) as error:
        raise_if_sqlite_storage_fault(error)
        raise StagingError("typed quarantine prefix admission failed") from error


def quarantine_pending(filesystem: StagingFilesystem, reason: str) -> tuple[str, ...]:
    """Move active typed attempts into durable quarantine custody."""
    if not isinstance(reason, str) or not reason.strip():
        raise AttemptStateError("quarantine reason must be a non-empty string")
    return _typed_quarantine_pending(filesystem, reason)


def quarantine_attempt_source(filesystem: StagingFilesystem, attempt_id: str) -> str:
    """Move one preserved typed attempt into quarantine custody."""
    _validate_attempt_id(attempt_id)
    try:
        with filesystem.state_db.typed_write_transaction() as connection:
            row = cast(
                tuple[object, object] | None,
                _db_one(
                    connection.execute(
                        "SELECT source_type, lifecycle FROM capture_source WHERE source_id = ? "
                        "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody h "
                        "WHERE h.source_id=capture_source.source_id AND h.disposition='pending')",
                        (attempt_id,),
                    )
                ),
            )
            if row is None:
                raise AttemptStateError("typed quarantine source does not exist")
            source_type, lifecycle = str(row[0]), str(row[1])
            if source_type == "quarantine" and lifecycle == "blocked":
                return attempt_id
            if source_type != "attempt":
                raise AttemptStateError("typed quarantine source is not an attempt")
            if lifecycle not in {"prepared", "leg_prepared", "receiving", "interrupted"}:
                raise AttemptStateError("attempt source is not an active partial")
            _typed_quarantine_row(
                connection,
                attempt_id,
                lifecycle,
                "attempt source preserved",
                filesystem.terminal_retention_seconds,
            )
    except AttemptStateError:
        raise
    except (OSError, sqlite3.DatabaseError, StateDBError) as error:
        raise_if_sqlite_storage_fault(error)
        raise StagingError("typed quarantine source transition failed") from error
    return attempt_id


def terminalize_prefix_attempt(filesystem: StagingFilesystem, attempt_id: str) -> None:
    """Atomically mark one closed prefix publication as permanently retired.

    The recoverable prefix marker remains in place. The new marker is a
    distinct state-machine stage that wins admission independently of the
    published capture directory.
    """
    _validate_attempt_id(attempt_id)
    with filesystem.device_lock(operation="terminalize_prefix_attempt"):
        _terminalize_prefix_attempt_held(filesystem, attempt_id)


def terminalize_prefix_attempt_held(filesystem: StagingFilesystem, attempt_id: str, held_lease: DeviceLock) -> None:
    """Terminalize one prefix while the caller retains the active spool lease."""
    _validate_attempt_id(attempt_id)
    filesystem.require_device_lock(held_lease)
    _terminalize_prefix_attempt_held(filesystem, attempt_id)


def _terminalize_prefix_attempt_held(filesystem: StagingFilesystem, attempt_id: str) -> None:
    _typed_terminalize_prefix(filesystem, attempt_id)


def _require_confirmed_terminal_prefix(committed: object, verified: object) -> None:
    if committed != verified:
        raise AttemptStateError("unconfirmed rows cannot be terminalized as a prefix")


def _typed_terminalize_prefix(filesystem: StagingFilesystem, attempt_id: str) -> None:
    try:
        with filesystem.state_db.typed_write_transaction() as connection:
            row = cast(
                tuple[object, object, object, object] | None,
                _db_one(
                    connection.execute(
                        "SELECT lifecycle, committed_count, "
                        "EXISTS (SELECT 1 FROM capture_tail WHERE source_id = capture_source.source_id) OR "
                        "EXISTS (SELECT 1 FROM capture_conflict WHERE source_id = capture_source.source_id) OR "
                        "EXISTS (SELECT 1 FROM capture_evidence WHERE source_id = capture_source.source_id), "
                        "COALESCE((SELECT MAX(verified_count) FROM capture_read_leg "
                        "WHERE source_id = capture_source.source_id),0) "
                        "FROM capture_source WHERE source_id = ? AND source_type = 'attempt' "
                        "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody h "
                        "WHERE h.source_id=capture_source.source_id AND h.disposition='pending')",
                        (attempt_id,),
                    )
                ),
            )
            if row is None:
                raise AttemptStateError("typed prefix source does not exist")
            lifecycle = str(row[0])
            try:
                decision = audio_transition(AudioPhase(lifecycle), TerminalPrefix())
            except ValueError as error:
                raise AttemptStateError("attempt source phase is invalid") from error
            if decision.action is AudioAction.IDEMPOTENT:
                return
            if decision.action is not AudioAction.PERSIST or decision.next_phase is not AudioPhase.SEALED_WAITING:
                raise AttemptStateError(decision.reason)
            if type(row[1]) is not int:
                raise AttemptStateError("typed prefix committed count is invalid")
            _require_confirmed_terminal_prefix(row[1], row[3])
            if row[1] == 0 or bool(row[2]):
                _typed_quarantine_row(
                    connection,
                    attempt_id,
                    lifecycle,
                    "terminal prefix residual",
                    filesystem.terminal_retention_seconds,
                )
                return
            cursor = connection.execute(
                "UPDATE capture_source SET lifecycle = 'sealed_waiting', terminal_time = ? "
                "WHERE source_id = ? AND source_type = 'attempt' AND lifecycle = ?",
                (str(_wall_clock_ns()), attempt_id, lifecycle),
            )
            if cursor.rowcount != 1:
                raise AttemptStateError("typed prefix source changed during terminalization")
    except AttemptStateError:
        raise
    except (OSError, sqlite3.DatabaseError, StateDBError) as error:
        raise_if_sqlite_storage_fault(error)
        raise StagingError("typed prefix terminalization failed") from error


def quarantined_attempts(
    filesystem: StagingFilesystem,
    *,
    should_defer: Callable[[], bool] = _never_defer,
) -> tuple[str, ...]:
    """Return parseable typed quarantine sources available for admission."""
    return () if should_defer() else _typed_salvage_source_ids(filesystem)


def sweep_terminal_quarantine(
    filesystem: StagingFilesystem,
    *,
    should_defer: Callable[[], bool] = _never_defer,
    chunk_limit: int = DEFAULT_CHUNK_LIMIT,
) -> SweepResult:
    """Classify and expire terminal typed quarantine evidence."""
    return quarantine_expiry.sweep_terminal_quarantine(
        filesystem.state_db,
        now_ns=_wall_clock_ns(),
        retention_seconds=filesystem.terminal_retention_seconds,
        should_defer=should_defer,
        chunk_limit=chunk_limit,
    )


def quarantine_state(filesystem: StagingFilesystem, source_id: str) -> QuarantineState:
    """Classify one typed quarantine source without mutating its evidence."""
    try:
        with (
            closing(filesystem.state_db.open_connection(read_only=True)) as connection,
            filesystem.state_db.access(connection),
        ):
            row = cast(
                tuple[object, object] | None,
                _db_one(
                    connection.execute(
                        "SELECT quarantine_disposition, quarantine_opaque FROM capture_source "
                        "WHERE source_id = ? AND source_type = 'quarantine'",
                        (source_id,),
                    )
                ),
            )
        if row is None or row[1] == 1:
            return QuarantineState.INVALID_EVIDENCE
        disposition = row[0]
        if disposition in {None, "unclassified"}:
            return QuarantineState.RETRYABLE
        if disposition == "published_prefix":
            return QuarantineState.PUBLISHED
        if disposition == "unprocessable":
            return QuarantineState.UNPROCESSABLE
        return QuarantineState.INVALID_EVIDENCE
    except (OSError, sqlite3.DatabaseError, StateDBError) as error:
        raise_if_sqlite_storage_fault(error)
        return QuarantineState.INVALID_EVIDENCE


def assert_no_pending(filesystem: StagingFilesystem) -> None:
    """Fail closed when preserved partial evidence exists."""
    if pending_attempts(filesystem):
        raise PendingAttemptError("partial staging evidence blocks another READ")


def pending_attempts(filesystem: StagingFilesystem) -> tuple[AttemptDescriptor, ...]:
    """Return active partial attempts from typed SQL custody."""
    try:
        with (
            closing(filesystem.state_db.open_connection(read_only=True)) as connection,
            filesystem.state_db.access(connection),
        ):
            rows = cast(
                list[tuple[object, object, object]],
                _db_all(
                    connection.execute(
                        "SELECT source_id, sequence_start, sequence_limit FROM capture_source "
                        "WHERE source_type = 'attempt' AND lifecycle IN "
                        "('prepared','leg_prepared','receiving','interrupted') "
                        "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody h "
                        "WHERE h.source_id=capture_source.source_id AND h.disposition='pending') ORDER BY source_id"
                    )
                ),
            )
    except (OSError, sqlite3.DatabaseError, StateDBError) as error:
        raise_if_sqlite_storage_fault(error)
        raise PendingAttemptError("typed partial staging cannot be inspected") from error
    from .internal_audio_store import decode_uint64

    return tuple(
        AttemptDescriptor(
            str(row[0]),
            2,
            decode_uint64(cast(bytes, row[1])),
            decode_uint64(cast(bytes, row[2])) - decode_uint64(cast(bytes, row[1])),
        )
        for row in rows
    )

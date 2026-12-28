"""Terminal quarantine classification, retention expiry, and bounded SQL cleanup."""

from __future__ import annotations

import sqlite3
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import cast

from ..domain.internal_audio_machine import (
    QUARANTINE_CUSTODY_HOLD_REASONS,
    MarkUnprocessable,
    QuarantineAction,
    QuarantineDisposition,
    ResidualExpiry,
    quarantine_transition,
)
from .collector_state_db import StateDB, StateDBError, StateKind, StateTransaction, raise_if_sqlite_storage_fault
from .internal_audio_store import DEFAULT_CHUNK_LIMIT, MAX_CHUNK_LIMIT
from .salvage_retention import authorize_salvage_retention, expire_salvage_payload
from .sqlite_compaction import mark_retirement_compaction_pending
from .staging_contract import StagingError
from .staging_filesystem import never_defer

_EXPECTED_CUSTODY_HOLD_COUNT = 2
_CUSTODY_HOLD_REASONS = tuple(sorted(QUARANTINE_CUSTODY_HOLD_REASONS))
if len(_CUSTODY_HOLD_REASONS) != _EXPECTED_CUSTODY_HOLD_COUNT:
    raise RuntimeError("expected exactly two quarantine custody hold reasons")

_EMPTY_SOURCE_DELETE_ELIGIBLE_SQL = (
    "source_type = 'quarantine' AND lifecycle IN ('blocked','covered','retiring') "
    "AND quarantine_disposition IN ('unprocessable','published_prefix') "
    "AND (quarantine_disposition = 'published_prefix' OR "
    "(committed_count = 0 AND NOT EXISTS "
    "(SELECT 1 FROM capture_record WHERE source_id = capture_source.source_id) "
    "AND NOT EXISTS (SELECT 1 FROM capture_tail WHERE source_id = capture_source.source_id) "
    "AND NOT EXISTS (SELECT 1 FROM capture_conflict WHERE source_id = capture_source.source_id) "
    "AND NOT EXISTS (SELECT 1 FROM capture_observation WHERE source_id = capture_source.source_id))) "
    "AND COALESCE(block_reason, '') NOT IN (?, ?) "
    "AND NOT EXISTS (SELECT 1 FROM capture_framing_incident i WHERE i.incident_id = capture_source.source_id) "
    "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody h "
    "WHERE h.source_id=capture_source.source_id "
    "AND (h.disposition='pending' OR h.prior_lifecycle='blocked')) "
    "AND retention_deadline != '' AND retention_deadline NOT GLOB '*[^0-9]*' "
    "AND CAST(retention_deadline AS INTEGER) <= ? "
    "AND lifecycle = 'blocked' AND quarantine_disposition = 'unprocessable' "
    "AND NOT EXISTS (SELECT 1 FROM publication_cohort_member m WHERE m.source_id = capture_source.source_id) "
    "AND NOT EXISTS (SELECT 1 FROM ready_stage_range r WHERE r.source_id = capture_source.source_id) "
    "AND NOT EXISTS (SELECT 1 FROM ready_v2_stage_range r WHERE r.source_id = capture_source.source_id)"
)


@dataclass(frozen=True, slots=True)
class SweepResult:
    """Rows removed and whether a bounded sweep made durable progress."""

    removed_source_ids: tuple[str, ...]
    progressed: bool


def empty_source_delete_eligible_sql() -> str:
    """Expose the empty-source expiry predicate for custody-reference verification."""
    return _EMPTY_SOURCE_DELETE_ELIGIBLE_SQL


def _db_one(cursor: sqlite3.Cursor) -> sqlite3.Row | tuple[object, ...] | None:
    try:
        return cast(sqlite3.Row | tuple[object, ...] | None, cursor.fetchone())
    finally:
        cursor.close()


def _seconds_to_nanoseconds(seconds: float) -> int:
    return int(seconds * 1_000_000_000)


def sweep_terminal_quarantine(
    state_db: StateDB,
    *,
    now_ns: int,
    retention_seconds: float,
    should_defer: Callable[[], bool] = never_defer,
    chunk_limit: int = DEFAULT_CHUNK_LIMIT,
) -> SweepResult:
    """Classify and expire terminal typed quarantine evidence."""
    if type(chunk_limit) is not int or not 0 < chunk_limit <= MAX_CHUNK_LIMIT:
        raise ValueError("chunk_limit must be between 1 and MAX_CHUNK_LIMIT")
    if should_defer():
        return SweepResult((), False)
    return _sweep_terminal_transaction(
        state_db,
        now_ns=now_ns,
        retention_seconds=retention_seconds,
        should_defer=should_defer,
        chunk_limit=chunk_limit,
    )


def _sweep_terminal_transaction(
    state_db: StateDB,
    *,
    now_ns: int,
    retention_seconds: float,
    should_defer: Callable[[], bool],
    chunk_limit: int,
) -> SweepResult:
    removed: list[str] = []
    progressed = False
    try:
        with state_db.typed_write_transaction() as connection:
            changes_before = connection.total_changes
            _classify_standalone_typed_evidence(connection, now_ns, retention_seconds)
            _classify_one_typed_opaque(connection, now_ns, retention_seconds)
            _classify_settled_framing_quarantine(connection, now_ns, retention_seconds)
            _authorize_published_salvage(connection, now_ns, retention_seconds)
            classification_changed = connection.total_changes != changes_before
            expiry_changes_before = connection.total_changes
            removed.extend(_expire_due_quarantine(connection, now_ns, chunk_limit, should_defer))
            expired_rows_removed = connection.total_changes != expiry_changes_before
            progressed = connection.total_changes != changes_before
            _record_sweep_state_changes(
                connection,
                classification_changed=classification_changed,
                expired_rows_removed=expired_rows_removed,
            )
    except (OSError, sqlite3.DatabaseError, StateDBError) as error:
        raise_if_sqlite_storage_fault(error)
        raise StagingError("typed quarantine retention sweep failed") from error
    return SweepResult(tuple(removed), progressed)


def _expire_due_quarantine(
    connection: sqlite3.Connection,
    now_ns: int,
    chunk_limit: int,
    should_defer: Callable[[], bool],
) -> tuple[str, ...]:
    removed: list[str] = []
    remaining = chunk_limit
    if not should_defer():
        source = _next_expired_typed_source(connection, now_ns)
        if source is not None:
            source_removed, spent = _sweep_one_typed_source(connection, source, now_ns, remaining)
            remaining -= spent
            if source_removed:
                removed.append(source)
    if remaining and not should_defer():
        remaining -= _sweep_one_expired_standalone(connection, now_ns, remaining)
    if remaining and not should_defer():
        remaining -= _expire_settled_framing_quarantine(connection, now_ns, remaining, removed)
    if remaining and not should_defer():
        _expire_published_salvage(connection, now_ns, remaining)
    return tuple(removed)


def _record_sweep_state_changes(
    connection: sqlite3.Connection,
    *,
    classification_changed: bool,
    expired_rows_removed: bool,
) -> None:
    if not classification_changed and not expired_rows_removed:
        return
    state = StateTransaction(connection)
    if classification_changed:
        state.mark_publication_changed()
    if expired_rows_removed:
        mark_retirement_compaction_pending(state)
    state.finish()


def _classify_one_typed_opaque(
    connection: sqlite3.Connection,
    now_ns: int,
    retention_seconds: float,
) -> None:
    row = cast(
        tuple[object] | None,
        _db_one(
            connection.execute(
                "SELECT source_id FROM capture_source WHERE source_type = 'quarantine' "
                "AND quarantine_opaque = 1 AND quarantine_disposition = 'unclassified' "
                "AND COALESCE(block_reason, '') NOT IN (?, ?) ORDER BY source_id LIMIT 1",
                _CUSTODY_HOLD_REASONS,
            )
        ),
    )
    if row is not None:
        _classify_typed_opaque(
            connection,
            str(row[0]),
            (None, "blocked", "unclassified", 1),
            now_ns,
            retention_seconds,
        )


def _next_expired_typed_source(connection: sqlite3.Connection, now_ns: int) -> str | None:
    row = cast(
        tuple[object] | None,
        _db_one(
            connection.execute(
                "SELECT source_id FROM capture_source WHERE "
                "source_type = 'quarantine' AND lifecycle IN ('blocked','covered','retiring') "
                "AND quarantine_disposition IN ('unprocessable','published_prefix') "
                "AND (quarantine_disposition = 'published_prefix' OR "
                "(committed_count = 0 AND NOT EXISTS "
                "(SELECT 1 FROM capture_record WHERE source_id = capture_source.source_id) "
                "AND NOT EXISTS (SELECT 1 FROM capture_tail WHERE source_id = capture_source.source_id) "
                "AND NOT EXISTS (SELECT 1 FROM capture_conflict WHERE source_id = capture_source.source_id) "
                "AND NOT EXISTS (SELECT 1 FROM capture_observation WHERE source_id = capture_source.source_id))) "
                "AND COALESCE(block_reason, '') NOT IN (?, ?) "
                "AND NOT EXISTS (SELECT 1 FROM capture_framing_incident i WHERE i.incident_id = capture_source.source_id) "
                "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody h "
                "WHERE h.source_id=capture_source.source_id "
                "AND (h.disposition='pending' OR h.prior_lifecycle='blocked')) "
                "AND retention_deadline != '' AND retention_deadline NOT GLOB '*[^0-9]*' "
                "AND CAST(retention_deadline AS INTEGER) <= ? AND ("
                "EXISTS (SELECT 1 FROM capture_tail WHERE source_id = capture_source.source_id) OR "
                "EXISTS (SELECT 1 FROM capture_conflict WHERE source_id = capture_source.source_id) OR "
                "EXISTS (SELECT 1 FROM capture_evidence WHERE source_id = capture_source.source_id) OR "
                "(source_type = 'quarantine' AND lifecycle IN ('blocked','covered','retiring') "
                "AND quarantine_disposition IN ('unprocessable','published_prefix') "
                "AND (quarantine_disposition = 'published_prefix' OR "
                "(committed_count = 0 AND NOT EXISTS "
                "(SELECT 1 FROM capture_record WHERE source_id = capture_source.source_id) "
                "AND NOT EXISTS (SELECT 1 FROM capture_tail WHERE source_id = capture_source.source_id) "
                "AND NOT EXISTS (SELECT 1 FROM capture_conflict WHERE source_id = capture_source.source_id) "
                "AND NOT EXISTS (SELECT 1 FROM capture_observation WHERE source_id = capture_source.source_id))) "
                "AND COALESCE(block_reason, '') NOT IN (?, ?) "
                "AND NOT EXISTS (SELECT 1 FROM capture_framing_incident i WHERE i.incident_id = capture_source.source_id) "
                "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody h "
                "WHERE h.source_id=capture_source.source_id "
                "AND (h.disposition='pending' OR h.prior_lifecycle='blocked')) "
                "AND retention_deadline != '' AND retention_deadline NOT GLOB '*[^0-9]*' "
                "AND CAST(retention_deadline AS INTEGER) <= ? "
                "AND lifecycle = 'blocked' AND quarantine_disposition = 'unprocessable' "
                "AND NOT EXISTS (SELECT 1 FROM publication_cohort_member m WHERE m.source_id = capture_source.source_id) "
                "AND NOT EXISTS (SELECT 1 FROM ready_stage_range r WHERE r.source_id = capture_source.source_id) "
                "AND NOT EXISTS (SELECT 1 FROM ready_v2_stage_range r WHERE r.source_id = capture_source.source_id)"
                ")) ORDER BY source_id LIMIT 1",
                (*_CUSTODY_HOLD_REASONS, now_ns, *_CUSTODY_HOLD_REASONS, now_ns),
            )
        ),
    )
    return None if row is None else str(row[0])


def _sweep_one_typed_source(
    connection: sqlite3.Connection, source_id: str, now_ns: int, chunk_limit: int
) -> tuple[bool, int]:
    row = cast(
        tuple[object, object, object, object, object] | None,
        _db_one(
            connection.execute(
                "SELECT retention_deadline, lifecycle, quarantine_disposition, quarantine_opaque, block_reason "
                "FROM capture_source WHERE source_id = ?",
                (source_id,),
            )
        ),
    )
    if row is None or not _typed_retention_expired(row, now_ns):
        return False, 0
    try:
        disposition = QuarantineDisposition(str(row[2]))
    except ValueError:
        return False, 0
    residual = quarantine_transition(disposition, ResidualExpiry())
    if residual.action is not QuarantineAction.RETIRE:
        return False, 0
    remaining = chunk_limit
    if remaining:
        remaining -= _delete_typed_evidence_chunks(connection, source_id, now_ns, remaining)
    if remaining:
        remaining -= _delete_typed_children(connection, "capture_tail", source_id, now_ns, remaining)
    if remaining:
        remaining -= _delete_typed_children(connection, "capture_conflict", source_id, now_ns, remaining)
    if remaining:
        remaining -= _delete_typed_evidence_parent(connection, source_id, now_ns, remaining)
    removed = _delete_expired_typed_source(connection, source_id, now_ns)
    return removed, chunk_limit - remaining


_TYPED_CHILD_DELETE_SQL = {
    "capture_tail": (
        "DELETE FROM capture_tail WHERE source_id = ? AND source_id IN ("
        "SELECT source_id FROM capture_tail WHERE source_id = ? ORDER BY source_id LIMIT ?) "
        "AND EXISTS (SELECT 1 FROM capture_source WHERE source_id = ? AND "
        "source_type = 'quarantine' AND lifecycle IN ('blocked','covered','retiring') "
        "AND quarantine_disposition IN ('unprocessable','published_prefix') "
        "AND (quarantine_disposition = 'published_prefix' OR "
        "(committed_count = 0 AND NOT EXISTS "
        "(SELECT 1 FROM capture_record WHERE source_id = capture_source.source_id) "
        "AND NOT EXISTS (SELECT 1 FROM capture_tail WHERE source_id = capture_source.source_id) "
        "AND NOT EXISTS (SELECT 1 FROM capture_conflict WHERE source_id = capture_source.source_id) "
        "AND NOT EXISTS (SELECT 1 FROM capture_observation WHERE source_id = capture_source.source_id))) "
        "AND COALESCE(block_reason, '') NOT IN (?, ?) "
        "AND NOT EXISTS (SELECT 1 FROM capture_framing_incident i WHERE i.incident_id = capture_source.source_id) "
        "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody h "
        "WHERE h.source_id=capture_source.source_id "
        "AND (h.disposition='pending' OR h.prior_lifecycle='blocked')) "
        "AND retention_deadline != '' AND retention_deadline NOT GLOB '*[^0-9]*' "
        "AND CAST(retention_deadline AS INTEGER) <= ?)"
    ),
    "capture_conflict": (
        "DELETE FROM capture_conflict WHERE source_id = ? AND chunk_ordinal IN ("
        "SELECT chunk_ordinal FROM capture_conflict WHERE source_id = ? ORDER BY chunk_ordinal LIMIT ?) "
        "AND EXISTS (SELECT 1 FROM capture_source WHERE source_id = ? AND "
        "source_type = 'quarantine' AND lifecycle IN ('blocked','covered','retiring') "
        "AND quarantine_disposition IN ('unprocessable','published_prefix') "
        "AND (quarantine_disposition = 'published_prefix' OR "
        "(committed_count = 0 AND NOT EXISTS "
        "(SELECT 1 FROM capture_record WHERE source_id = capture_source.source_id) "
        "AND NOT EXISTS (SELECT 1 FROM capture_tail WHERE source_id = capture_source.source_id) "
        "AND NOT EXISTS (SELECT 1 FROM capture_conflict WHERE source_id = capture_source.source_id) "
        "AND NOT EXISTS (SELECT 1 FROM capture_observation WHERE source_id = capture_source.source_id))) "
        "AND COALESCE(block_reason, '') NOT IN (?, ?) "
        "AND NOT EXISTS (SELECT 1 FROM capture_framing_incident i WHERE i.incident_id = capture_source.source_id) "
        "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody h "
        "WHERE h.source_id=capture_source.source_id "
        "AND (h.disposition='pending' OR h.prior_lifecycle='blocked')) "
        "AND retention_deadline != '' AND retention_deadline NOT GLOB '*[^0-9]*' "
        "AND CAST(retention_deadline AS INTEGER) <= ?)"
    ),
}


def _delete_typed_children(
    connection: sqlite3.Connection,
    table: str,
    source_id: str,
    now_ns: int,
    limit: int,
) -> int:
    if limit <= 0:
        return 0
    deleted = connection.execute(
        _TYPED_CHILD_DELETE_SQL[table],
        (source_id, source_id, limit, source_id, *_CUSTODY_HOLD_REASONS, now_ns),
    )
    return deleted.rowcount


def _delete_typed_evidence_chunks(connection: sqlite3.Connection, source_id: str, now_ns: int, limit: int) -> int:
    if limit <= 0:
        return 0
    deleted = connection.execute(
        "DELETE FROM capture_evidence_chunk WHERE (evidence_id, chunk_ordinal) IN ("
        "SELECT c.evidence_id, c.chunk_ordinal FROM capture_evidence_chunk c "
        "JOIN capture_evidence e ON e.evidence_id = c.evidence_id "
        "WHERE e.source_id = ? ORDER BY c.evidence_id, c.chunk_ordinal LIMIT ?) "
        "AND EXISTS (SELECT 1 FROM capture_source WHERE source_id = ? AND "
        "source_type = 'quarantine' AND lifecycle IN ('blocked','covered','retiring') "
        "AND quarantine_disposition IN ('unprocessable','published_prefix') "
        "AND (quarantine_disposition = 'published_prefix' OR "
        "(committed_count = 0 AND NOT EXISTS "
        "(SELECT 1 FROM capture_record WHERE source_id = capture_source.source_id) "
        "AND NOT EXISTS (SELECT 1 FROM capture_tail WHERE source_id = capture_source.source_id) "
        "AND NOT EXISTS (SELECT 1 FROM capture_conflict WHERE source_id = capture_source.source_id) "
        "AND NOT EXISTS (SELECT 1 FROM capture_observation WHERE source_id = capture_source.source_id))) "
        "AND COALESCE(block_reason, '') NOT IN (?, ?) "
        "AND NOT EXISTS (SELECT 1 FROM capture_framing_incident i WHERE i.incident_id = capture_source.source_id) "
        "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody h "
        "WHERE h.source_id=capture_source.source_id "
        "AND (h.disposition='pending' OR h.prior_lifecycle='blocked')) "
        "AND retention_deadline != '' AND retention_deadline NOT GLOB '*[^0-9]*' "
        "AND CAST(retention_deadline AS INTEGER) <= ?)",
        (source_id, limit, source_id, *_CUSTODY_HOLD_REASONS, now_ns),
    )
    return deleted.rowcount


def _delete_typed_evidence_parent(connection: sqlite3.Connection, source_id: str, now_ns: int, limit: int) -> int:
    deleted = connection.execute(
        "DELETE FROM capture_evidence WHERE evidence_id IN ("
        "SELECT evidence_id FROM capture_evidence WHERE source_id = ? "
        "AND NOT EXISTS (SELECT 1 FROM capture_evidence_chunk c WHERE c.evidence_id = capture_evidence.evidence_id) "
        "ORDER BY evidence_id LIMIT ?) "
        "AND EXISTS (SELECT 1 FROM capture_source WHERE source_id = ? AND "
        "source_type = 'quarantine' AND lifecycle IN ('blocked','covered','retiring') "
        "AND quarantine_disposition IN ('unprocessable','published_prefix') "
        "AND (quarantine_disposition = 'published_prefix' OR "
        "(committed_count = 0 AND NOT EXISTS "
        "(SELECT 1 FROM capture_record WHERE source_id = capture_source.source_id) "
        "AND NOT EXISTS (SELECT 1 FROM capture_tail WHERE source_id = capture_source.source_id) "
        "AND NOT EXISTS (SELECT 1 FROM capture_conflict WHERE source_id = capture_source.source_id) "
        "AND NOT EXISTS (SELECT 1 FROM capture_observation WHERE source_id = capture_source.source_id))) "
        "AND COALESCE(block_reason, '') NOT IN (?, ?) "
        "AND NOT EXISTS (SELECT 1 FROM capture_framing_incident i WHERE i.incident_id = capture_source.source_id) "
        "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody h "
        "WHERE h.source_id=capture_source.source_id "
        "AND (h.disposition='pending' OR h.prior_lifecycle='blocked')) "
        "AND retention_deadline != '' AND retention_deadline NOT GLOB '*[^0-9]*' "
        "AND CAST(retention_deadline AS INTEGER) <= ?)",
        (source_id, limit, source_id, *_CUSTODY_HOLD_REASONS, now_ns),
    )
    return deleted.rowcount


def _classify_typed_opaque(
    connection: sqlite3.Connection,
    source_id: str,
    row: tuple[object, object, object, object] | None,
    now_ns: int,
    retention_seconds: float,
) -> bool:
    if row is None or row[3] != 1 or row[2] not in {None, "unclassified"}:
        return False
    decision = quarantine_transition(
        QuarantineDisposition.UNCLASSIFIED,
        MarkUnprocessable("opaque typed quarantine evidence"),
    )
    if decision.action is not QuarantineAction.MARK_UNPROCESSABLE:
        return False
    terminal_time = str(now_ns)
    deadline = str(now_ns + _seconds_to_nanoseconds(retention_seconds))
    connection.execute(
        "UPDATE capture_source SET quarantine_disposition = 'unprocessable', "
        "terminal_reason = 'opaque typed quarantine evidence', terminal_time = ?, "
        "retention_deadline = ?, certified_prefix_count = NULL, coverage_digest = NULL "
        "WHERE source_id = ? AND source_type = 'quarantine' "
        "AND quarantine_disposition IN ('unclassified') "
        "AND COALESCE(block_reason, '') NOT IN (?, ?)",
        (terminal_time, deadline, source_id, *_CUSTODY_HOLD_REASONS),
    )
    return True


def _typed_retention_expired(row: tuple[object, object, object, object, object], now_ns: int) -> bool:
    if (
        row[0] is None
        or row[1] not in {"blocked", "covered", "retiring"}
        or row[2] not in {"published_prefix", "unprocessable"}
        or row[4] in QUARANTINE_CUSTODY_HOLD_REASONS
    ):
        return False
    try:
        return now_ns >= int(cast(str, row[0]))
    except TypeError, ValueError:
        return False


def _classify_standalone_typed_evidence(
    connection: sqlite3.Connection,
    now_ns: int,
    retention_seconds: float,
) -> None:
    """Give unlinked evidence its own terminal lifecycle and retention clock."""
    decision = quarantine_transition(
        QuarantineDisposition.UNCLASSIFIED,
        MarkUnprocessable("standalone typed quarantine evidence"),
    )
    if decision.action is not QuarantineAction.MARK_UNPROCESSABLE:
        return
    terminal_time = str(now_ns)
    deadline = str(now_ns + _seconds_to_nanoseconds(retention_seconds))
    connection.execute(
        "UPDATE capture_evidence SET disposition = 'unprocessable', "
        "terminal_reason = 'standalone typed quarantine evidence', terminal_time = ?, retention_deadline = ? "
        "WHERE evidence_id = (SELECT evidence_id FROM capture_evidence "
        "WHERE source_id IS NULL AND disposition = 'unclassified' ORDER BY evidence_id LIMIT 1)",
        (terminal_time, deadline),
    )


def _sweep_one_expired_standalone(connection: sqlite3.Connection, now_ns: int, limit: int) -> int:
    row = cast(
        tuple[object, object] | None,
        _db_one(
            connection.execute(
                "SELECT evidence_id, disposition FROM capture_evidence WHERE source_id IS NULL "
                "AND disposition IN ('published_prefix','unprocessable') "
                "AND retention_deadline != '' AND retention_deadline NOT GLOB '*[^0-9]*' "
                "AND CAST(retention_deadline AS INTEGER) <= ? ORDER BY evidence_id LIMIT 1",
                (now_ns,),
            )
        ),
    )
    if row is None:
        return 0
    decision = quarantine_transition(QuarantineDisposition(str(row[1])), ResidualExpiry())
    if decision.action is not QuarantineAction.RETIRE:
        return 0
    evidence_id = str(row[0])
    spent = connection.execute(
        "DELETE FROM capture_evidence_chunk WHERE evidence_id = ? AND chunk_ordinal IN ("
        "SELECT chunk_ordinal FROM capture_evidence_chunk WHERE evidence_id = ? ORDER BY chunk_ordinal LIMIT ?) "
        "AND EXISTS (SELECT 1 FROM capture_evidence WHERE evidence_id = ? AND source_id IS NULL "
        "AND disposition IN ('published_prefix','unprocessable') AND retention_deadline != '' "
        "AND retention_deadline NOT GLOB '*[^0-9]*' AND CAST(retention_deadline AS INTEGER) <= ?)",
        (evidence_id, evidence_id, limit, evidence_id, now_ns),
    ).rowcount
    if spent < limit:
        spent += connection.execute(
            "DELETE FROM capture_evidence WHERE evidence_id = ? "
            "AND source_id IS NULL AND disposition IN ('published_prefix','unprocessable') "
            "AND retention_deadline != '' AND retention_deadline NOT GLOB '*[^0-9]*' "
            "AND CAST(retention_deadline AS INTEGER) <= ? "
            "AND NOT EXISTS (SELECT 1 FROM capture_evidence_chunk WHERE evidence_id = ?)",
            (evidence_id, now_ns, evidence_id),
        ).rowcount
    return spent


def _delete_expired_typed_source(
    connection: sqlite3.Connection,
    source_id: str,
    now_ns: int,
) -> bool:
    deleted = connection.execute(
        "DELETE FROM capture_source WHERE source_id = ? AND "
        "source_type = 'quarantine' AND lifecycle IN ('blocked','covered','retiring') "
        "AND quarantine_disposition IN ('unprocessable','published_prefix') "
        "AND (quarantine_disposition = 'published_prefix' OR "
        "(committed_count = 0 AND NOT EXISTS "
        "(SELECT 1 FROM capture_record WHERE source_id = capture_source.source_id) "
        "AND NOT EXISTS (SELECT 1 FROM capture_tail WHERE source_id = capture_source.source_id) "
        "AND NOT EXISTS (SELECT 1 FROM capture_conflict WHERE source_id = capture_source.source_id) "
        "AND NOT EXISTS (SELECT 1 FROM capture_observation WHERE source_id = capture_source.source_id))) "
        "AND COALESCE(block_reason, '') NOT IN (?, ?) "
        "AND NOT EXISTS (SELECT 1 FROM capture_framing_incident i WHERE i.incident_id = capture_source.source_id) "
        "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody h "
        "WHERE h.source_id=capture_source.source_id "
        "AND (h.disposition='pending' OR h.prior_lifecycle='blocked')) "
        "AND retention_deadline != '' AND retention_deadline NOT GLOB '*[^0-9]*' "
        "AND CAST(retention_deadline AS INTEGER) <= ? "
        "AND NOT EXISTS (SELECT 1 FROM capture_tail WHERE source_id = capture_source.source_id) "
        "AND NOT EXISTS (SELECT 1 FROM capture_conflict WHERE source_id = capture_source.source_id) "
        "AND NOT EXISTS (SELECT 1 FROM capture_evidence WHERE source_id = ?) "
        "AND lifecycle = 'blocked' AND quarantine_disposition = 'unprocessable' "
        "AND NOT EXISTS (SELECT 1 FROM publication_cohort_member m WHERE m.source_id = capture_source.source_id) "
        "AND NOT EXISTS (SELECT 1 FROM ready_stage_range r WHERE r.source_id = capture_source.source_id) "
        "AND NOT EXISTS (SELECT 1 FROM ready_v2_stage_range r WHERE r.source_id = capture_source.source_id)",
        (source_id, *_CUSTODY_HOLD_REASONS, now_ns, source_id),
    )
    removed = deleted.rowcount == 1
    if removed:
        connection.execute(
            "DELETE FROM state WHERE kind=? AND id LIKE ?",
            (StateKind.CAPTURE_READ_ORDER.value, f"{source_id}:%"),
        )
        connection.execute(
            "DELETE FROM state WHERE kind=? AND id=?",
            (StateKind.PACKET_SUMMARY.value, source_id),
        )
    return removed


_CLASSIFY_SETTLED_FRAMING_SQL = (
    "UPDATE capture_source SET quarantine_disposition = 'unprocessable', "
    "terminal_reason = 'settled framing quarantine', terminal_time = ?, "
    "retention_deadline = ?, certified_prefix_count = NULL, coverage_digest = NULL "
    "WHERE source_type = 'quarantine' AND lifecycle = 'blocked' AND block_reason = 'framing_unresolved' "
    "AND quarantine_disposition = 'unclassified' AND retention_deadline IS NULL "
    "AND NOT EXISTS (SELECT 1 FROM capture_record r WHERE r.source_id = capture_source.source_id) "
    "AND NOT EXISTS (SELECT 1 FROM capture_tail t WHERE t.source_id = capture_source.source_id) "
    "AND NOT EXISTS (SELECT 1 FROM capture_observation o WHERE o.source_id = capture_source.source_id) "
    "AND NOT EXISTS (SELECT 1 FROM capture_conflict c WHERE c.source_id = capture_source.source_id) "
    "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody h "
    "WHERE h.source_id = capture_source.source_id AND (h.disposition = 'pending' OR h.prior_lifecycle = 'blocked')) "
    "AND ("
    "EXISTS (SELECT 1 FROM capture_framing_incident i "
    "WHERE i.incident_id = capture_source.source_id AND i.status = 'settled' AND i.verified_conflict = 0) "
    "OR ("
    "NOT EXISTS (SELECT 1 FROM capture_framing_incident i WHERE i.incident_id = capture_source.source_id) "
    "AND EXISTS (SELECT 1 FROM capture_recovery_candidate c "
    "JOIN capture_framing_incident i ON i.incident_id = c.incident_id "
    "WHERE c.source_id = capture_source.source_id AND i.status = 'settled' AND i.verified_conflict = 0) "
    "AND NOT EXISTS (SELECT 1 FROM capture_recovery_candidate c "
    "JOIN capture_framing_incident i ON i.incident_id = c.incident_id "
    "WHERE c.source_id = capture_source.source_id AND (i.status != 'settled' OR i.verified_conflict != 0))"
    ")"
    ")"
)

_NEXT_EXPIRED_SETTLED_FRAMING_SQL = (
    "SELECT source_id FROM capture_source "
    "WHERE source_type = 'quarantine' AND lifecycle = 'blocked' AND block_reason = 'framing_unresolved' "
    "AND quarantine_disposition = 'unprocessable' AND terminal_reason = 'settled framing quarantine' "
    "AND NOT EXISTS (SELECT 1 FROM capture_record r WHERE r.source_id = capture_source.source_id) "
    "AND NOT EXISTS (SELECT 1 FROM capture_tail t WHERE t.source_id = capture_source.source_id) "
    "AND NOT EXISTS (SELECT 1 FROM capture_observation o WHERE o.source_id = capture_source.source_id) "
    "AND NOT EXISTS (SELECT 1 FROM capture_conflict c WHERE c.source_id = capture_source.source_id) "
    "AND retention_deadline != '' AND retention_deadline NOT GLOB '*[^0-9]*' "
    "AND CAST(retention_deadline AS INTEGER) <= ? "
    "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody h "
    "WHERE h.source_id = capture_source.source_id AND (h.disposition = 'pending' OR h.prior_lifecycle = 'blocked')) "
    "AND ("
    "EXISTS (SELECT 1 FROM capture_framing_incident i "
    "WHERE i.incident_id = capture_source.source_id AND i.status = 'settled' AND i.verified_conflict = 0) "
    "OR ("
    "NOT EXISTS (SELECT 1 FROM capture_framing_incident i WHERE i.incident_id = capture_source.source_id) "
    "AND EXISTS (SELECT 1 FROM capture_recovery_candidate c "
    "JOIN capture_framing_incident i ON i.incident_id = c.incident_id "
    "WHERE c.source_id = capture_source.source_id AND i.status = 'settled' AND i.verified_conflict = 0) "
    "AND NOT EXISTS (SELECT 1 FROM capture_recovery_candidate c "
    "JOIN capture_framing_incident i ON i.incident_id = c.incident_id "
    "WHERE c.source_id = capture_source.source_id AND (i.status != 'settled' OR i.verified_conflict != 0))"
    ")"
    ") "
    "AND NOT EXISTS (SELECT 1 FROM publication_cohort_member m WHERE m.source_id = capture_source.source_id) "
    "AND NOT EXISTS (SELECT 1 FROM ready_stage_range r WHERE r.source_id = capture_source.source_id) "
    "AND NOT EXISTS (SELECT 1 FROM ready_v2_stage_range r WHERE r.source_id = capture_source.source_id) "
    "AND ("
    "EXISTS (SELECT 1 FROM capture_record r WHERE r.source_id = capture_source.source_id) OR "
    "EXISTS (SELECT 1 FROM capture_tail t WHERE t.source_id = capture_source.source_id) OR "
    "EXISTS (SELECT 1 FROM capture_conflict c WHERE c.source_id = capture_source.source_id) OR "
    "EXISTS (SELECT 1 FROM capture_observation o WHERE o.source_id = capture_source.source_id) OR "
    "EXISTS (SELECT 1 FROM capture_evidence e WHERE e.source_id = capture_source.source_id) OR "
    "NOT EXISTS (SELECT 1 FROM capture_framing_incident i WHERE i.incident_id = capture_source.source_id)"
    ") ORDER BY source_id LIMIT 1"
)


def _classify_settled_framing_quarantine(
    connection: sqlite3.Connection,
    now_ns: int,
    retention_seconds: float,
) -> None:
    """Start the retention clock on framing_unresolved sources whose incident is settled without conflict."""
    decision = quarantine_transition(
        QuarantineDisposition.UNCLASSIFIED,
        MarkUnprocessable("settled framing quarantine"),
    )
    if decision.action is not QuarantineAction.MARK_UNPROCESSABLE:
        return
    terminal_time = str(now_ns)
    deadline = str(now_ns + _seconds_to_nanoseconds(retention_seconds))
    connection.execute(_CLASSIFY_SETTLED_FRAMING_SQL, (terminal_time, deadline))


def _next_expired_settled_framing_source(connection: sqlite3.Connection, now_ns: int) -> str | None:
    row = cast(
        tuple[object] | None,
        _db_one(connection.execute(_NEXT_EXPIRED_SETTLED_FRAMING_SQL, (now_ns,))),
    )
    return None if row is None else str(row[0])


def _delete_settled_framing_payloads(connection: sqlite3.Connection, source_id: str, limit: int) -> int:
    remaining = limit
    for sql, three_args in (
        (
            (
                "DELETE FROM capture_record WHERE source_id = ? AND ordinal IN "
                "(SELECT ordinal FROM capture_record WHERE source_id = ? ORDER BY ordinal LIMIT ?)"
            ),
            True,
        ),
        (
            (
                "DELETE FROM capture_tail WHERE source_id = ? AND source_id IN "
                "(SELECT source_id FROM capture_tail WHERE source_id = ? LIMIT ?)"
            ),
            True,
        ),
        (
            (
                "DELETE FROM capture_conflict WHERE source_id = ? AND chunk_ordinal IN "
                "(SELECT chunk_ordinal FROM capture_conflict WHERE source_id = ? ORDER BY chunk_ordinal LIMIT ?)"
            ),
            True,
        ),
        ("DELETE FROM capture_observation_chunk WHERE source_id = ? AND ? >= 0", False),
        ("DELETE FROM capture_observation WHERE source_id = ? AND ? >= 0", False),
        (
            (
                "DELETE FROM capture_evidence_chunk WHERE (evidence_id, chunk_ordinal) IN "
                "(SELECT c.evidence_id, c.chunk_ordinal FROM capture_evidence_chunk c "
                "JOIN capture_evidence e ON e.evidence_id = c.evidence_id "
                "WHERE e.source_id = ? ORDER BY c.evidence_id, c.chunk_ordinal LIMIT ?)"
            ),
            False,
        ),
        (
            (
                "DELETE FROM capture_evidence WHERE evidence_id IN "
                "(SELECT evidence_id FROM capture_evidence WHERE source_id = ? "
                "AND NOT EXISTS (SELECT 1 FROM capture_evidence_chunk c WHERE c.evidence_id = capture_evidence.evidence_id) "
                "ORDER BY evidence_id LIMIT ?)"
            ),
            False,
        ),
    ):
        if remaining <= 0:
            break
        params = (source_id, source_id, remaining) if three_args else (source_id, remaining)
        remaining -= connection.execute(sql, params).rowcount
    return limit - remaining


def _expire_settled_framing_quarantine(
    connection: sqlite3.Connection,
    now_ns: int,
    chunk_limit: int,
    removed: list[str],
) -> int:
    source_id = _next_expired_settled_framing_source(connection, now_ns)
    if source_id is None:
        return 0
    spent = _delete_settled_framing_payloads(connection, source_id, chunk_limit)
    has_payload = _db_one(
        connection.execute(
            "SELECT 1 WHERE EXISTS (SELECT 1 FROM capture_record WHERE source_id = ?) OR "
            "EXISTS (SELECT 1 FROM capture_tail WHERE source_id = ?) OR "
            "EXISTS (SELECT 1 FROM capture_conflict WHERE source_id = ?) OR "
            "EXISTS (SELECT 1 FROM capture_observation WHERE source_id = ?) OR "
            "EXISTS (SELECT 1 FROM capture_evidence WHERE source_id = ?)",
            (source_id, source_id, source_id, source_id, source_id),
        )
    )
    has_incident = _db_one(
        connection.execute("SELECT 1 FROM capture_framing_incident WHERE incident_id = ?", (source_id,))
    )
    if has_payload is None and has_incident is None:
        connection.execute("DELETE FROM capture_recovery_candidate WHERE source_id = ?", (source_id,))
        connection.execute("DELETE FROM capture_read_leg WHERE source_id = ?", (source_id,))
        deleted = connection.execute("DELETE FROM capture_source WHERE source_id = ?", (source_id,))
        if deleted.rowcount > 0:
            connection.execute(
                "DELETE FROM state WHERE kind=? AND id LIKE ?",
                (StateKind.CAPTURE_READ_ORDER.value, f"{source_id}:%"),
            )
            removed.append(source_id)
    return spent


def _authorize_published_salvage(connection: sqlite3.Connection, now_ns: int, retention_seconds: float) -> None:
    rows = connection.execute(
        "SELECT s.source_id FROM capture_source s WHERE s.source_type='quarantine' AND s.lifecycle='blocked' "
        "AND s.block_reason='framing_unresolved' "
        "AND NOT EXISTS (SELECT 1 FROM state t WHERE t.kind=? AND t.id=s.source_id) "
        "AND EXISTS (SELECT 1 FROM state r WHERE r.kind=? AND r.id LIKE s.source_id || ':%') "
        "ORDER BY s.source_id",
        (StateKind.SALVAGE_SOURCE_TERMINAL.value, StateKind.SALVAGE_PUBLICATION_RECEIPT.value),
    )
    for (source_id,) in cast(Iterable[tuple[str]], rows):
        if authorize_salvage_retention(connection, source_id, now_ns, _seconds_to_nanoseconds(retention_seconds)):
            break


def _expire_published_salvage(connection: sqlite3.Connection, now_ns: int, limit: int) -> None:
    rows = connection.execute(
        "SELECT s.source_id FROM capture_source s JOIN state t ON t.kind=? AND t.id=s.source_id "
        "WHERE s.retention_deadline != '' AND s.retention_deadline NOT GLOB '*[^0-9]*' "
        "AND CAST(s.retention_deadline AS INTEGER) <= ? ORDER BY s.source_id",
        (StateKind.SALVAGE_SOURCE_TERMINAL.value, now_ns),
    )
    for (source_id,) in cast(Iterable[tuple[str]], rows):
        if expire_salvage_payload(connection, source_id, now_ns, limit):
            break

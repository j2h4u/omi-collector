"""Read-only audio-custody inventory queries over ``capture_source``."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from typing import cast

from .collector_state_db import StateDB, StateDBError, raise_if_sqlite_storage_fault
from .internal_audio_store import CaptureSource, InternalAudioStoreError, read_capture_source
from .ready_bundles import ReadyBundleError
from .staging_contract import AttemptStateError, StagingError

_ATTEMPT_SQL = (
    "SELECT source_id FROM capture_source "
    "WHERE source_type = 'attempt' AND lifecycle IN ('prepared','leg_prepared','receiving','interrupted') "
    "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody h "
    "WHERE h.source_id=capture_source.source_id AND h.disposition='pending') ORDER BY source_id"
)
_ATTEMPT_WITH_SEALED_SQL = (
    "SELECT source_id FROM capture_source "
    "WHERE source_type = 'attempt' AND lifecycle IN ('prepared','leg_prepared','receiving','interrupted','sealed_waiting') "
    "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody h "
    "WHERE h.source_id=capture_source.source_id AND h.disposition='pending') ORDER BY source_id"
)


def _db_all(cursor: sqlite3.Cursor) -> list[sqlite3.Row] | list[tuple[object, ...]]:
    try:
        return cursor.fetchall()
    finally:
        cursor.close()


def cached_draft_frontier(state_db: StateDB) -> int | None:
    try:
        with (
            closing(state_db.open_connection(read_only=True)) as connection,
            state_db.access(connection),
        ):
            rows = cast(
                list[tuple[object, object]],
                _db_all(
                    connection.execute(
                        "SELECT source.sequence_start, MAX(leg.verified_count) FROM capture_source source "
                        "JOIN capture_read_leg leg ON leg.source_id=source.source_id "
                        "WHERE source.source_type = 'draft' AND leg.verified_count > 0 "
                        "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody h "
                        "WHERE h.source_id=source.source_id AND h.disposition='pending') GROUP BY source.source_id"
                    )
                ),
            )
    except (OSError, sqlite3.DatabaseError, StateDBError) as error:
        raise_if_sqlite_storage_fault(error)
        raise StagingError("typed draft frontier is unreadable") from error
    return max((int.from_bytes(cast(bytes, row[0]), "big") + cast(int, row[1]) for row in rows), default=None)


def typed_publication_source_ids(state_db: StateDB) -> tuple[str, ...]:
    """List SQL sources that the canonical publisher can admit or resume."""
    try:
        with (
            closing(state_db.open_connection(read_only=True)) as connection,
            state_db.access(connection),
        ):
            rows = cast(
                list[tuple[object]],
                _db_all(
                    connection.execute(
                        "SELECT source.source_id FROM capture_source source "
                        "WHERE (source.lifecycle='blocked' OR (source.lifecycle='sealed_waiting' AND (EXISTS ("
                        "SELECT 1 FROM capture_read_leg leg WHERE leg.source_id=source.source_id "
                        "AND leg.verified_count=source.committed_count AND leg.done_next=source.sequence_limit) "
                        "OR EXISTS (SELECT 1 FROM capture_historical_custody h "
                        "WHERE h.source_id=source.source_id)))) "
                        "ORDER BY source.sequence_start, source.source_id"
                    )
                ),
            )
    except (OSError, sqlite3.DatabaseError, StateDBError) as error:
        raise_if_sqlite_storage_fault(error)
        raise ReadyBundleError("typed publication source inventory is unreadable") from error
    return tuple(str(row[0]) for row in rows)


def typed_attempt_sources(state_db: StateDB, *, include_sealed: bool = False) -> tuple[CaptureSource, ...]:
    """Read typed attempt snapshots without creating a persistent writer."""
    try:
        with (
            closing(state_db.open_connection(read_only=True)) as connection,
            state_db.access(connection),
        ):
            rows = cast(
                list[tuple[object]],
                _db_all(connection.execute(_ATTEMPT_WITH_SEALED_SQL if include_sealed else _ATTEMPT_SQL)),
            )
    except (OSError, sqlite3.DatabaseError, StateDBError) as error:
        raise_if_sqlite_storage_fault(error)
        raise AttemptStateError("typed attempt inventory is unreadable") from error
    sources: list[CaptureSource] = []
    try:
        for row in rows:
            source = read_capture_source(state_db, str(row[0]))
            if source is not None:
                sources.append(source)
    except InternalAudioStoreError as error:
        raise AttemptStateError("typed attempt inventory is unreadable") from error
    return tuple(sources)

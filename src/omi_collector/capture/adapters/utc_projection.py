"""UTC timestamp projection from authoritative clock state."""

from __future__ import annotations

import hashlib
import math
import sqlite3
from contextlib import closing
from typing import cast

from ..domain.clock_state import ClockState
from .clock_segments import ClockSegmentMap
from .collector_state_db import (
    StateDB,
    StateDBError,
    decode_state_payload,
    encode_state_payload,
    raise_if_sqlite_storage_fault,
)
from .internal_audio_store import (
    DEFAULT_CHUNK_LIMIT,
    MAX_PROTOCOL_UINT32,
    InternalAudioStoreError,
    decode_sequence,
    fetch_all_rows,
    fetch_one_row,
    validate_chunk_limit,
)

__all__ = ["clock_mapping_revision", "refresh_utc_projection"]

_DEFAULT_CLOCK_PAYLOAD = encode_state_payload(ClockState().to_payload())

_NULL_REVISION_SQL = (
    "SELECT record.source_id, record.ordinal, source.sequence_start, "
    "record.device_timestamp, record.mapping_revision "
    "FROM capture_record AS record JOIN capture_source AS source USING (source_id) "
    "WHERE record.mapping_revision IS NULL AND source.lifecycle NOT IN ('covered','retiring') "
    "ORDER BY record.mapping_revision, record.source_id, record.ordinal LIMIT ?"
)
_LT_REVISION_SQL = (
    "SELECT record.source_id, record.ordinal, source.sequence_start, "
    "record.device_timestamp, record.mapping_revision "
    "FROM capture_record AS record JOIN capture_source AS source USING (source_id) "
    "WHERE record.mapping_revision < ? AND source.lifecycle NOT IN ('covered','retiring') "
    "ORDER BY record.mapping_revision, record.source_id, record.ordinal LIMIT ?"
)
_GT_REVISION_SQL = (
    "SELECT record.source_id, record.ordinal, source.sequence_start, "
    "record.device_timestamp, record.mapping_revision "
    "FROM capture_record AS record JOIN capture_source AS source USING (source_id) "
    "WHERE record.mapping_revision > ? AND source.lifecycle NOT IN ('covered','retiring') "
    "ORDER BY record.mapping_revision, record.source_id, record.ordinal LIMIT ?"
)


def clock_mapping_revision(state_db: StateDB) -> str:
    """Hash the exact authoritative clock payload bytes used by SQL clients."""

    try:
        with closing(state_db.open_connection(read_only=True)) as connection, state_db.access(connection):
            payload = _clock_payload_text(connection)
        return hashlib.sha256((payload if payload is not None else _DEFAULT_CLOCK_PAYLOAD).encode("utf-8")).hexdigest()
    except (OSError, sqlite3.DatabaseError, StateDBError, UnicodeError) as error:
        raise_if_sqlite_storage_fault(error)
        raise InternalAudioStoreError("clock mapping revision could not be read") from error


def refresh_utc_projection(state_db: StateDB, *, chunk_limit: int = DEFAULT_CHUNK_LIMIT) -> int:
    """Refresh at most one indexed chunk of stale unpublished UTC projections."""

    limit = validate_chunk_limit(chunk_limit)
    payload, revision, segments = _clock_projection_snapshot(state_db)
    try:
        with state_db.access():
            connection = state_db.open_connection()
            try:
                state_db.begin_write(connection)
                if _clock_payload_text(connection) != payload:
                    connection.commit()
                    return 0
                rows = _stale_projection_rows(connection, revision, limit)
                for source_id, ordinal, sequence_start, device_timestamp, old_revision in rows:
                    utc_timestamp = _project_utc_timestamp(
                        segments,
                        decode_sequence(sequence_start) + ordinal,
                        device_timestamp,
                    )
                    changed = connection.execute(
                        "UPDATE capture_record SET utc_timestamp = ?, mapping_revision = ? "
                        "WHERE source_id = ? AND ordinal = ? AND mapping_revision IS ? "
                        "AND EXISTS (SELECT 1 FROM capture_source "
                        "WHERE capture_source.source_id = capture_record.source_id "
                        "AND capture_source.lifecycle NOT IN ('covered','retiring'))",
                        (utc_timestamp, revision, source_id, ordinal, old_revision),
                    )
                    try:
                        if changed.rowcount != 1:
                            raise InternalAudioStoreError("UTC projection row changed during refresh")
                    finally:
                        changed.close()
                connection.commit()
                return len(rows)
            except BaseException as error:
                state_db.rollback_managed_write(connection, error)
                raise
            finally:
                state_db.close_managed_write(connection)
    except InternalAudioStoreError:
        raise
    except (OSError, sqlite3.DatabaseError, StateDBError, UnicodeError, TypeError, ValueError) as error:
        raise_if_sqlite_storage_fault(error)
        raise InternalAudioStoreError("UTC projection refresh failed") from error


def _clock_projection_snapshot(state_db: StateDB) -> tuple[str | None, str, ClockSegmentMap]:
    try:
        with closing(state_db.open_connection(read_only=True)) as connection, state_db.access(connection):
            payload = _clock_payload_text(connection)
        authoritative = payload if payload is not None else _DEFAULT_CLOCK_PAYLOAD
        state = ClockState.from_payload(decode_state_payload(authoritative))
        return payload, hashlib.sha256(authoritative.encode("utf-8")).hexdigest(), ClockSegmentMap.from_state(state)
    except (OSError, sqlite3.DatabaseError, StateDBError, UnicodeError, TypeError, ValueError) as error:
        raise_if_sqlite_storage_fault(error)
        raise InternalAudioStoreError("clock mapping snapshot is invalid") from error


def _clock_payload_text(connection: sqlite3.Connection) -> str | None:
    row = fetch_one_row(connection.execute("SELECT payload FROM state WHERE kind = 'clock' AND id = 'current'"))
    if row is None:
        return None
    payload = cast(object, row[0])
    if not isinstance(payload, str):
        raise InternalAudioStoreError("clock mapping payload is invalid")
    return payload


def _stale_projection_rows(
    connection: sqlite3.Connection, revision: str, limit: int
) -> tuple[tuple[str, int, bytes, int, str | None], ...]:
    rows: list[tuple[str, int, bytes, int, str | None]] = []
    queries: tuple[tuple[str, tuple[object, ...]], ...] = (
        (_NULL_REVISION_SQL, ()),
        (_LT_REVISION_SQL, (revision,)),
        (_GT_REVISION_SQL, (revision,)),
    )
    for query, parameters in queries:
        remaining = limit - len(rows)
        if remaining == 0:
            break
        selected = fetch_all_rows(connection.execute(query, (*parameters, remaining)))
        rows.extend(
            (
                cast(str, row[0]),
                cast(int, row[1]),
                cast(bytes, row[2]),
                cast(int, row[3]),
                cast(str | None, row[4]),
            )
            for row in selected
        )
    return tuple(rows)


def _project_utc_timestamp(segments: ClockSegmentMap, sequence: int, device_timestamp: int) -> int | None:
    projected = segments.utc_for(sequence, device_timestamp)
    if projected is None:
        return None
    normalized = math.floor(projected + 0.5)
    return normalized if 0 <= normalized <= MAX_PROTOCOL_UINT32 else None

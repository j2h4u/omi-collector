"""Read-only SQLite queries behind the operator status projection."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from dataclasses import dataclass
from typing import cast

from omi_collector.capture.domain.internal_audio_machine import QUARANTINE_CUSTODY_HOLD_REASONS
from omi_collector.capture.domain.ring_protocol import RECORD_SIZE

from .collector_state_db import StateDB, StateDBError, raise_if_sqlite_storage_fault
from .internal_audio_store import decode_uint64

_INCIDENT_SOURCES_CTE = (
    "WITH incident_sources(incident_id,source_id) AS ("
    "SELECT incident_id,incident_id FROM capture_framing_incident UNION "
    "SELECT incident_id,source_id FROM capture_observation UNION "
    "SELECT incident_id,source_id FROM capture_recovery_candidate) "
)


class StatusQueryError(ValueError):
    """Stored status evidence is unreadable or malformed."""


@dataclass(frozen=True, slots=True)
class FramingObservationRow:
    incident_id: str
    source_id: str
    leg_generation: int
    confirmed_damage: bool
    source_start: int
    read_start: int
    read_count: int
    fault_offset: int | None
    prefix_record_count: int
    tail_range: tuple[int, int] | None
    chunk_range: tuple[int, int] | None


@dataclass(frozen=True, slots=True)
class FramingSourceRow:
    incident_id: str
    source_id: str
    sequence_start: int
    committed_count: int
    verified_count: int
    confirmed_frontier: int
    verified_conflict: bool
    tail_generation: int | None
    tail_offset: int | None
    tail_size: int | None


@dataclass(frozen=True, slots=True)
class FramingConflictRow:
    source_id: str
    chunk_ordinal: int
    leg_generation: int
    byte_offset: int
    size: int
    reason: str


@dataclass(frozen=True, slots=True)
class CustodyCounts:
    holds: int
    saved_records: int


def read_unresolved_framing_sources(db: StateDB) -> tuple[FramingSourceRow, ...]:
    return tuple(_decode_source(row) for row in _source_rows(db))


def read_unresolved_framing_observations(db: StateDB) -> tuple[FramingObservationRow, ...]:
    return tuple(_decode_observation(row) for row in _observation_rows(db))


def read_unresolved_framing_conflicts(db: StateDB) -> tuple[FramingConflictRow, ...]:
    return tuple(_decode_conflict(row) for row in _conflict_rows(db))


def _decode_conflict(row: sqlite3.Row) -> FramingConflictRow:
    source_id, ordinal, generation, offset, size, reason = cast(tuple[object, ...], row)
    if (
        not isinstance(source_id, str)
        or type(ordinal) is not int
        or ordinal < 0
        or type(generation) is not int
        or generation < 0
    ):
        raise StatusQueryError("framing conflict metadata is invalid")
    if type(offset) is not int or offset < 0 or type(size) is not int or size <= 0 or not isinstance(reason, str):
        raise StatusQueryError("framing conflict metadata is invalid")
    return FramingConflictRow(source_id, ordinal, generation, offset, size, reason)


def _source_rows(db: StateDB) -> list[sqlite3.Row]:
    try:
        with closing(db.open_connection(read_only=True)) as connection, db.access(connection):
            return connection.execute(
                _INCIDENT_SOURCES_CTE
                + "SELECT incident.incident_id, source.source_id, source.sequence_start, source.committed_count, "
                "COALESCE(legs.verified_count,0), incident.confirmed_frontier, incident.verified_conflict, "
                "tail.leg_generation, tail.byte_offset, length(tail.bytes) "
                "FROM capture_framing_incident AS incident "
                "JOIN incident_sources AS related ON related.incident_id=incident.incident_id "
                "JOIN capture_source AS source ON source.source_id=related.source_id "
                "LEFT JOIN (SELECT source_id,MAX(verified_count) AS verified_count "
                "FROM capture_read_leg GROUP BY source_id) AS legs ON legs.source_id=source.source_id "
                "LEFT JOIN capture_tail AS tail ON tail.source_id=source.source_id "
                "WHERE incident.status='unresolved' ORDER BY source.source_id, incident.incident_id"
            ).fetchall()
    except (OSError, sqlite3.DatabaseError, StateDBError) as error:
        raise_if_sqlite_storage_fault(error)
        raise StatusQueryError("framing source custody is unreadable") from error


def _decode_source(row: sqlite3.Row) -> FramingSourceRow:
    try:
        (
            incident_id,
            source_id,
            encoded_start,
            committed_count,
            verified_count,
            encoded_frontier,
            verified_conflict,
            tail_generation,
            tail_offset,
            tail_size,
        ) = cast(tuple[object, ...], row)
        sequence_start = decode_uint64(cast(bytes, encoded_start))
        confirmed_frontier = decode_uint64(cast(bytes, encoded_frontier))
    except (StateDBError, TypeError, ValueError) as error:
        raise StatusQueryError("framing source metadata is invalid") from error
    if (
        not isinstance(incident_id, str)
        or not isinstance(source_id, str)
        or type(committed_count) is not int
        or committed_count < 0
        or type(verified_count) is not int
    ):
        raise StatusQueryError("framing source metadata is invalid")
    if (
        not 0 <= verified_count <= committed_count
        or type(verified_conflict) is not int
        or verified_conflict not in (0, 1)
    ):
        raise StatusQueryError("framing source metadata is invalid")
    if tail_generation is not None and (type(tail_generation) is not int or tail_generation < 0):
        raise StatusQueryError("framing source metadata is invalid")
    if tail_offset is not None and (type(tail_offset) is not int or tail_offset < 0):
        raise StatusQueryError("framing source metadata is invalid")
    if tail_size is not None and (type(tail_size) is not int or not 1 <= tail_size < RECORD_SIZE):
        raise StatusQueryError("framing source metadata is invalid")
    if (tail_generation is None) != (tail_offset is None) or (tail_generation is None) != (tail_size is None):
        raise StatusQueryError("framing source metadata is invalid")
    return FramingSourceRow(
        incident_id,
        source_id,
        sequence_start,
        committed_count,
        verified_count,
        confirmed_frontier,
        bool(verified_conflict),
        cast(int | None, tail_generation),
        cast(int | None, tail_offset),
        cast(int | None, tail_size),
    )


def _observation_rows(db: StateDB) -> list[sqlite3.Row]:
    try:
        with closing(db.open_connection(read_only=True)) as connection, db.access(connection):
            return connection.execute(
                "SELECT incident.incident_id, observation.source_id, observation.leg_generation, "
                "incident.confirmed_damage, source.sequence_start, observation.read_start, "
                "observation.read_count, observation.fault_offset, observation.prefix_record_count, "
                "observation.received_bytes, length(observation.tail), chunk.byte_offset, length(chunk.bytes) "
                "FROM capture_observation AS observation "
                "JOIN capture_framing_incident AS incident ON incident.incident_id=observation.incident_id "
                "JOIN capture_source AS source ON source.source_id=observation.source_id "
                "LEFT JOIN capture_observation_chunk AS chunk "
                "ON chunk.source_id=observation.source_id AND chunk.leg_generation=observation.leg_generation "
                "WHERE incident.status='unresolved' "
                "ORDER BY observation.source_id, observation.leg_generation, chunk.byte_offset"
            ).fetchall()
    except (OSError, sqlite3.DatabaseError, StateDBError) as error:
        raise_if_sqlite_storage_fault(error)
        raise StatusQueryError("framing evidence is unreadable") from error


def _conflict_rows(db: StateDB) -> list[sqlite3.Row]:
    try:
        with closing(db.open_connection(read_only=True)) as connection, db.access(connection):
            return connection.execute(
                _INCIDENT_SOURCES_CTE
                + "SELECT DISTINCT conflict.source_id, conflict.chunk_ordinal, conflict.leg_generation, "
                "conflict.absolute_byte_offset, length(conflict.bytes), conflict.reason "
                "FROM capture_conflict AS conflict "
                "JOIN incident_sources AS related ON related.source_id=conflict.source_id "
                "JOIN capture_framing_incident AS incident ON incident.incident_id=related.incident_id "
                "WHERE incident.status='unresolved' "
                "ORDER BY conflict.source_id, conflict.absolute_byte_offset, conflict.chunk_ordinal"
            ).fetchall()
    except (OSError, sqlite3.DatabaseError, StateDBError) as error:
        raise_if_sqlite_storage_fault(error)
        raise StatusQueryError("framing conflict inventory is unreadable") from error


def _decode_observation(row: sqlite3.Row) -> FramingObservationRow:
    try:
        (
            incident_id,
            source_id,
            generation,
            confirmed_damage,
            encoded_source_start,
            encoded_start,
            count,
            fault,
            prefix_count,
            received,
            tail_size,
            chunk_start,
            chunk_size,
        ) = cast(tuple[object, ...], row)
    except ValueError as error:
        raise StatusQueryError("framing observation row is invalid") from error
    if (
        not isinstance(incident_id, str)
        or not isinstance(source_id, str)
        or type(generation) is not int
        or type(confirmed_damage) is not int
        or confirmed_damage not in (0, 1)
    ):
        raise StatusQueryError("framing observation metadata is invalid")
    if type(count) is not int or count <= 0 or (type(fault) is not int and fault is not None):
        raise StatusQueryError("framing observation metadata is invalid")
    if type(prefix_count) is not int or not 0 <= prefix_count <= count:
        raise StatusQueryError("framing observation metadata is invalid")
    if type(received) is not int or received < 0 or type(tail_size) is not int or not 0 <= tail_size < RECORD_SIZE:
        raise StatusQueryError("framing observation metadata is invalid")
    try:
        encoded_source_start = decode_uint64(cast(bytes, encoded_source_start))
        encoded_start = decode_uint64(cast(bytes, encoded_start))
    except (StateDBError, TypeError, ValueError) as error:
        raise StatusQueryError("framing observation READ_BEGIN is invalid") from error
    if received < tail_size or (fault is not None and not 0 <= fault < received):
        raise StatusQueryError("framing observation byte extent is invalid")
    if prefix_count * RECORD_SIZE > received - tail_size:
        raise StatusQueryError("framing observation prefix extent exceeds its READ")
    tail_range = (received - tail_size, received) if tail_size else None
    chunk_range = _framing_chunk_range(chunk_start, chunk_size, prefix_count, received, tail_size)
    if encoded_start < encoded_source_start:
        raise StatusQueryError("framing observation READ_BEGIN precedes its source")
    return FramingObservationRow(
        incident_id,
        source_id,
        generation,
        bool(confirmed_damage),
        encoded_source_start,
        encoded_start,
        count,
        fault,
        prefix_count,
        tail_range,
        chunk_range,
    )


def _framing_chunk_range(
    chunk_start: object, chunk_size: object, prefix_count: int, received: int, tail_size: int
) -> tuple[int, int] | None:
    if chunk_start is None and chunk_size is None:
        chunk_range = None
    elif type(chunk_start) is int and type(chunk_size) is int and chunk_size > 0:
        chunk_range = (chunk_start, chunk_start + chunk_size)
        if chunk_start < prefix_count * RECORD_SIZE or chunk_range[1] > received - tail_size:
            raise StatusQueryError("framing observation chunk extent is outside the READ")
    else:
        raise StatusQueryError("framing observation chunk extent is invalid")
    return chunk_range


def read_audio_custody_counts(db: StateDB) -> CustodyCounts:
    """Read held and resumable audio counts from one SQL snapshot."""
    try:
        with (
            closing(db.open_connection(read_only=True)) as connection,
            db.access(connection),
            closing(
                connection.execute(
                    "SELECT (SELECT COUNT(*) FROM capture_source WHERE source_type='quarantine' "
                    "AND lifecycle='blocked' AND block_reason IN (?, ?)), COUNT(*), COALESCE(MAX(committed_count), 0) "
                    "FROM capture_source AS source WHERE source_type='attempt' "
                    "AND lifecycle IN ('prepared','leg_prepared','receiving','interrupted') "
                    "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody AS h "
                    "WHERE h.source_id=source.source_id AND h.disposition='pending')",
                    tuple(sorted(QUARANTINE_CUSTODY_HOLD_REASONS)),
                )
            ) as cursor,
        ):
            row = cast(sqlite3.Row | None, cursor.fetchone())
    except (OSError, sqlite3.DatabaseError, StateDBError) as error:
        raise_if_sqlite_storage_fault(error)
        raise StatusQueryError("custody hold inventory is unreadable") from error
    values = () if row is None else cast(tuple[object, ...], tuple(row))
    if not values or any(type(value) is not int or value < 0 for value in values):
        raise StatusQueryError("custody hold inventory is invalid")
    holds, attempts, saved = cast(tuple[int, int, int], values)
    if attempts > 1:
        raise StatusQueryError("multiple unfinished captures block resume")
    return CustodyCounts(holds=holds, saved_records=saved)

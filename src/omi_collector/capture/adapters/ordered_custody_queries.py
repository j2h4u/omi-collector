"""Leaf SQLite reads for ordered physical custody, ledger, marker, and replay-receipt evidence.

This module sits below every ``ordered_*`` module: it only reads rows and decodes JSON.
Authentication, ordering, and publication decisions belong to the callers.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator
from contextlib import closing
from dataclasses import dataclass
from hashlib import sha256
from typing import cast

from ..domain.physical_recovery import RECORD_SIZE
from .collector_state_db import StateKind
from .ready_ledger import valid_ledger_entry

_HISTORICAL_ROW_COLUMNS = 18


@dataclass(frozen=True, slots=True)
class HistoricalCustodyRow:
    """One pending historical custody decision joined with its source's current state."""

    source_id: str
    source_type: str
    lifecycle: str
    read_begin_start: object
    read_begin_count: object
    committed_count: object
    committed_sha256: object
    certified_prefix_count: object
    coverage_digest: object
    prior_source_type: object
    prior_lifecycle: object
    prior_count: object
    prior_sha256: object
    prior_certified_count: object
    prior_coverage_digest: object
    has_residue: object
    sequence_start: object
    sequence_limit: object

    @property
    def current_custody(self) -> tuple[object, ...]:
        """The source facts that must still equal the custody recorded when the decision was made."""
        return (
            self.source_type,
            self.lifecycle,
            self.committed_count,
            self.committed_sha256,
            self.certified_prefix_count,
            self.coverage_digest,
        )

    @property
    def prior_custody(self) -> tuple[object, ...]:
        """The baseline custody facts recorded when the source entered historical review."""
        return (
            self.prior_source_type,
            self.prior_lifecycle,
            self.prior_count,
            self.prior_sha256,
            self.prior_certified_count,
            self.prior_coverage_digest,
        )


def _decode_historical_row(row: tuple[object, ...]) -> HistoricalCustodyRow:
    if len(row) != _HISTORICAL_ROW_COLUMNS:
        raise ValueError("historical custody row shape is invalid")
    return HistoricalCustodyRow(
        source_id=cast(str, row[0]),
        source_type=cast(str, row[1]),
        lifecycle=cast(str, row[2]),
        read_begin_start=row[3],
        read_begin_count=row[4],
        committed_count=row[5],
        committed_sha256=row[6],
        certified_prefix_count=row[7],
        coverage_digest=row[8],
        prior_source_type=row[9],
        prior_lifecycle=row[10],
        prior_count=row[11],
        prior_sha256=row[12],
        prior_certified_count=row[13],
        prior_coverage_digest=row[14],
        has_residue=row[15],
        sequence_start=row[16],
        sequence_limit=row[17],
    )


def historical_rows(connection: sqlite3.Connection) -> list[HistoricalCustodyRow]:
    """Read pending historical custody in immutable source order."""
    rows = cast(
        list[tuple[object, ...]],
        connection.execute(
            "SELECT s.source_id,s.source_type,s.lifecycle,s.read_begin_start,s.read_begin_count,"
            "s.committed_count,s.committed_sha256,s.certified_prefix_count,s.coverage_digest,"
            "h.prior_source_type,h.prior_lifecycle,h.prior_count,h.prior_sha256,h.prior_certified_count,"
            "h.prior_coverage_digest,"
            "EXISTS(SELECT 1 FROM capture_tail WHERE source_id=s.source_id) OR "
            "EXISTS(SELECT 1 FROM capture_conflict WHERE source_id=s.source_id) OR "
            "EXISTS(SELECT 1 FROM capture_evidence WHERE source_id=s.source_id) OR "
            "EXISTS(SELECT 1 FROM capture_observation WHERE source_id=s.source_id),s.sequence_start,s.sequence_limit "
            "FROM capture_historical_custody h JOIN capture_source s ON s.source_id=h.source_id "
            "WHERE h.disposition='pending' ORDER BY s.sequence_start,s.source_id"
        ).fetchall(),
    )
    return [_decode_historical_row(row) for row in rows]


def empty_custody_is_proven(connection: sqlite3.Connection, row: HistoricalCustodyRow) -> bool:
    """Prove that an empty source carries no audio and no active reference."""
    empty_digest = sha256().hexdigest()
    if (
        row.prior_count != 0
        or row.committed_sha256 != empty_digest
        or row.prior_sha256 != empty_digest
        or row.has_residue
    ):
        return False
    missing = cast(
        tuple[int] | None,
        connection.execute(
            "SELECT EXISTS(SELECT 1 FROM capture_record WHERE source_id=?) OR "
            "EXISTS(SELECT 1 FROM capture_read_leg WHERE source_id=?) OR "
            "EXISTS(SELECT 1 FROM capture_recovery_candidate WHERE source_id=?) OR "
            "EXISTS(SELECT 1 FROM capture_framing_incident WHERE incident_id=?) OR "
            "EXISTS(SELECT 1 FROM publication_cohort_member WHERE source_id=?) OR "
            "EXISTS(SELECT 1 FROM ready_stage_range WHERE source_id=?) OR "
            "EXISTS(SELECT 1 FROM ready_v2_stage_range WHERE source_id=?)",
            (row.source_id,) * 7,
        ).fetchone(),
    )
    return missing is not None and missing[0] == 0


def has_isolated_tail(connection: sqlite3.Connection, row: HistoricalCustodyRow) -> bool:
    """Allow full certified records while retaining a separate, bounded partial tail."""
    if (row.source_type, row.lifecycle) != ("quarantine", "blocked"):
        return False
    source_id = row.source_id
    count = cast(int, row.committed_count)
    result = cast(
        tuple[int] | None,
        connection.execute(
            "SELECT EXISTS(SELECT 1 FROM capture_tail WHERE source_id=? AND complete_high_water=? "
            "AND byte_offset=? AND typeof(bytes)='blob' AND length(bytes) BETWEEN 1 AND ? "
            "AND received_high_water=byte_offset+length(bytes)) "
            "AND NOT EXISTS(SELECT 1 FROM capture_conflict WHERE source_id=?) "
            "AND NOT EXISTS(SELECT 1 FROM capture_evidence WHERE source_id=?) "
            "AND NOT EXISTS(SELECT 1 FROM capture_observation WHERE source_id=?) "
            "AND NOT EXISTS(SELECT 1 FROM capture_framing_incident WHERE incident_id=?) "
            "AND NOT EXISTS(SELECT 1 FROM capture_recovery_candidate WHERE source_id=? OR incident_id=?)",
            (
                source_id,
                count,
                count * RECORD_SIZE,
                RECORD_SIZE - 1,
                source_id,
                source_id,
                source_id,
                source_id,
                source_id,
                source_id,
            ),
        ).fetchone(),
    )
    return result is not None and result[0] == 1


def _documents(connection: sqlite3.Connection, kind: StateKind, *, skip_frontier: bool) -> Iterator[tuple[str, object]]:
    cursor = (
        connection.execute("SELECT id,payload FROM state WHERE kind=? AND id!='frontier'", (kind.value,))
        if skip_frontier
        else connection.execute("SELECT id,payload FROM state WHERE kind=?", (kind.value,))
    )
    rows = cast(list[tuple[str, str]], cursor.fetchall())
    for state_id, raw in rows:
        yield state_id, cast(object, json.loads(raw))


def ready_publication_documents(connection: sqlite3.Connection) -> Iterator[tuple[str, object]]:
    """Decode every public READY ledger row, leaving shape validation to the caller."""
    return _documents(connection, StateKind.READY_PUBLICATION, skip_frontier=True)


def physical_import_documents(connection: sqlite3.Connection) -> Iterator[tuple[str, object]]:
    """Decode every physical import marker, leaving shape validation to the caller."""
    return _documents(connection, StateKind.PHYSICAL_IMPORT, skip_frontier=False)


def ordered_replay_documents(connection: sqlite3.Connection) -> Iterator[tuple[str, object]]:
    """Decode every stored full-replay receipt, leaving authentication to the caller."""
    return _documents(connection, StateKind.ORDERED_FULL_REPLAY, skip_frontier=False)


def state_document(connection: sqlite3.Connection, kind: StateKind, state_id: str) -> object | None:
    """Decode one state row, or return ``None`` when it is absent."""
    row = cast(
        tuple[str] | None,
        connection.execute("SELECT payload FROM state WHERE kind=? AND id=?", (kind.value, state_id)).fetchone(),
    )
    return None if row is None else cast(object, json.loads(row[0]))


def ordered_ledger(connection: sqlite3.Connection) -> dict[str, dict[str, object]]:
    """Return validated omi-audio-v2 ledger entries by artifact id."""
    result: dict[str, dict[str, object]] = {}
    for artifact_id, entry in ready_publication_documents(connection):
        if not isinstance(entry, dict) or not valid_ledger_entry(artifact_id, cast(dict[str, object], entry)):
            raise ValueError("ordered boundary ledger is invalid")
        validated = cast(dict[str, object], entry)
        if validated.get("format") == "omi-audio-v2":
            result[artifact_id] = validated
    return result


def published_markers(connection: sqlite3.Connection) -> dict[str, tuple[str, dict[str, object]]]:
    """Return published physical markers keyed by their unique artifact id."""
    result: dict[str, tuple[str, dict[str, object]]] = {}
    for marker_id, value in physical_import_documents(connection):
        if not isinstance(value, dict):
            raise ValueError("ordered boundary marker is invalid")
        marker = cast(dict[str, object], value)
        if marker.get("state") != "published":
            continue
        artifact = marker.get("artifact_id")
        if not isinstance(artifact, str) or artifact in result:
            raise ValueError("ordered boundary marker is ambiguous")
        result[artifact] = (marker_id, marker)
    return result


def read_ordered_replay_receipt(connection: sqlite3.Connection, source_id: str) -> dict[str, object]:
    """Read an existing receipt after the caller validates the completed set."""
    value = state_document(connection, StateKind.ORDERED_FULL_REPLAY, source_id)
    if value is None:
        raise ValueError("ordered replay receipt disappeared")
    if not isinstance(value, dict):
        raise ValueError("ordered replay receipt is invalid")
    return cast(dict[str, object], value)


def has_retiring_source_candidate(connection: sqlite3.Connection) -> bool:
    """Report whether any retiring source is free of non-ordered custody holds."""
    row = cast(
        tuple[object, ...] | None,
        connection.execute(
            "SELECT 1 FROM capture_source WHERE lifecycle='retiring' "
            "AND retirement_cursor<committed_count AND NOT EXISTS "
            "(SELECT 1 FROM publication_cohort_member WHERE publication_cohort_member.source_id=capture_source.source_id) "
            "AND NOT EXISTS (SELECT 1 FROM capture_framing_incident WHERE incident_id=capture_source.source_id) "
            "AND NOT EXISTS (SELECT 1 FROM capture_observation WHERE source_id=capture_source.source_id) "
            "AND NOT EXISTS (SELECT 1 FROM capture_recovery_candidate WHERE source_id=capture_source.source_id) "
            "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody h "
            "JOIN capture_source p ON p.source_id=h.source_id WHERE h.disposition='admitted' "
            "AND h.prior_lifecycle='blocked' AND capture_source.sequence_start<p.sequence_limit "
            "AND capture_source.sequence_limit>p.sequence_start) LIMIT 1"
        ).fetchone(),
    )
    return row is not None


def retiring_source_candidate_ids(connection: sqlite3.Connection) -> tuple[str, ...]:
    """Return retiring source identifiers eligible for ordered hold inspection."""
    with closing(
        connection.execute(
            "SELECT source_id FROM capture_source WHERE lifecycle='retiring' "
            "AND retirement_cursor<committed_count AND NOT EXISTS "
            "(SELECT 1 FROM publication_cohort_member WHERE publication_cohort_member.source_id=capture_source.source_id) "
            "AND NOT EXISTS (SELECT 1 FROM capture_framing_incident WHERE incident_id=capture_source.source_id) "
            "AND NOT EXISTS (SELECT 1 FROM capture_observation WHERE source_id=capture_source.source_id) "
            "AND NOT EXISTS (SELECT 1 FROM capture_recovery_candidate WHERE source_id=capture_source.source_id) "
            "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody h "
            "JOIN capture_source p ON p.source_id=h.source_id WHERE h.disposition='admitted' "
            "AND h.prior_lifecycle='blocked' AND capture_source.sequence_start<p.sequence_limit "
            "AND capture_source.sequence_limit>p.sequence_start)"
        )
    ) as cursor:
        return tuple(str(row[0]) for row in cast(list[tuple[object, ...]], cursor.fetchall()))

"""Select retained legacy physical audio in observed READ order."""

from __future__ import annotations

import sqlite3
from typing import cast

from ..domain.physical_recovery import RECORD_SIZE
from . import historical_reconciliation
from .internal_audio_store import decode_uint64
from .ordered_custody import (
    OrderedPayload,
    OrderedPredecessor,
    completed_ordered_replays,
    ordered_physical_predecessor,
    published_ordered_sources,
    require_payload_custody,
)
from .ordered_custody_queries import (
    HistoricalCustodyRow,
    empty_custody_is_proven,
    historical_rows,
    ready_publication_documents,
)
from .physical_continuation import completed_physical_originals
from .physical_source import source_identity
from .ready_ledger import source_lineage, valid_ledger_entry

__all__ = [
    "OrderedPayload",
    "OrderedPredecessor",
    "next_ordered_physical_start",
    "ordered_physical_predecessor",
    "pending_physical_successor",
    "published_ordered_sources",
    "select_ordered_payload",
]


def select_ordered_payload(connection: sqlite3.Connection) -> OrderedPayload | None:
    """Return the next retained physical READ after an authenticated published repeat.

    A caller owns the stable snapshot. Earlier unaccounted audio and ambiguous READ order
    stop the selection; immutable source start orders observations, not their bytes.
    """
    if not connection.in_transaction:
        raise ValueError("ordered physical selection requires a stable snapshot")
    predecessor = _latest_numbered_predecessor(connection)
    previous_start = predecessor.source_start
    published = (
        completed_physical_originals(connection)
        | published_ordered_sources(connection)
        | completed_ordered_replays(connection)
    )
    rows = historical_rows(connection)
    candidates = _ordered_candidates(connection, rows, previous_start, published)
    if not candidates:
        return None
    candidates.sort(key=lambda item: item[0])
    if len(candidates) > 1 and candidates[0][0] == candidates[1][0]:
        raise ValueError("historical audio READ order is ambiguous")
    start, row = candidates[0]
    require_payload_custody(connection, row)
    return OrderedPayload(
        row.source_id,
        cast(str, row.committed_sha256),
        cast(int, row.committed_count) * RECORD_SIZE,
        start,
        decode_uint64(cast(bytes, row.read_begin_start)),
        cast(int, row.read_begin_count),
        predecessor,
    )


def _pending_physical_start(connection: sqlite3.Connection, row: HistoricalCustodyRow) -> int | None:
    if not isinstance(row.sequence_start, bytes):
        raise ValueError("historical audio lacks source order")
    start = decode_uint64(row.sequence_start)
    if (row.source_type, row.lifecycle) == ("quarantine", "blocked"):
        require_payload_custody(connection, row)
        return start
    if (row.source_type, row.lifecycle) != ("attempt", "sealed_waiting") or not isinstance(row.sequence_limit, bytes):
        raise ValueError("historical source custody is unresolved")
    if start + cast(int, row.committed_count) < decode_uint64(row.sequence_limit):
        require_payload_custody(connection, row)
        return start
    if historical_reconciliation.historical_decision(connection, row.source_id) != "legacy_custody":
        raise ValueError("historical source decision is unresolved")
    return None


def next_ordered_physical_start(connection: sqlite3.Connection) -> int | None:
    """Bound a normal flush by the first pending physical payload in source order."""
    if not connection.in_transaction:
        raise ValueError("ordered physical selection requires a stable snapshot")
    published = (
        completed_physical_originals(connection)
        | published_ordered_sources(connection)
        | completed_ordered_replays(connection)
    )
    try:
        for row in historical_rows(connection):
            if row.source_id in published:
                continue
            if row.committed_count == 0:
                if not empty_custody_is_proven(connection, row):
                    raise ValueError("historical empty source custody is unresolved")
                continue
            start = _pending_physical_start(connection, row)
            if start is not None:
                return start
    except ValueError:
        return None
    return None


def _latest_numbered_predecessor(connection: sqlite3.Connection) -> OrderedPredecessor:
    entries: list[tuple[str, dict[str, object]]] = []
    for artifact_id, value in ready_publication_documents(connection):
        if not isinstance(value, dict) or not valid_ledger_entry(artifact_id, cast(dict[str, object], value)):
            raise ValueError("ordered physical predecessor ledger is invalid")
        entry = cast(dict[str, object], value)
        if type(entry.get("order")) is int:
            entries.append((artifact_id, entry))
    if not entries:
        raise ValueError("ordered physical predecessor is absent")
    artifact_id, latest = max(entries, key=lambda item: cast(int, item[1]["order"]))
    if latest.get("lineage_kind") == "physical_byte_span":
        return ordered_physical_predecessor(connection, artifact_id)
    lineage = source_lineage(latest)
    if not lineage:
        raise ValueError("ordered physical predecessor lineage is absent")
    start, end, digest = lineage[-1]
    candidates = cast(
        list[tuple[object, ...]],
        connection.execute(
            "SELECT source_id,committed_count FROM capture_source WHERE sequence_start=? AND committed_sha256=? "
            "AND lifecycle IN ('sealed_waiting','covered','retiring') ORDER BY source_id",
            (start.to_bytes(8, "big"), digest),
        ).fetchall(),
    )
    matches = [
        (cast(str, source_id), count) for source_id, count in candidates if type(count) is int and start + count == end
    ]
    if not matches:
        raise ValueError("ordered physical predecessor raw custody is unavailable")
    source_id, count = matches[0]
    if source_identity(connection, source_id) != (cast(int, count) * RECORD_SIZE, digest):
        raise ValueError("ordered physical predecessor custody changed")
    return OrderedPredecessor(artifact_id, source_id, digest, start, cast(int, count) * RECORD_SIZE)


def _ordered_candidates(
    connection: sqlite3.Connection, rows: list[HistoricalCustodyRow], previous_start: int, published: frozenset[str]
) -> list[tuple[int, HistoricalCustodyRow]]:
    candidates: list[tuple[int, HistoricalCustodyRow]] = []
    for row in rows:
        if row.source_id in published:
            continue
        if row.committed_count == 0:
            if empty_custody_is_proven(connection, row):
                continue
            raise ValueError("historical empty source has unresolved custody")
        if not isinstance(row.read_begin_start, bytes):
            raise ValueError("historical audio has no observed READ order")
        if not isinstance(row.sequence_start, bytes):
            raise ValueError("historical audio has no initial source order")
        start = decode_uint64(row.sequence_start)
        if start <= previous_start:
            raise ValueError("historical audio precedes its established predecessor")
        candidates.append((start, row))
    return candidates


def pending_physical_successor(connection: sqlite3.Connection, source_id: str) -> bool:
    """Keep only the latest numbered source while later historical audio is pending."""
    source = cast(
        tuple[object, ...] | None,
        connection.execute(
            "SELECT sequence_start,committed_count,committed_sha256 FROM capture_source WHERE source_id=?", (source_id,)
        ).fetchone(),
    )
    if source is None:
        return False
    entries: list[tuple[str, dict[str, object]]] = []
    for artifact_id, value in ready_publication_documents(connection):
        if isinstance(value, dict):
            entry = cast(dict[str, object], value)
            if isinstance(entry.get("order"), int):
                entries.append((artifact_id, entry))
    if not entries:
        return False
    artifact_id, latest = max(entries, key=lambda pair: cast(int, pair[1]["order"]))
    if not valid_ledger_entry(artifact_id, latest) or latest.get("lineage_kind") == "physical_byte_span":
        return False
    lineage = source_lineage(latest)
    if not lineage:
        return False
    start, end, digest = lineage[-1]
    if (source[0], source[1], source[2]) != (start.to_bytes(8, "big"), end - start, digest):
        return False
    return (
        connection.execute(
            "SELECT 1 FROM capture_historical_custody h JOIN capture_source s ON s.source_id=h.source_id "
            "WHERE h.disposition='pending' AND s.committed_count>0 AND s.sequence_start>? LIMIT 1",
            (source[0],),
        ).fetchone()
        is not None
    )

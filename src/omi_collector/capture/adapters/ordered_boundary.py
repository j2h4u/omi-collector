"""Authenticate the boundary between ordered physical READY and later numbered audio."""

from __future__ import annotations

import sqlite3
from typing import cast

from . import ordered_full_replay, ordered_payloads
from .internal_audio_store import decode_uint64
from .ordered_custody_queries import (
    has_retiring_source_candidate,
    ordered_ledger,
    published_markers,
    read_ordered_replay_receipt,
    retiring_source_candidate_ids,
)
from .ordered_payloads import ordered_physical_predecessor, published_ordered_sources
from .ready_ledger import source_lineage


def _is_settled_framing_quarantine(connection: sqlite3.Connection, source_id: str) -> bool:
    """Return True when ``source_id`` is a blocked framing quarantine whose incident is settled."""
    has_incidents = (
        connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='capture_framing_incident'"
        ).fetchone()
        is not None
    )
    if not has_incidents:
        return False
    row = cast(
        tuple[object] | None,
        connection.execute(
            "SELECT 1 FROM capture_source s "
            "JOIN capture_framing_incident i ON i.incident_id = s.source_id "
            "WHERE s.source_id = ? AND s.lifecycle = 'blocked' AND s.block_reason = 'framing_unresolved' "
            "AND i.status = 'settled' AND i.verified_conflict = 0 LIMIT 1",
            (source_id,),
        ).fetchone(),
    )
    return row is not None


def _intervening_source(connection: sqlite3.Connection, source_id: str, start: int, end: int, frontier: int) -> bool:
    published = published_ordered_sources(connection) | ordered_full_replay.completed_ordered_replays(connection)
    rows = cast(
        list[tuple[str, bytes]],
        connection.execute(
            "SELECT source_id,sequence_start FROM capture_source WHERE source_id!=? AND committed_count>0 "
            "AND lifecycle IN ('prepared','leg_prepared','receiving','interrupted','sealed_waiting','blocked') "
            "AND sequence_start>? AND sequence_start<=?",
            (source_id, start.to_bytes(8, "big"), end.to_bytes(8, "big")),
        ).fetchall(),
    )
    return any(
        other_id not in published
        and decode_uint64(raw_start) > frontier
        and not _is_settled_framing_quarantine(connection, other_id)
        for other_id, raw_start in rows
    )


def _chain_is_valid(
    connection: sqlite3.Connection,
    entries: dict[str, dict[str, object]],
    markers: dict[str, tuple[str, dict[str, object]]],
    current_id: str,
    frontier: int,
) -> bool:
    while current_id in markers:
        _, marker = markers[current_id]
        ordered_physical_predecessor(connection, current_id)
        ordering = cast(dict[str, object], marker["ordering"])
        parent = ordering.get("predecessor_artifact")
        if not isinstance(parent, str) or parent not in entries:
            raise ValueError("ordered boundary predecessor is missing")
        if cast(int, entries[parent]["order"]) + 1 != entries[current_id]["order"]:
            raise ValueError("ordered boundary order is not contiguous")
        if parent in markers:
            if not isinstance(markers[parent][1].get("ordering"), dict):
                raise ValueError("ordered boundary physical predecessor lacks ordering")
            prior = ordered_physical_predecessor(connection, parent)
            if (
                ordering.get("predecessor_source_id"),
                ordering.get("predecessor_sha256"),
                ordering.get("predecessor_start"),
            ) != (prior.source_id, prior.source_sha256, prior.source_start):
                raise ValueError("ordered boundary physical predecessor changed")
            current_id = parent
            continue
        if entries[parent].get("lineage_kind") == "physical_byte_span":
            raise ValueError("ordered boundary numbered predecessor is invalid")
        lineage = source_lineage(entries[parent])
        if not lineage:
            raise ValueError("ordered boundary numbered lineage is missing")
        start, end, digest = lineage[-1]
        if (start, end, digest) != (
            ordering.get("predecessor_start"),
            frontier + 1,
            ordering.get("predecessor_sha256"),
        ):
            raise ValueError("ordered boundary numbered predecessor changed")
        return True
    return False


def ordered_physical_boundary(connection: sqlite3.Connection, source_id: str, frontier: int) -> str | None:
    """Return the final physical marker only for a proven contiguous public chain."""
    entries = ordered_ledger(connection)
    if not entries:
        return None
    latest = max(entries, key=lambda key: cast(int, entries[key]["order"]))
    if entries[latest].get("lineage_kind") != "physical_byte_span":
        return None
    markers = published_markers(connection)
    if latest not in markers:
        raise ValueError("physical boundary marker is missing")
    latest_marker = markers[latest][1]
    if "anchor" in latest_marker and "ordering" not in latest_marker:
        return None
    if not isinstance(latest_marker.get("ordering"), dict):
        raise ValueError("ordered boundary marker is invalid")
    last_physical = ordered_physical_predecessor(connection, latest)
    candidate = cast(
        tuple[bytes] | None,
        connection.execute("SELECT sequence_start FROM capture_source WHERE source_id=?", (source_id,)).fetchone(),
    )
    if candidate is None:
        raise ValueError("ordered boundary source disappeared")
    next_start = decode_uint64(candidate[0])
    if next_start <= max(frontier, last_physical.source_start) or _intervening_source(
        connection, source_id, last_physical.source_start, next_start, frontier
    ):
        raise ValueError("ordered boundary has an unresolved earlier source")
    if not _chain_is_valid(connection, entries, markers, latest, frontier):
        raise ValueError("ordered boundary chain is incomplete")
    return markers[latest][0]


def ordered_source_held(connection: sqlite3.Connection, source_id: str) -> bool:
    """Keep source bytes required by pending publication or durable replay proof."""
    return ordered_payloads.pending_physical_successor(
        connection, source_id
    ) or ordered_full_replay.has_ordered_replay_reference(connection, source_id)


def retirement_blocks_compaction(connection: sqlite3.Connection) -> bool:
    """Find actionable retirement while ignoring rows held for a physical successor."""
    if not has_retiring_source_candidate(connection):
        return False
    own_snapshot = not connection.in_transaction
    if own_snapshot:
        connection.execute("BEGIN")
    try:
        return any(
            not ordered_source_held(connection, source_id) for source_id in retiring_source_candidate_ids(connection)
        )
    finally:
        if own_snapshot:
            connection.rollback()


def _matching_replay_markers(
    connection: sqlite3.Connection, completed: frozenset[str], latest: str, minimum_start: int, next_start: int
) -> list[tuple[int, str]]:
    candidates: list[tuple[int, str]] = []
    for replay_id in completed:
        receipt = read_ordered_replay_receipt(connection, replay_id)
        start = cast(int, receipt["source_start"])
        if receipt["predecessor_artifact"] == latest and minimum_start < start < next_start:
            candidates.append((start, cast(str, receipt["receipt_sha256"])))
    return candidates


def ordered_replay_boundary(connection: sqlite3.Connection, source_id: str, frontier: int) -> str | None:
    """Bind a numbered successor to a proven full replay without guessing a loss."""
    completed = ordered_full_replay.completed_ordered_replays(connection)
    if not completed:
        return None
    entries = ordered_ledger(connection)
    if not entries:
        return None
    latest = max(entries, key=lambda key: cast(int, entries[key]["order"]))
    entry = entries[latest]
    if entry.get("lineage_kind") == "physical_byte_span":
        return None
    lineage = source_lineage(entry)
    if not lineage or lineage[-1][1] != frontier + 1:
        return None
    row = cast(
        tuple[bytes] | None,
        connection.execute("SELECT sequence_start FROM capture_source WHERE source_id=?", (source_id,)).fetchone(),
    )
    if row is None:
        raise ValueError("ordered replay successor disappeared")
    next_start = decode_uint64(row[0])
    candidates = _matching_replay_markers(connection, completed, latest, lineage[-1][0], next_start)
    if not candidates:
        return None
    candidates.sort()
    if len(candidates) > 1 and candidates[-1][0] == candidates[-2][0]:
        raise ValueError("ordered replay boundary is ambiguous")
    if _intervening_source(connection, source_id, frontier, next_start, frontier):
        raise ValueError("ordered replay boundary has an unresolved earlier source")
    return candidates[-1][1]

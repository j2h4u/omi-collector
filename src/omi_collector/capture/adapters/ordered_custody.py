"""Ordered physical predecessor custody, payload validation, and replay-receipt authentication."""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from hashlib import sha256
from typing import cast

from ..domain.physical_publication import validate_physical_descriptor
from ..domain.physical_recovery import RECORD_SIZE
from . import historical_reconciliation
from .collector_state_db import StateKind
from .internal_audio_store import decode_uint64
from .ordered_custody_queries import (
    HistoricalCustodyRow,
    has_isolated_tail,
    historical_rows,
    ordered_ledger,
    ordered_replay_documents,
    physical_import_documents,
    published_markers,
    state_document,
)
from .physical_source import source_identity
from .ready_ledger import canonical_json, read_ready_ledger, source_lineage, v2_byte_span_projection


@dataclass(frozen=True, slots=True)
class OrderedPredecessor:
    """Published predecessor artifact and raw source identity for ordered physical selection."""

    artifact_id: str
    source_id: str
    source_sha256: str
    source_start: int
    byte_count: int


@dataclass(frozen=True, slots=True)
class OrderedPayload:
    """Physical source custody and its ordering fact, never a numbered audio range."""

    source_id: str
    source_sha256: str
    byte_count: int
    source_start: int
    read_begin: int
    read_count: int
    predecessor: OrderedPredecessor


def physical_predecessor(
    connection: sqlite3.Connection, artifact_id: str, entry: dict[str, object]
) -> OrderedPredecessor:
    """Authenticate an ordered physical marker, descriptor, and source custody against a ledger entry."""
    matches: list[tuple[str, dict[str, object]]] = []
    for marker_id, value in physical_import_documents(connection):
        if isinstance(value, dict):
            marker = cast(dict[str, object], value)
            if marker.get("state") == "published" and marker.get("artifact_id") == artifact_id:
                matches.append((marker_id, marker))
    if len(matches) != 1:
        raise ValueError("ordered physical predecessor marker is missing or ambiguous")
    marker_id, marker = matches[0]
    if not isinstance(marker.get("ordering"), dict):
        raise ValueError("ordered physical predecessor lacks ordering proof")
    descriptor = validate_physical_descriptor(
        {
            "format": "omi-audio-v2-ordered-physical-v1",
            **{
                key: entry[key]
                for key in ("source_id", "source_sha256", "source_bytes", "spans", "seams", "record_count")
            },
            "ordering": marker["ordering"],
            "overlap": marker["overlap"],
            "record_projection_sha256": marker["record_projection_sha256"],
        }
    )
    digest = sha256(canonical_json(descriptor)).hexdigest()
    if (
        marker.get("source_id") != descriptor["source_id"]
        or marker.get("descriptor_sha256") != digest
        or marker_id != sha256(f"{digest}:0:{artifact_id}".encode()).hexdigest()
    ):
        raise ValueError("ordered physical predecessor proof changed")
    v2_byte_span_projection(canonical_json(descriptor), entry)
    source_id = cast(str, descriptor["source_id"])
    custody = cast(
        tuple[object, ...] | None,
        connection.execute(
            "SELECT s.committed_count,s.committed_sha256,h.prior_sha256,h.disposition "
            "FROM capture_source s JOIN capture_historical_custody h ON s.source_id=h.source_id WHERE s.source_id=?",
            (source_id,),
        ).fetchone(),
    )
    if custody is None or tuple(custody) != (
        cast(int, descriptor["source_bytes"]) // RECORD_SIZE,
        descriptor["source_sha256"],
        descriptor["source_sha256"],
        "pending",
    ):
        raise ValueError("ordered physical predecessor custody changed")
    ordering = cast(dict[str, object], descriptor["ordering"])
    return OrderedPredecessor(
        artifact_id,
        source_id,
        cast(str, descriptor["source_sha256"]),
        cast(int, ordering["source_start"]),
        cast(int, descriptor["source_bytes"]),
    )


def ordered_physical_predecessor(connection: sqlite3.Connection, artifact_id: str) -> OrderedPredecessor:
    """Authenticate a published ordered physical artifact and its retained source."""
    try:
        entry = read_ready_ledger(connection, artifact_id)
    except ValueError as error:
        raise ValueError("ordered physical ledger is invalid") from error
    if entry is None:
        raise ValueError("ordered physical ledger is absent")
    return physical_predecessor(connection, artifact_id, entry)


def published_ordered_sources(connection: sqlite3.Connection) -> frozenset[str]:
    """Return all source identifiers already published under an ordered physical marker."""
    result: set[str] = set()
    for _, value in physical_import_documents(connection):
        if not isinstance(value, dict):
            raise ValueError("ordered physical marker is invalid")
        marker = cast(dict[str, object], value)
        if marker.get("state") != "published" or "ordering" not in marker:
            continue
        artifact_id = marker.get("artifact_id")
        if not isinstance(artifact_id, str):
            raise ValueError("ordered physical ledger is absent")
        try:
            entry = read_ready_ledger(connection, artifact_id)
        except ValueError as error:
            raise ValueError("ordered physical ledger is invalid") from error
        if entry is None:
            raise ValueError("ordered physical ledger is absent")
        result.add(physical_predecessor(connection, artifact_id, entry).source_id)
    return frozenset(result)


def require_payload_custody(connection: sqlite3.Connection, row: HistoricalCustodyRow) -> None:
    """Verify a pending historical row still satisfies custody and READ invariants."""
    if (row.source_type, row.lifecycle) not in {("quarantine", "blocked"), ("attempt", "sealed_waiting")}:
        raise ValueError("historical payload requires separate custody review")
    if row.current_custody != row.prior_custody:
        raise ValueError("historical payload custody changed")
    if (
        type(row.read_begin_count) is not int
        or row.read_begin_count <= 0
        or type(row.committed_count) is not int
        or row.committed_count <= 0
    ):
        raise ValueError("historical payload READ evidence is invalid")
    if (row.source_type, row.lifecycle) == ("quarantine", "blocked") and (
        row.certified_prefix_count != row.committed_count or row.coverage_digest != row.committed_sha256
    ):
        raise ValueError("historical payload lacks a durable certified prefix")
    if row.has_residue and not has_isolated_tail(connection, row):
        raise ValueError("historical payload requires separate custody review")
    if historical_reconciliation.historical_decision(connection, row.source_id) is None:
        raise ValueError("historical payload lacks a durable custody decision")


def _numbered_replay_successor(
    connection: sqlite3.Connection, data: dict[str, object], artifact: str, successor: str, entry: dict[str, object]
) -> bool:
    receipt = state_document(connection, StateKind.ORDERED_REPLAY_SUCCESSOR, cast(str, data["source_id"]))
    if receipt != {"predecessor_artifact": artifact, "successor_artifact": successor}:
        return False
    lineage = source_lineage(entry)
    return bool(lineage) and lineage[0][0] > cast(int, data["source_start"])


def ordered_replay_handed_off(connection: sqlite3.Connection, data: dict[str, object]) -> bool:
    """Prove that a replay's predecessor and a later physical READY survive ACK."""
    entries, markers = ordered_ledger(connection), published_markers(connection)
    artifact = cast(str, data["predecessor_artifact"])
    entry = entries.get(artifact)
    if entry is None or entry.get("state") != "retired" or type(entry.get("order")) is not int:
        return False
    order = cast(int, entry["order"])
    following = [key for key, value in entries.items() if value.get("order") == order + 1]
    if sum(value.get("order") == order for value in entries.values()) != 1 or len(following) != 1:
        return False
    successor = following[0]
    if successor not in markers:
        return _numbered_replay_successor(connection, data, artifact, successor, entries[successor])
    ordering = markers[successor][1].get("ordering")
    if not isinstance(ordering, dict):
        return False
    fields = cast(dict[str, object], ordering)
    next_start = fields.get("source_start")
    identity = (
        fields.get("predecessor_artifact"),
        fields.get("predecessor_source_id"),
        fields.get("predecessor_sha256"),
        fields.get("predecessor_start"),
    )
    expected = (artifact, data["predecessor_source"], data["predecessor_sha256"], data["predecessor_start"])
    if identity != expected or type(next_start) is not int or next_start <= cast(int, data["source_start"]):
        return False
    ordered_physical_predecessor(connection, successor)
    return True


def replay_receipt_payload(payload: OrderedPayload, offset: int) -> dict[str, object]:
    """Build the canonical, self-hashed full-replay receipt for ``payload`` at ``offset``."""
    predecessor = payload.predecessor
    receipt: dict[str, object] = {
        "source_id": payload.source_id,
        "source_sha256": payload.source_sha256,
        "byte_count": payload.byte_count,
        "source_start": payload.source_start,
        "read_begin": payload.read_begin,
        "read_count": payload.read_count,
        "predecessor_artifact": predecessor.artifact_id,
        "predecessor_source": predecessor.source_id,
        "predecessor_sha256": predecessor.source_sha256,
        "predecessor_start": predecessor.source_start,
        "predecessor_bytes": predecessor.byte_count,
        "predecessor_offset": offset,
    }
    receipt["receipt_sha256"] = sha256(canonical_json(receipt)).hexdigest()
    return receipt


def verify_replay_published_window(connection: sqlite3.Connection, payload: OrderedPayload, offset: int) -> None:
    """Confirm that the matched predecessor byte window was already published in READY."""
    try:
        entry = read_ready_ledger(connection, payload.predecessor.artifact_id)
    except ValueError as error:
        raise ValueError("replay predecessor ledger is invalid") from error
    if entry is None:
        raise ValueError("replay predecessor ledger is missing")
    if entry.get("lineage_kind") == "physical_byte_span":
        if ordered_physical_predecessor(connection, payload.predecessor.artifact_id) != payload.predecessor:
            raise ValueError("replay predecessor changed")
        spans = cast(list[dict[str, object]], entry["spans"])
        if not any(
            cast(int, span["byte_start"]) <= offset and offset + payload.byte_count <= cast(int, span["byte_end"])
            for span in spans
        ):
            raise ValueError("replayed bytes are outside published predecessor spans")
    else:
        lineage = source_lineage(entry)
        expected = (
            payload.predecessor.source_start,
            payload.predecessor.source_start + payload.predecessor.byte_count // RECORD_SIZE,
            payload.predecessor.source_sha256,
        )
        if not lineage or lineage[-1] != expected:
            raise ValueError("replay predecessor lineage changed")


def check_replay_custody(connection: sqlite3.Connection, payload: OrderedPayload) -> None:
    """Verify pending historical custody still matches ``payload``."""
    rows = [row for row in historical_rows(connection) if row.source_id == payload.source_id]
    if len(rows) != 1:
        raise ValueError("replay historical source missing")
    row = rows[0]
    require_payload_custody(connection, row)
    if (
        row.committed_sha256,
        cast(int, row.committed_count) * RECORD_SIZE,
        decode_uint64(cast(bytes, row.sequence_start)),
        decode_uint64(cast(bytes, row.read_begin_start)),
        row.read_begin_count,
    ) != (
        payload.source_sha256,
        payload.byte_count,
        payload.source_start,
        payload.read_begin,
        payload.read_count,
    ):
        raise ValueError("replay historical source changed")


def _authenticate_replay_receipt(connection: sqlite3.Connection, source_id: str, raw: object) -> None:
    if not isinstance(raw, dict):
        raise ValueError("replay receipt is invalid")
    data = cast(dict[str, object], raw)
    try:
        predecessor = OrderedPredecessor(
            cast(str, data["predecessor_artifact"]),
            cast(str, data["predecessor_source"]),
            cast(str, data["predecessor_sha256"]),
            cast(int, data["predecessor_start"]),
            cast(int, data["predecessor_bytes"]),
        )
        payload = OrderedPayload(
            cast(str, data["source_id"]),
            cast(str, data["source_sha256"]),
            cast(int, data["byte_count"]),
            cast(int, data["source_start"]),
            cast(int, data["read_begin"]),
            cast(int, data["read_count"]),
            predecessor,
        )
        check_replay_custody(connection, payload)
        offset = data["predecessor_offset"]
        if (
            type(offset) is not int
            or offset < 0
            or offset % RECORD_SIZE
            or offset + payload.byte_count > predecessor.byte_count
        ):
            raise ValueError("replay receipt range is invalid")
        if source_id != payload.source_id or data != replay_receipt_payload(payload, offset):
            raise ValueError("replay receipt changed")
        if source_identity(connection, payload.source_id) != (payload.byte_count, payload.source_sha256):
            raise ValueError("replay source custody changed")
        _verify_replay_predecessor_custody(connection, predecessor, data)
        verify_replay_published_window(connection, payload, offset)
    except (KeyError, TypeError, IndexError) as error:
        raise ValueError("replay receipt is invalid") from error


def _verify_replay_predecessor_custody(
    connection: sqlite3.Connection, predecessor: OrderedPredecessor, data: dict[str, object]
) -> None:
    predecessor_row = cast(
        tuple[object, object] | None,
        connection.execute(
            "SELECT committed_count,committed_sha256 FROM capture_source WHERE source_id=?",
            (predecessor.source_id,),
        ).fetchone(),
    )
    if predecessor_row is None:
        if not ordered_replay_handed_off(connection, data):
            raise ValueError("replay predecessor custody disappeared")
    elif tuple(predecessor_row) != (predecessor.byte_count // RECORD_SIZE, predecessor.source_sha256):
        raise ValueError("replay predecessor custody changed")


def completed_ordered_replays(connection: sqlite3.Connection) -> frozenset[str]:
    """Reauthenticate stored receipts before allowing selection to advance."""
    if not connection.in_transaction:
        raise ValueError("replay lookup requires a stable snapshot")
    result: set[str] = set()
    for source_id, raw in ordered_replay_documents(connection):
        _authenticate_replay_receipt(connection, source_id, raw)
        result.add(source_id)
    return frozenset(result)


def has_ordered_replay_reference(connection: sqlite3.Connection, source_id: str) -> bool:
    """Protect both source and predecessor raw bytes while a receipt exists."""
    completed_ordered_replays(connection)
    for key, value in ordered_replay_documents(connection):
        if not isinstance(value, dict):
            raise ValueError("replay receipt is invalid")
        receipt = cast(dict[str, object], value)
        if key == source_id:
            return True
        if receipt.get("predecessor_source") == source_id and not ordered_replay_handed_off(connection, receipt):
            return True
    return False

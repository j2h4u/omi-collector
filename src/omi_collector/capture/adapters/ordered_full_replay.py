"""Durable evidence that an ordered source repeats already published physical bytes."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from functools import partial
from hashlib import sha256
from typing import cast

from ..domain.physical_overlap import unique_subsequence_offset
from ..domain.physical_recovery import RECORD_SIZE, PhysicalSegment, PhysicalSpan, iter_physical_records
from .collector_state_db import StateKind
from .internal_audio_store import InternalAudioStore
from .ordered_custody import (
    OrderedPayload,
    check_replay_custody,
    completed_ordered_replays,
    has_ordered_replay_reference,
    ordered_replay_handed_off,
    replay_receipt_payload,
    verify_replay_published_window,
)
from .ordered_custody_queries import read_ordered_replay_receipt
from .ordered_payloads import select_ordered_payload
from .physical_source import authenticate_source, read_physical_span, source_identity

_KIND = "ordered_full_replay"

__all__ = [
    "completed_ordered_replays",
    "has_ordered_replay_reference",
    "ordered_replay_handed_off",
    "read_ordered_replay_receipt",
    "try_record_ordered_full_replay",
]


def _records(connection: sqlite3.Connection, source_id: str, offset: int, size: int):
    span = PhysicalSpan(source_id, offset, size)
    return iter_physical_records(PhysicalSegment((span,)), partial(read_physical_span, connection))


def _find_offset(connection: sqlite3.Connection, payload: OrderedPayload) -> int | None:
    predecessor = payload.predecessor
    pattern = [sha256(record).digest() for record in _records(connection, payload.source_id, 0, payload.byte_count)]
    if not pattern:
        raise ValueError("empty source cannot establish replay")
    record_offset = unique_subsequence_offset(
        pattern,
        (sha256(record).digest() for record in _records(connection, predecessor.source_id, 0, predecessor.byte_count)),
    )
    return None if record_offset is None else record_offset * RECORD_SIZE


def _matching_offset(connection: sqlite3.Connection, payload: OrderedPayload) -> int | None:
    predecessor = payload.predecessor
    if authenticate_source(connection, predecessor.source_id) != (predecessor.byte_count, predecessor.source_sha256):
        raise ValueError("replay predecessor custody changed")
    if authenticate_source(connection, payload.source_id) != (payload.byte_count, payload.source_sha256):
        raise ValueError("replay source custody changed")
    offset = _find_offset(connection, payload)
    if offset is None:
        return None
    left = _records(connection, predecessor.source_id, offset, payload.byte_count)
    right = _records(connection, payload.source_id, 0, payload.byte_count)
    if any(a != b for a, b in zip(left, right, strict=True)):
        raise ValueError("replay bytes differ")
    verify_replay_published_window(connection, payload, offset)
    return offset


def _require_source_identities(connection: sqlite3.Connection, payload: OrderedPayload) -> None:
    predecessor = payload.predecessor
    if source_identity(connection, payload.source_id) != (payload.byte_count, payload.source_sha256):
        raise ValueError("replay source custody changed")
    if source_identity(connection, predecessor.source_id) != (predecessor.byte_count, predecessor.source_sha256):
        raise ValueError("replay predecessor custody changed")


def try_record_ordered_full_replay(store: InternalAudioStore, payload: OrderedPayload) -> bool:
    """Record a complete, unique published replay without allocating a READY artifact."""
    with closing(store.state_db.open_connection(read_only=True)) as connection:
        connection.execute("BEGIN")
        existing = cast(
            tuple[object, ...] | None,
            connection.execute(
                "SELECT payload FROM state WHERE kind=? AND id=?", (_KIND, payload.source_id)
            ).fetchone(),
        )
        if existing is None and select_ordered_payload(connection) != payload:
            raise ValueError("replay source is not the next ordered payload")
        check_replay_custody(connection, payload)
        # Retained source records are immutable; close the SQLite snapshot before
        # streaming pages so a DELETE-journal reader does not block intake commits.
        connection.rollback()
        offset = _matching_offset(connection, payload)
        _require_source_identities(connection, payload)
        if offset is None:
            if existing is not None:
                raise ValueError("replay receipt no longer matches source")
            return False
        receipt = replay_receipt_payload(payload, offset)
    with store.state_db.transaction() as state:
        connection = state._connection
        current = state.get(StateKind(_KIND), payload.source_id)
        if current is None and select_ordered_payload(connection) != payload:
            raise ValueError("replay source is not the next ordered payload")
        check_replay_custody(connection, payload)
        _require_source_identities(connection, payload)
        verify_replay_published_window(connection, payload, offset)
        if current is not None and current != receipt:
            raise ValueError("replay receipt conflicts with custody")
        if current is None:
            state.put(StateKind(_KIND), payload.source_id, receipt)
        return True

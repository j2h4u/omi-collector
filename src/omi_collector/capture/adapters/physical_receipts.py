"""Durable byte-range receipts for individual device READs."""

from __future__ import annotations

import hashlib
import sqlite3
from dataclasses import dataclass
from typing import cast

from .collector_state_db import StateDBError, StateKind, StateTransaction, decode_state_payload

_RECORD_SIZE = 444
_MAX_PAGE = 128
_MAX_PART = _MAX_PAGE * _RECORD_SIZE


@dataclass(frozen=True, slots=True)
class PhysicalHead:
    source_id: str
    generation: int
    order: int
    read_start: int
    read_count: int
    source_start: int
    source_limit: int
    size: int
    receipt_count: int


@dataclass(frozen=True, slots=True)
class PhysicalPart:
    start: int
    end: int
    data: bytes
    replay: bool
    origin: str


def _head_key(source_id: str, generation: int) -> str:
    return f"head:{source_id}:{generation}"


def _prefix(source_id: str, generation: int) -> str:
    return f"part:{source_id}:{generation}:"


def begin_physical_read(connection: sqlite3.Connection, source_id: str, generation: int) -> None:
    state = StateTransaction(connection)
    key = _head_key(source_id, generation)
    if state.get(StateKind.CAPTURE_PHYSICAL_RECEIPT, key) is not None:
        raise StateDBError("physical READ head already exists")
    row = cast(
        tuple[bytes, int, bytes, bytes] | None,
        connection.execute(
            "SELECT l.read_start,l.read_count,s.sequence_start,s.sequence_limit FROM capture_read_leg l "
            "JOIN capture_source s ON s.source_id=l.source_id WHERE l.source_id=? AND l.leg_generation=?",
            (source_id, generation),
        ).fetchone(),
    )
    order = state.get(StateKind.CAPTURE_READ_ORDER, f"{source_id}:{generation}")
    if row is None or order is None or type(order.get("value")) is not int:
        raise StateDBError("physical READ identity is unavailable")
    state.put(
        StateKind.CAPTURE_PHYSICAL_RECEIPT,
        key,
        {
            "size": 0,
            "count": 0,
            "read_start": int.from_bytes(row[0], "big"),
            "read_count": row[1],
            "source_start": int.from_bytes(row[2], "big"),
            "source_limit": int.from_bytes(row[3], "big"),
            "order": order["value"],
        },
    )
    state.finish()


def _nonnegative_int(value: object) -> int:
    if type(value) is not int or value < 0:
        raise StateDBError("physical READ head is invalid")
    return value


def physical_read_head(connection: sqlite3.Connection, source_id: str, generation: int) -> PhysicalHead:
    """Return the durable READ identity and byte head from one SQLite snapshot."""
    state = StateTransaction(connection)
    value = state.get(StateKind.CAPTURE_PHYSICAL_RECEIPT, _head_key(source_id, generation))
    order = state.get(StateKind.CAPTURE_READ_ORDER, f"{source_id}:{generation}")
    row = cast(
        tuple[bytes, int, bytes, bytes] | None,
        connection.execute(
            "SELECT l.read_start,l.read_count,s.sequence_start,s.sequence_limit FROM capture_read_leg l "
            "JOIN capture_source s ON s.source_id=l.source_id WHERE l.source_id=? AND l.leg_generation=?",
            (source_id, generation),
        ).fetchone(),
    )
    if value is None or order is None or row is None:
        raise StateDBError("physical READ provenance is unavailable")
    size, count = value.get("size"), value.get("count")
    read_start, read_count, ordinal = value.get("read_start"), value.get("read_count"), value.get("order")
    size = _nonnegative_int(size)
    count = _nonnegative_int(count)
    read_start = _nonnegative_int(read_start)
    read_count = _nonnegative_int(read_count)
    ordinal = _nonnegative_int(ordinal)
    source_start = _nonnegative_int(value.get("source_start"))
    source_limit = _nonnegative_int(value.get("source_limit"))
    identity = (
        int.from_bytes(row[0], "big"),
        row[1],
        order.get("value"),
        int.from_bytes(row[2], "big"),
        int.from_bytes(row[3], "big"),
    )
    if (read_start, read_count, ordinal, source_start, source_limit) != identity:
        raise StateDBError("physical READ identity changed")
    if (
        read_count == 0
        or size > read_count * _RECORD_SIZE
        or not source_start <= read_start < read_start + read_count <= source_limit
    ):
        raise StateDBError("physical READ head is outside its leg")
    return PhysicalHead(source_id, generation, ordinal, read_start, read_count, source_start, source_limit, size, count)


def _read_locator(connection: sqlite3.Connection, leg_id: tuple[str, int], start: int, end: int, origin: str) -> bytes:
    source_id, generation = leg_id
    leg = cast(
        tuple[bytes, bytes, int] | None,
        connection.execute(
            "SELECT s.sequence_start,l.read_start,l.read_count FROM capture_source s JOIN capture_read_leg l "
            "ON s.source_id=l.source_id WHERE s.source_id=? AND l.leg_generation=?",
            (source_id, generation),
        ).fetchone(),
    )
    if leg is None:
        raise StateDBError("physical READ leg is missing")
    source_start = int.from_bytes(leg[0], "big")
    leg_start = int.from_bytes(leg[1], "big")
    if not 0 <= start < end <= leg[2] * _RECORD_SIZE or leg_start < source_start:
        raise StateDBError("physical READ range is outside its leg")
    if origin == "observation":
        chunks = cast(
            list[tuple[int, bytes]],
            connection.execute(
                "SELECT byte_offset,bytes FROM capture_observation_chunk WHERE source_id=? AND leg_generation=? "
                "AND byte_offset>? AND byte_offset<? AND byte_offset+length(bytes)>? ORDER BY byte_offset",
                (source_id, generation, start - _MAX_PART, end, start),
            ).fetchall(),
        )
        row = cast(
            tuple[int, bytes] | None,
            connection.execute(
                "SELECT received_bytes,tail FROM capture_observation WHERE source_id=? AND leg_generation=?",
                (source_id, generation),
            ).fetchone(),
        )
        if row is not None and row[1]:
            chunks.append((row[0] - len(row[1]), row[1]))
    else:
        base = (leg_start - source_start) * _RECORD_SIZE
        absolute_start = base + start
        absolute_end = base + end
        rows = cast(
            list[tuple[int, int, bytes]],
            connection.execute(
                "SELECT ordinal,device_timestamp,payload FROM capture_record WHERE source_id=? "
                "AND ordinal>=? AND ordinal<=? ORDER BY ordinal",
                (source_id, absolute_start // _RECORD_SIZE, (absolute_end - 1) // _RECORD_SIZE),
            ).fetchall(),
        )
        chunks = [
            (ordinal * _RECORD_SIZE - base, timestamp.to_bytes(4, "big") + payload)
            for ordinal, timestamp, payload in rows
        ]
        tail = cast(
            tuple[int, bytes] | None,
            connection.execute("SELECT byte_offset,bytes FROM capture_tail WHERE source_id=?", (source_id,)).fetchone(),
        )
        if tail is not None:
            chunks.append((tail[0] - base, tail[1]))
    result = bytearray()
    for offset, data in sorted(chunks):
        cursor = start + len(result)
        if offset <= cursor < offset + len(data):
            result.extend(data[cursor - offset : min(len(data), end - offset)])
        if start + len(result) == end:
            return bytes(result)
    return b""


def _part(connection: sqlite3.Connection, source_id: str, generation: int, value: dict[str, object]) -> PhysicalPart:
    start, end = value.get("start"), value.get("end")
    digest, origin, replay = value.get("sha256"), value.get("origin"), value.get("replay")
    if type(start) is not int or type(end) is not int or not 0 <= start < end <= start + _MAX_PART:
        raise StateDBError("physical READ receipt is invalid")
    if (
        not isinstance(digest, str)
        or not isinstance(origin, str)
        or origin not in {"canonical", "observation"}
        or type(replay) is not bool
    ):
        raise StateDBError("physical READ receipt is invalid")
    for candidate in (origin, "observation" if origin == "canonical" else "canonical"):
        data = _read_locator(connection, (source_id, generation), start, end, candidate)
        if len(data) == end - start and hashlib.sha256(data).hexdigest() == digest:
            return PhysicalPart(start, end, data, replay, origin)
    raise StateDBError("physical READ receipt no longer matches stored bytes")


def read_physical_receipts(
    connection: sqlite3.Connection, source_id: str, generation: int, after: int, limit: int
) -> tuple[int, tuple[PhysicalPart, ...]]:
    """Read and authenticate a bounded page beginning at a receipt boundary."""
    if type(after) is not int or after < 0 or type(limit) is not int or not 1 <= limit <= _MAX_PAGE:
        raise StateDBError("physical READ page bound is invalid")
    head = physical_read_head(connection, source_id, generation)
    size = head.size
    if after > size:
        raise StateDBError("physical READ page is past head")
    prefix = _prefix(source_id, generation)
    rows = cast(
        list[tuple[str]],
        connection.execute(
            "SELECT payload FROM state WHERE kind=? AND id>=? AND id<? ORDER BY id LIMIT ?",
            (StateKind.CAPTURE_PHYSICAL_RECEIPT.value, f"{prefix}{after:020d}", prefix + "~", limit),
        ).fetchall(),
    )
    parts: list[PhysicalPart] = []
    cursor = after
    for (payload,) in rows:
        part = _part(connection, source_id, generation, decode_state_payload(payload))
        if part.start != cursor or part.end > size:
            raise StateDBError("physical READ receipts are not contiguous")
        parts.append(part)
        cursor = part.end
    if cursor < size and not parts:
        raise StateDBError("physical READ receipt is missing")
    return size, tuple(parts)


def _authenticate_overlap(
    connection: sqlite3.Connection, leg_id: tuple[str, int], start: int, data: bytes, size: int
) -> None:
    source_id, generation = leg_id
    overlap_end = min(size, start + len(data))
    if overlap_end <= start:
        return
    prefix = _prefix(source_id, generation)
    preceding = cast(
        tuple[str] | None,
        connection.execute(
            "SELECT id FROM state WHERE kind=? AND id>=? AND id<=? ORDER BY id DESC LIMIT 1",
            (StateKind.CAPTURE_PHYSICAL_RECEIPT.value, prefix, f"{prefix}{start:020d}"),
        ).fetchone(),
    )
    if preceding is None:
        raise StateDBError("physical READ replay coverage is missing")
    rows = cast(
        list[tuple[str]],
        connection.execute(
            "SELECT payload FROM state WHERE kind=? AND id>=? AND id<? ORDER BY id",
            (StateKind.CAPTURE_PHYSICAL_RECEIPT.value, preceding[0], f"{prefix}{overlap_end:020d}"),
        ).fetchall(),
    )
    cursor = start
    for (payload,) in rows:
        value = decode_state_payload(payload)
        part_end = value.get("end")
        if type(part_end) is not int or part_end <= start:
            continue
        part = _part(connection, source_id, generation, value)
        begin = max(start, part.start)
        finish = min(overlap_end, part.end)
        if (
            begin != cursor
            or part.data[begin - part.start : finish - part.start] != data[begin - start : finish - start]
        ):
            raise StateDBError("physical READ replay differs from accepted bytes")
        cursor = finish
    if cursor != overlap_end:
        raise StateDBError("physical READ replay coverage is missing")


def record_physical_bytes(
    connection: sqlite3.Connection, leg_id: tuple[str, int], start: int, data: bytes, provenance: tuple[str, bool]
) -> None:
    """Extend one leg's exact accepted prefix in the surrounding transaction."""
    source_id, generation = leg_id
    origin, replay = provenance
    state = StateTransaction(connection)
    if state.get(StateKind.CAPTURE_PHYSICAL_RECEIPT, _head_key(source_id, generation)) is None:
        if state.get(StateKind.CAPTURE_READ_ORDER, f"{source_id}:{generation}") is not None:
            raise StateDBError("physical READ head is missing")
        return  # Legacy leg: no trustworthy READ_BEGIN receipt exists.
    head = physical_read_head(connection, source_id, generation)
    size, count = head.size, head.receipt_count
    if start > size or len(data) > _MAX_PART:
        raise StateDBError("physical READ checkpoint is not contiguous")
    _authenticate_overlap(connection, leg_id, start, data, size)
    if start + len(data) <= size:
        return
    new = data[size - start :]
    end = size + len(new)
    state = StateTransaction(connection)
    key = f"{_prefix(source_id, generation)}{size:020d}"
    if state.get(StateKind.CAPTURE_PHYSICAL_RECEIPT, key) is not None:
        raise StateDBError("physical READ receipt already exists")
    state.put(
        StateKind.CAPTURE_PHYSICAL_RECEIPT,
        key,
        {
            "start": size,
            "end": end,
            "sha256": hashlib.sha256(new).hexdigest(),
            "origin": origin,
            "replay": replay,
        },
    )
    state.put(
        StateKind.CAPTURE_PHYSICAL_RECEIPT,
        _head_key(source_id, generation),
        {
            "size": end,
            "count": count + 1,
            "read_start": head.read_start,
            "read_count": head.read_count,
            "source_start": head.source_start,
            "source_limit": head.source_limit,
            "order": head.order,
        },
    )
    state.finish()


def authenticate_physical_bytes(
    connection: sqlite3.Connection, leg_id: tuple[str, int], start: int, data: bytes
) -> None:
    """Reconcile a possibly committed replay without acknowledging missing receipts."""
    state = StateTransaction(connection)
    source_id, generation = leg_id
    if state.get(StateKind.CAPTURE_READ_ORDER, f"{source_id}:{generation}") is None:
        return
    head = physical_read_head(connection, source_id, generation)
    if start + len(data) > head.size:
        raise StateDBError("physical READ checkpoint was not committed")
    _authenticate_overlap(connection, leg_id, start, data, head.size)

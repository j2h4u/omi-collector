"""Freeze and reauthenticate packet projection for one physical READ."""

from __future__ import annotations

import hashlib
import sqlite3
from collections.abc import Iterator
from dataclasses import asdict, dataclass
from typing import Protocol, cast

from ..domain.physical_recovery import RECORD_SIZE
from ..domain.salvage_audio import SalvageRecord, iter_salvage_records
from .collector_state_db import StateDBError
from .physical_receipts import PhysicalHead, physical_read_head, read_physical_receipts
from .ready_ledger import canonical_json, is_sha256

_PAGE_PARTS = 128
_SOURCE_ID_LENGTH = 32
SALVAGE_PROOF_FORMAT = b"omi-salvage-proof-v1"


@dataclass(frozen=True, slots=True)
class FrozenSalvageLeg:
    head: PhysicalHead
    bytes_sha256: str
    projection_sha256: str
    packet_count: int
    loss_after: bool = False
    replay_of: PhysicalHead | None = None


class _Digest(Protocol):
    def update(self, data: bytes, /) -> None: ...


def salvage_leg_payload(item: FrozenSalvageLeg) -> dict[str, object]:
    return {
        "head": asdict(item.head),
        "bytes_sha256": item.bytes_sha256,
        "projection_sha256": item.projection_sha256,
        "packet_count": item.packet_count,
        "loss_after": item.loss_after,
        "replay_of": None if item.replay_of is None else asdict(item.replay_of),
    }


def salvage_proof_root(legs: tuple[FrozenSalvageLeg, ...]) -> bytes:
    if not legs:
        raise StateDBError("salvage proof has no physical READs")
    return hashlib.sha256(
        b"omi-salvage-proof-root-v1\0" + canonical_json([salvage_leg_payload(item) for item in legs])
    ).digest()


def _head_from_payload(value: object) -> PhysicalHead:
    if not isinstance(value, dict):
        raise StateDBError("frozen physical READ identity is invalid")
    head = cast(dict[str, object], value)
    fields = {
        "source_id",
        "generation",
        "order",
        "read_start",
        "read_count",
        "source_start",
        "source_limit",
        "size",
        "receipt_count",
    }
    if set(head) != fields or not isinstance(head["source_id"], str):
        raise StateDBError("frozen physical READ identity is invalid")
    if any(type(head[field]) is not int or cast(int, head[field]) < 0 for field in fields - {"source_id"}):
        raise StateDBError("frozen physical READ identity is invalid")
    physical = PhysicalHead(
        cast(str, head["source_id"]),
        cast(int, head["generation"]),
        cast(int, head["order"]),
        cast(int, head["read_start"]),
        cast(int, head["read_count"]),
        cast(int, head["source_start"]),
        cast(int, head["source_limit"]),
        cast(int, head["size"]),
        cast(int, head["receipt_count"]),
    )
    valid_identity = len(physical.source_id) == _SOURCE_ID_LENGTH and all(
        char in "0123456789abcdef" for char in physical.source_id
    )
    valid_counts = all((physical.generation, physical.read_count, physical.size, physical.receipt_count))
    if (
        not valid_identity
        or not valid_counts
        or physical.source_start > physical.read_start
        or physical.read_start + physical.read_count > physical.source_limit
        or physical.size > physical.read_count * RECORD_SIZE
    ):
        raise StateDBError("frozen physical READ identity is invalid")
    return physical


def salvage_leg_from_payload(value: object) -> FrozenSalvageLeg:
    if not isinstance(value, dict):
        raise StateDBError("frozen physical READ is invalid")
    item = cast(dict[str, object], value)
    if set(item) != {"head", "bytes_sha256", "projection_sha256", "packet_count", "loss_after", "replay_of"}:
        raise StateDBError("frozen physical READ is invalid")
    physical = _head_from_payload(item["head"])
    if not is_sha256(item["bytes_sha256"]) or not is_sha256(item["projection_sha256"]):
        raise StateDBError("frozen physical READ digest is invalid")
    if (
        type(item["packet_count"]) is not int
        or cast(int, item["packet_count"]) < 0
        or type(item["loss_after"]) is not bool
    ):
        raise StateDBError("frozen physical READ packet count is invalid")
    replay_value = item["replay_of"]
    replay_head = None if replay_value is None else _head_from_payload(replay_value)
    if replay_head is not None and (
        replay_head.order == physical.order
        or replay_head.read_start != physical.read_start
        or replay_head.size < physical.size
    ):
        raise StateDBError("frozen replay READ identity is invalid")
    return FrozenSalvageLeg(
        physical,
        cast(str, item["bytes_sha256"]),
        cast(str, item["projection_sha256"]),
        cast(int, item["packet_count"]),
        cast(bool, item["loss_after"]),
        replay_head,
    )


def _leg_bytes(connection: sqlite3.Connection, head: PhysicalHead) -> Iterator[bytes]:
    if not connection.in_transaction:
        raise StateDBError("physical READ requires a stable snapshot")
    if physical_read_head(connection, head.source_id, head.generation) != head:
        raise StateDBError("physical READ head changed")
    cursor = 0
    parts_seen = 0
    while cursor < head.size:
        size, parts = read_physical_receipts(connection, head.source_id, head.generation, cursor, _PAGE_PARTS)
        if size != head.size or not parts:
            raise StateDBError("physical READ ended before frozen head")
        for part in parts:
            if part.start != cursor or part.end <= part.start or len(part.data) != part.end - part.start:
                raise StateDBError("physical READ range is not contiguous")
            cursor = part.end
            parts_seen += 1
            yield part.data
    if cursor != head.size or parts_seen != head.receipt_count:
        raise StateDBError("physical READ receipt count changed")
    if physical_read_head(connection, head.source_id, head.generation) != head:
        raise StateDBError("physical READ head changed")


def _projection_record(digest: _Digest, record: SalvageRecord) -> None:
    encoded = canonical_json(
        {
            "start": record.start,
            "end": record.end,
            "decoded_prefix_end": record.decoded_prefix_end,
            "timestamp": record.timestamp,
            "packets": len(record.packets),
            "boundary_before": record.boundary_before,
            "incomplete": record.incomplete,
            "invalid": record.invalid,
        }
    )
    digest.update(len(encoded).to_bytes(8, "big"))
    digest.update(encoded)


def freeze_salvage_leg(connection: sqlite3.Connection, head: PhysicalHead) -> FrozenSalvageLeg:
    """Authenticate the complete READ and freeze its packet projection in one pass."""
    byte_digest = hashlib.sha256()
    projection_digest = hashlib.sha256(b"omi-salvage-projection-v1\0")

    def chunks() -> Iterator[bytes]:
        for chunk in _leg_bytes(connection, head):
            byte_digest.update(chunk)
            yield chunk

    count = 0
    for record in iter_salvage_records(chunks()):
        _projection_record(projection_digest, record)
        count += len(record.packets)
    return FrozenSalvageLeg(head, byte_digest.hexdigest(), projection_digest.hexdigest(), count)


def salvage_records(connection: sqlite3.Connection, frozen: FrozenSalvageLeg) -> Iterator[SalvageRecord]:
    """Yield frozen records and reject changed bytes or packet projection on exhaustion."""
    byte_digest = hashlib.sha256()
    projection_digest = hashlib.sha256(b"omi-salvage-projection-v1\0")

    def chunks() -> Iterator[bytes]:
        for chunk in _leg_bytes(connection, frozen.head):
            byte_digest.update(chunk)
            yield chunk

    count = 0
    for record in iter_salvage_records(chunks()):
        _projection_record(projection_digest, record)
        count += len(record.packets)
        yield record
    if (byte_digest.hexdigest(), projection_digest.hexdigest(), count) != (
        frozen.bytes_sha256,
        frozen.projection_sha256,
        frozen.packet_count,
    ):
        raise StateDBError("physical READ projection changed")


def proven_complete_replay(connection: sqlite3.Connection, earlier: FrozenSalvageLeg, later: PhysicalHead) -> bool:
    """Recognize a complete exact prefix replay only after the later READ has DONE."""
    first = earlier.head
    if (
        later.order <= first.order
        or later.read_start != first.read_start
        or first.size == 0
        or first.size > later.size
        or later.size != later.read_count * RECORD_SIZE
    ):
        return False
    if not (_read_incidents(connection, first) & _read_incidents(connection, later)):
        return False
    done = cast(
        tuple[object, object, object] | None,
        connection.execute(
            "SELECT verified_count,done_next,received_bytes FROM capture_read_leg WHERE source_id=? AND leg_generation=?",
            (later.source_id, later.generation),
        ).fetchone(),
    )
    if done is None or type(done[0]) is not int or not isinstance(done[1], bytes):
        return False
    if (
        int.from_bytes(done[1], "big") != later.read_start + later.read_count
        or done[0] < later.read_start - later.source_start + later.read_count
        or done[2] != later.size
    ):
        return False
    return _exact_prefix(connection, earlier, later)


def proven_observed_replay(connection: sqlite3.Connection, repeated: FrozenSalvageLeg, original: PhysicalHead) -> bool:
    """Prove a later READ repeats a causally linked physical prefix."""
    if (
        original.order == repeated.head.order
        or original.read_start != repeated.head.read_start
        or repeated.head.size > original.size
    ):
        return False
    if not (_read_incidents(connection, repeated.head) & _read_incidents(connection, original)):
        return False
    return _exact_prefix(connection, repeated, original)


def _read_incidents(connection: sqlite3.Connection, head: PhysicalHead) -> set[str]:
    rows = cast(
        list[tuple[str]],
        connection.execute(
            "SELECT incident_id FROM capture_framing_incident WHERE incident_id=? "
            "UNION SELECT incident_id FROM capture_recovery_candidate WHERE source_id=? AND leg_generation=? "
            "UNION SELECT incident_id FROM capture_observation WHERE source_id=? AND leg_generation=?",
            (head.source_id, head.source_id, head.generation, head.source_id, head.generation),
        ).fetchall(),
    )
    return {str(row[0]) for row in rows}


def _exact_prefix(connection: sqlite3.Connection, source: FrozenSalvageLeg, target: PhysicalHead) -> bool:
    later_chunks = iter(_leg_bytes(connection, target))
    later_buffer = b""
    digest = hashlib.sha256()
    for first_chunk in _leg_bytes(connection, source.head):
        digest.update(first_chunk)
        position = 0
        while position < len(first_chunk):
            if not later_buffer:
                later_buffer = next(later_chunks, b"")
                if not later_buffer:
                    return False
            count = min(len(later_buffer), len(first_chunk) - position)
            if first_chunk[position : position + count] != later_buffer[:count]:
                return False
            position += count
            later_buffer = later_buffer[count:]
    if digest.hexdigest() != source.bytes_sha256:
        raise StateDBError("physical READ bytes changed during replay proof")
    return True

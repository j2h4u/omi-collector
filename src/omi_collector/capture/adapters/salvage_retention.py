"""Prove stored physical ranges are covered by published packet projections."""

from __future__ import annotations

import hashlib
import sqlite3
from collections import defaultdict
from collections.abc import Iterable
from typing import cast

from ..domain.physical_recovery import RECORD_SIZE
from .collector_state_db import StateDBError, StateKind, StateTransaction
from .physical_receipts import PhysicalHead, physical_read_head, read_physical_receipts
from .ready_ledger import canonical_json, is_sha256, salvage_receipt_bound, source_lineage, valid_ledger_entry
from .salvage_projection import FrozenSalvageLeg, freeze_salvage_leg, salvage_leg_from_payload


class IncompleteSalvageProofError(ValueError):
    """The retained source does not have exhaustive publication proof."""


def _published_head(connection: sqlite3.Connection, source_id: str, generation: int) -> PhysicalHead:
    state = StateTransaction(connection)
    head = physical_read_head(connection, source_id, generation)
    receipt = state.get(StateKind.SALVAGE_PUBLICATION_RECEIPT, f"{source_id}:{generation}")
    if receipt is None or set(receipt) != {"version", "artifact_id", "descriptor_sha256", "disposition", "leg"}:
        raise IncompleteSalvageProofError("missing publication receipt")
    artifact = receipt["artifact_id"]
    ledger = state.get(StateKind.READY_PUBLICATION, artifact) if isinstance(artifact, str) else None
    frozen = salvage_leg_from_payload(receipt["leg"])
    fresh = freeze_salvage_leg(connection, head)
    if (
        receipt["version"] != 1
        or not is_sha256(receipt["descriptor_sha256"])
        or receipt["disposition"] != ("exact_replay" if frozen.replay_of is not None else "emitted")
        or (frozen.head, frozen.bytes_sha256, frozen.projection_sha256, frozen.packet_count)
        != (fresh.head, fresh.bytes_sha256, fresh.projection_sha256, fresh.packet_count)
        or not valid_ledger_entry(artifact, ledger)
    ):
        raise IncompleteSalvageProofError("publication receipt does not match the physical READ")
    if not salvage_receipt_bound(cast(dict[str, object], ledger), f"{source_id}:{generation}", receipt):
        raise IncompleteSalvageProofError("publication ledger does not bind the receipt")
    if frozen.replay_of is not None:
        target = frozen.replay_of
        target_receipt = state.get(StateKind.SALVAGE_PUBLICATION_RECEIPT, f"{target.source_id}:{target.generation}")
        if target_receipt is not None:
            _verify_observed_replay(frozen, receipt, target_receipt, cast(dict[str, object], ledger))
        else:
            _verify_numbered_replay(frozen, cast(dict[str, object], ledger))
    return head


def _verify_numbered_replay(frozen: FrozenSalvageLeg, ledger: dict[str, object]) -> None:
    target = frozen.replay_of
    if (
        target is None
        or target.order <= frozen.head.order
        or target.read_start != frozen.head.read_start
        or target.size < frozen.head.size
        or target.size != target.read_count * RECORD_SIZE
    ):
        raise IncompleteSalvageProofError("replay target identity is invalid")
    cursor = target.read_start
    end = cursor + (frozen.head.size + RECORD_SIZE - 1) // RECORD_SIZE
    for start, limit, _ in source_lineage(ledger):
        if start <= cursor < limit:
            cursor = min(end, limit)
    if cursor != end:
        raise IncompleteSalvageProofError("replay target is not covered by numbered lineage")


def _verify_observed_replay(
    frozen: FrozenSalvageLeg, receipt: dict[str, object], target_receipt: dict[str, object], ledger: dict[str, object]
) -> None:
    target = frozen.replay_of
    if target is None or set(target_receipt) != {"version", "artifact_id", "descriptor_sha256", "disposition", "leg"}:
        raise IncompleteSalvageProofError("observed replay target receipt is invalid")
    published = salvage_leg_from_payload(target_receipt["leg"])
    key = f"{target.source_id}:{target.generation}"
    if not all(
        (
            target_receipt["version"] == 1,
            target_receipt["disposition"] == "emitted",
            target_receipt["artifact_id"] == receipt["artifact_id"],
            target_receipt["descriptor_sha256"] == receipt["descriptor_sha256"],
            salvage_receipt_bound(ledger, key, target_receipt),
            published.head == target,
            published.replay_of is None,
            target.order != frozen.head.order,
            target.read_start == frozen.head.read_start,
            target.size >= frozen.head.size,
        )
    ):
        raise IncompleteSalvageProofError("observed replay target identity changed")
    if target.size == frozen.head.size and published.bytes_sha256 != frozen.bytes_sha256:
        raise IncompleteSalvageProofError("observed replay target bytes differ")


def _add_match(
    covered: dict[tuple[str, int, int], list[tuple[int, int]]],
    key: tuple[str, int, int],
    target: tuple[int, bytes],
    part: tuple[int, bytes],
) -> None:
    offset, data = target
    start, physical = part
    left, right = max(offset, start), min(offset + len(data), start + len(physical))
    if left >= right:
        return
    first, second = data[left - offset : right - offset], physical[left - start : right - start]
    if first == second:
        covered[key].append((left - offset, right - offset))
        return
    begin = None
    for index, (a, b) in enumerate(zip(first, second, strict=True)):
        if a == b and begin is None:
            begin = index
        elif a != b and begin is not None:
            covered[key].append((left - offset + begin, left - offset + index))
            begin = None
    if begin is not None:
        covered[key].append((left - offset + begin, right - offset))


def _cover_part(
    connection: sqlite3.Connection,
    head: PhysicalHead,
    start: int,
    physical: bytes,
    covered: dict[tuple[str, int, int], list[tuple[int, int]]],
) -> None:
    absolute = (head.read_start - head.source_start) * RECORD_SIZE + start
    end = absolute + len(physical)
    record_rows = cast(
        Iterable[tuple[int, int, bytes]],
        connection.execute(
            "SELECT ordinal,device_timestamp,payload FROM capture_record WHERE source_id=? AND ordinal>=? AND ordinal<=?",
            (head.source_id, absolute // RECORD_SIZE, (end - 1) // RECORD_SIZE),
        ),
    )
    for ordinal, timestamp, payload in record_rows:
        _add_match(
            covered,
            ("record", head.generation, ordinal),
            (ordinal * RECORD_SIZE, timestamp.to_bytes(4, "big") + payload),
            (absolute, physical),
        )
    tail = cast(
        tuple[int, int, bytes] | None,
        connection.execute(
            "SELECT leg_generation,byte_offset,bytes FROM capture_tail WHERE source_id=?", (head.source_id,)
        ).fetchone(),
    )
    if tail is not None and tail[0] == head.generation:
        _add_match(covered, ("tail", head.generation, 0), (tail[1], tail[2]), (absolute, physical))
    chunks = cast(
        Iterable[tuple[int, bytes]],
        connection.execute(
            "SELECT byte_offset,bytes FROM capture_observation_chunk WHERE source_id=? AND leg_generation=? "
            "AND byte_offset<? AND byte_offset+length(bytes)>?",
            (head.source_id, head.generation, start + len(physical), start),
        ),
    )
    for offset, data in chunks:
        _add_match(covered, ("chunk", head.generation, offset), (offset, data), (start, physical))
    observation = cast(
        tuple[int, bytes] | None,
        connection.execute(
            "SELECT received_bytes,tail FROM capture_observation WHERE source_id=? AND leg_generation=?",
            (head.source_id, head.generation),
        ).fetchone(),
    )
    if observation is not None and observation[1]:
        _add_match(
            covered,
            ("observation_tail", head.generation, 0),
            (observation[0] - len(observation[1]), observation[1]),
            (start, physical),
        )


def _has_full_coverage(intervals: list[tuple[int, int]], length: int) -> bool:
    cursor = 0
    for start, end in sorted(intervals):
        if start > cursor:
            return False
        cursor = max(cursor, end)
    return cursor == length


def _canonical_lengths(connection: sqlite3.Connection, source_id: str) -> dict[tuple[str, int, int], int]:
    source = cast(
        tuple[int, str] | None,
        connection.execute(
            "SELECT committed_count,committed_sha256 FROM capture_source WHERE source_id=?", (source_id,)
        ).fetchone(),
    )
    if source is None:
        raise IncompleteSalvageProofError("source is missing")
    lengths: dict[tuple[str, int, int], int] = {}
    digest = hashlib.sha256()
    count = 0
    record_rows = cast(
        Iterable[tuple[int, int, bytes]],
        connection.execute(
            "SELECT ordinal,device_timestamp,payload FROM capture_record WHERE source_id=? ORDER BY ordinal",
            (source_id,),
        ),
    )
    for ordinal, timestamp, payload in record_rows:
        if ordinal != count:
            raise IncompleteSalvageProofError("canonical record sequence is incomplete")
        digest.update(timestamp.to_bytes(4, "big") + payload)
        lengths[("record", 0, ordinal)] = RECORD_SIZE
        count += 1
    if (count, digest.hexdigest()) != (source[0], source[1]):
        raise IncompleteSalvageProofError("canonical source checkpoint changed")
    tail = cast(
        tuple[int, int, int, bytes] | None,
        connection.execute(
            "SELECT leg_generation,complete_high_water,byte_offset,bytes FROM capture_tail WHERE source_id=?",
            (source_id,),
        ).fetchone(),
    )
    if tail is not None:
        if tail[1] != count or tail[2] != count * RECORD_SIZE:
            raise IncompleteSalvageProofError("canonical tail checkpoint changed")
        lengths[("tail", tail[0], 0)] = len(tail[3])
    return lengths


def _published_heads(connection: sqlite3.Connection, source_id: str) -> dict[int, PhysicalHead]:
    generation_rows = cast(
        Iterable[tuple[int]],
        connection.execute(
            "SELECT leg_generation FROM capture_read_leg WHERE source_id=? ORDER BY leg_generation", (source_id,)
        ),
    )
    generations = [row[0] for row in generation_rows]
    if not generations:
        raise IncompleteSalvageProofError("physical READs are missing")
    heads: dict[int, PhysicalHead] = {}
    for generation in generations:
        head = physical_read_head(connection, source_id, generation)
        heads[generation] = _published_head(connection, source_id, generation) if head.size else head
    return heads


def _observation_lengths(
    connection: sqlite3.Connection,
    source_id: str,
    heads: dict[int, PhysicalHead],
    lengths: dict[tuple[str, int, int], int],
) -> None:
    observations = cast(
        Iterable[tuple[int, bytes, int, int, bytes]],
        connection.execute(
            "SELECT leg_generation,read_start,read_count,received_bytes,tail FROM capture_observation WHERE source_id=?",
            (source_id,),
        ),
    )
    for generation, read_start, read_count, received, tail_bytes in observations:
        head = heads.get(generation)
        if head is None or (int.from_bytes(read_start, "big"), read_count, received) != (
            head.read_start,
            head.read_count,
            head.size,
        ):
            raise IncompleteSalvageProofError("observation checkpoint differs from its READ")
        if tail_bytes:
            lengths[("observation_tail", generation, 0)] = len(tail_bytes)
    chunks = cast(
        Iterable[tuple[int, int, int]],
        connection.execute(
            "SELECT leg_generation,byte_offset,length(bytes) FROM capture_observation_chunk WHERE source_id=?",
            (source_id,),
        ),
    )
    for generation, offset, length in chunks:
        head = heads.get(generation)
        if head is None or offset + length > head.size:
            raise IncompleteSalvageProofError("observation range exceeds its READ")
        lengths[("chunk", generation, offset)] = length


def verify_salvage_coverage(connection: sqlite3.Connection, source_id: str) -> None:
    """Verify each current locator is covered by an emitted READ."""
    if not connection.in_transaction:
        raise StateDBError("salvage retention requires a stable transaction")
    lengths = _canonical_lengths(connection, source_id)
    heads = _published_heads(connection, source_id)
    _observation_lengths(connection, source_id, heads, lengths)
    covered: dict[tuple[str, int, int], list[tuple[int, int]]] = defaultdict(list)
    for head in heads.values():
        cursor = 0
        while cursor < head.size:
            _, parts = read_physical_receipts(connection, source_id, head.generation, cursor, 128)
            if not parts:
                raise IncompleteSalvageProofError("physical READ has a gap")
            for part in parts:
                _cover_part(connection, head, part.start, part.data, covered)
                cursor = part.end
    for (kind, generation, offset), length in lengths.items():
        options = heads if kind == "record" else (generation,)
        if not any(_has_full_coverage(covered[(kind, option, offset)], length) for option in options):
            raise IncompleteSalvageProofError("stored bytes are not covered by published READs")
    if not lengths:
        raise IncompleteSalvageProofError("source contains no physical data")


_PAYLOAD_TABLES = (
    ("capture_record", ("ordinal",)),
    ("capture_tail", ()),
    ("capture_observation_chunk", ("leg_generation", "byte_offset")),
    ("capture_observation", ("leg_generation",)),
)
_PAGE_SIZE = 128


def _row_hash(rows: list[tuple[object, ...]]) -> str:
    digest = hashlib.sha256()
    for row in rows:
        for value in row:
            encoded = repr(value).encode()
            digest.update(len(encoded).to_bytes(8, "big"))
            digest.update(encoded)
    return digest.hexdigest()


def _custody_is_clear(connection: sqlite3.Connection, source_id: str) -> bool:
    if connection.execute(
        "SELECT 1 WHERE EXISTS (SELECT 1 FROM capture_conflict WHERE source_id=?) "
        "OR EXISTS (SELECT 1 FROM capture_evidence WHERE source_id=?) "
        "OR EXISTS (SELECT 1 FROM capture_historical_custody WHERE source_id=?) "
        "OR EXISTS (SELECT 1 FROM publication_cohort_member WHERE source_id=?) "
        "OR EXISTS (SELECT 1 FROM ready_stage_range WHERE source_id=?) "
        "OR EXISTS (SELECT 1 FROM ready_v2_stage_range WHERE source_id=?)",
        (source_id,) * 6,
    ).fetchone():
        return False
    if connection.execute(
        "SELECT 1 FROM state WHERE kind=? AND id=?", (StateKind.ORDERED_RETIREMENT.value, source_id)
    ).fetchone():
        return False
    if connection.execute(
        "SELECT 1 FROM ready_v2_output_stage WHERE instr(descriptor, ?) > 0 LIMIT 1", (source_id.encode(),)
    ).fetchone():
        return False
    if connection.execute(
        "SELECT 1 FROM state s JOIN publication_cohort c ON c.cohort_id=s.id "
        "WHERE s.kind=? AND c.lifecycle!='complete' AND instr(s.payload,?)>0 LIMIT 1",
        (StateKind.SALVAGE_COHORT.value, source_id),
    ).fetchone():
        return False
    direct = cast(
        tuple[str, int] | None,
        connection.execute(
            "SELECT status,verified_conflict FROM capture_framing_incident WHERE incident_id=?", (source_id,)
        ).fetchone(),
    )
    linked = cast(
        list[tuple[str, int]],
        connection.execute(
            "SELECT i.status,i.verified_conflict FROM capture_framing_incident i "
            "JOIN capture_recovery_candidate c ON c.incident_id=i.incident_id WHERE c.source_id=?",
            (source_id,),
        ).fetchall(),
    )
    observations = cast(
        list[tuple[str, int]],
        connection.execute(
            "SELECT i.status,i.verified_conflict FROM capture_framing_incident i "
            "JOIN capture_observation o ON o.incident_id=i.incident_id WHERE o.source_id=?",
            (source_id,),
        ).fetchall(),
    )
    incidents = ([] if direct is None else [direct]) + linked + observations
    return bool(incidents) and all(tuple(row) == ("settled", 0) for row in incidents)


def _identity_hash(connection: sqlite3.Connection, source_id: str) -> str:
    rows: list[tuple[object, ...]] = []
    for sql, args in (
        ("SELECT * FROM capture_source WHERE source_id=?", (source_id,)),
        ("SELECT * FROM capture_read_leg WHERE source_id=? ORDER BY leg_generation", (source_id,)),
        (
            (
                "SELECT * FROM capture_framing_incident WHERE incident_id=? OR incident_id IN "
                "(SELECT incident_id FROM capture_recovery_candidate WHERE source_id=?) ORDER BY incident_id"
            ),
            (source_id, source_id),
        ),
        (
            "SELECT * FROM capture_recovery_candidate WHERE source_id=? ORDER BY incident_id,leg_generation",
            (source_id,),
        ),
        (
            "SELECT * FROM state WHERE kind=? AND id LIKE ? ORDER BY id",
            (StateKind.CAPTURE_READ_ORDER.value, f"{source_id}:%"),
        ),
        (
            "SELECT * FROM state WHERE kind=? AND id LIKE ? ORDER BY id",
            (StateKind.CAPTURE_PHYSICAL_RECEIPT.value, f"head:{source_id}:%"),
        ),
        (
            "SELECT * FROM state WHERE kind=? AND id LIKE ? ORDER BY id",
            (StateKind.SALVAGE_PUBLICATION_RECEIPT.value, f"{source_id}:%"),
        ),
    ):
        rows.extend(cast(Iterable[tuple[object, ...]], connection.execute(sql, args)))
    state = StateTransaction(connection)
    generation_rows = cast(
        Iterable[tuple[int]],
        connection.execute(
            "SELECT leg_generation FROM capture_read_leg WHERE source_id=? ORDER BY leg_generation", (source_id,)
        ),
    )
    for (generation,) in generation_rows:
        receipt = state.get(StateKind.SALVAGE_PUBLICATION_RECEIPT, f"{source_id}:{generation}")
        if receipt is None:
            continue
        frozen = salvage_leg_from_payload(receipt.get("leg"))
        if frozen.replay_of is not None:
            target = frozen.replay_of
            target_key = f"{target.source_id}:{target.generation}"
            target_receipt = state.get(StateKind.SALVAGE_PUBLICATION_RECEIPT, target_key)
            if target_receipt is not None:
                rows.append((target_key, repr(sorted(target_receipt.items()))))
        artifact = receipt.get("artifact_id")
        ledger = state.get(StateKind.READY_PUBLICATION, artifact) if isinstance(artifact, str) else None
        if not valid_ledger_entry(artifact, ledger):
            raise IncompleteSalvageProofError("publication ledger changed")
        if ledger is None:
            raise IncompleteSalvageProofError("publication ledger is missing")
        normalized: dict[str, object] = {**ledger, "state": "ready"}
        rows.append((artifact, repr(sorted(normalized.items()))))
    return _row_hash(rows)


_PAGE_QUERIES = {
    "capture_record": "SELECT ordinal FROM capture_record WHERE source_id=? AND ordinal<=? ORDER BY ordinal LIMIT 129",
    "capture_tail": "SELECT source_id,leg_generation,complete_high_water,received_high_water,byte_offset FROM capture_tail WHERE source_id=? LIMIT 129",
    "capture_observation_chunk": "SELECT leg_generation,byte_offset FROM capture_observation_chunk WHERE source_id=? AND (leg_generation,byte_offset)<=(?,?) ORDER BY leg_generation,byte_offset LIMIT 129",
    "capture_observation": "SELECT leg_generation,incident_id,read_start,read_count,fault_offset,conflict_frontier,prefix_record_count,received_bytes,done FROM capture_observation WHERE source_id=? AND leg_generation<=? ORDER BY leg_generation LIMIT 129",
}
_SCAN_QUERIES = {
    "capture_record": "SELECT ordinal FROM capture_record WHERE source_id=? ORDER BY ordinal",
    "capture_tail": "SELECT source_id,leg_generation,complete_high_water,received_high_water,byte_offset FROM capture_tail WHERE source_id=?",
    "capture_observation_chunk": "SELECT leg_generation,byte_offset FROM capture_observation_chunk WHERE source_id=? ORDER BY leg_generation,byte_offset",
    "capture_observation": "SELECT leg_generation,incident_id,read_start,read_count,fault_offset,conflict_frontier,prefix_record_count,received_bytes,done FROM capture_observation WHERE source_id=? ORDER BY leg_generation",
}
_DELETE_QUERIES = {
    "capture_record": "DELETE FROM capture_record WHERE source_id=? AND ordinal IN (SELECT ordinal FROM capture_record WHERE source_id=? ORDER BY ordinal LIMIT ?)",
    "capture_tail": "DELETE FROM capture_tail WHERE source_id=? AND source_id IN (SELECT source_id FROM capture_tail WHERE source_id=? LIMIT ?)",
    "capture_observation_chunk": "DELETE FROM capture_observation_chunk WHERE source_id=? AND (leg_generation,byte_offset) IN (SELECT leg_generation,byte_offset FROM capture_observation_chunk WHERE source_id=? ORDER BY leg_generation,byte_offset LIMIT ?)",
    "capture_observation": "DELETE FROM capture_observation WHERE source_id=? AND leg_generation IN (SELECT leg_generation FROM capture_observation WHERE source_id=? ORDER BY leg_generation LIMIT ?)",
}


def _page_rows(
    connection: sqlite3.Connection, source_id: str, table: str, last: list[object]
) -> list[tuple[object, ...]]:
    return list(cast(Iterable[tuple[object, ...]], connection.execute(_PAGE_QUERIES[table], (source_id, *last))))


def _payload_pages(connection: sqlite3.Connection, source_id: str) -> list[dict[str, object]]:
    pages: list[dict[str, object]] = []
    for table, columns in _PAYLOAD_TABLES:
        cursor = connection.execute(_SCAN_QUERIES[table], (source_id,))
        names = [item[0] for item in cursor.description]
        while values := cast(list[tuple[object, ...]], cursor.fetchmany(_PAGE_SIZE)):
            pages.append(
                {
                    "table": table,
                    "last": [values[-1][names.index(col)] for col in columns],
                    "count": len(values),
                    "sha256": _row_hash(values),
                }
            )
    return pages


def _valid_pages(value: object) -> bool:
    if not isinstance(value, list) or not value:
        return False
    table_keys = dict(_PAYLOAD_TABLES)
    ordering = {table: index for index, (table, _) in enumerate(_PAYLOAD_TABLES)}
    previous_table = -1
    previous_last: tuple[int, ...] = ()
    for item in cast(list[object], value):
        page = cast(dict[str, object], item) if isinstance(item, dict) else {}
        if set(page) != {"table", "last", "count", "sha256"}:
            return False
        table = page["table"]
        if (
            not isinstance(table, str)
            or table not in table_keys
            or not isinstance(page["last"], list)
            or len(cast(list[object], page["last"])) != len(table_keys[table])
        ):
            return False
        if (
            any(type(item) is not int or item < 0 for item in cast(list[object], page["last"]))
            or type(page["count"]) is not int
            or not 0 < page["count"] <= _PAGE_SIZE
            or not is_sha256(page["sha256"])
        ):
            return False
        table_index = ordering[table]
        last = tuple(cast(list[int], page["last"]))
        if table_index < previous_table or (table_index == previous_table and last <= previous_last):
            return False
        previous_table, previous_last = table_index, last
    return True


def authorize_salvage_retention(connection: sqlite3.Connection, source_id: str, now_ns: int, retention_ns: int) -> bool:
    """Freeze publication proof and start a fresh retention period in the caller's write transaction."""
    state = StateTransaction(connection)
    if state.get(StateKind.SALVAGE_SOURCE_TERMINAL, source_id) is not None:
        return False
    row = cast(
        tuple[object, ...] | None,
        connection.execute(
            "SELECT source_type,lifecycle,block_reason,quarantine_disposition FROM capture_source WHERE source_id=?",
            (source_id,),
        ).fetchone(),
    )
    if row is None or tuple(row[:3]) != ("quarantine", "blocked", "framing_unresolved"):
        return False
    if row[3] not in {"unclassified", "unprocessable"} or not _custody_is_clear(connection, source_id):
        return False
    try:
        verify_salvage_coverage(connection, source_id)
    except IncompleteSalvageProofError, StateDBError, ValueError:
        return False
    terminal, deadline = str(now_ns), str(now_ns + retention_ns)
    connection.execute(
        "UPDATE capture_source SET quarantine_disposition='unprocessable',terminal_reason='salvage publication confirmed',"
        "terminal_time=?,retention_deadline=?,certified_prefix_count=NULL,coverage_digest=NULL WHERE source_id=?",
        (terminal, deadline, source_id),
    )
    pages = _payload_pages(connection, source_id)
    if not pages:
        raise StateDBError("salvage proof contains no retained payload")
    marker: dict[str, object] = {
        "version": 1,
        "terminal_time": terminal,
        "deadline": deadline,
        "retention_ns": retention_ns,
        "identity_sha256": _identity_hash(connection, source_id),
        "plan_sha256": hashlib.sha256(canonical_json({"version": 1, "pages": pages})).hexdigest(),
    }
    state.put(StateKind.SALVAGE_SOURCE_TERMINAL, source_id, marker)
    state.put(StateKind.SALVAGE_SOURCE_TERMINAL, f"plan:{source_id}", {"version": 1, "pages": pages})
    state.put(
        StateKind.SALVAGE_SOURCE_TERMINAL,
        f"progress:{source_id}",
        {"version": 1, "page": 0, "count": pages[0]["count"], "sha256": pages[0]["sha256"], "parts_started": False},
    )
    return True


def _marker_valid(marker: dict[str, object]) -> bool:
    if set(marker) != {
        "version",
        "terminal_time",
        "deadline",
        "retention_ns",
        "identity_sha256",
        "plan_sha256",
    }:
        return False
    terminal, deadline, duration = marker["terminal_time"], marker["deadline"], marker["retention_ns"]
    if not all(isinstance(value, str) and value.isascii() and value.isdecimal() for value in (terminal, deadline)):
        return False
    terminal, deadline = cast(str, terminal), cast(str, deadline)
    if type(duration) is not int or duration <= 0 or int(terminal) + duration != int(deadline):
        return False
    return marker["version"] == 1 and all(is_sha256(marker[key]) for key in ("identity_sha256", "plan_sha256"))


def _plan_valid(marker: dict[str, object], plan: dict[str, object], progress: dict[str, object]) -> bool:
    if set(plan) != {"version", "pages"} or plan["version"] != 1 or not _valid_pages(plan["pages"]):
        return False
    if hashlib.sha256(canonical_json(plan)).hexdigest() != marker["plan_sha256"]:
        return False
    if set(progress) != {"version", "page", "count", "sha256", "parts_started"} or progress["version"] != 1:
        return False
    pages = cast(list[dict[str, object]], plan["pages"])
    index, count, started = progress["page"], progress["count"], progress["parts_started"]
    return all(
        (
            type(index) is int,
            isinstance(index, int) and 0 <= index <= len(pages),
            type(count) is int,
            isinstance(count, int) and 0 <= count <= _PAGE_SIZE,
            type(started) is bool,
            (not started or index == len(pages)),
            is_sha256(progress["sha256"]),
        )
    )


def _source_matches_marker(connection: sqlite3.Connection, source_id: str, marker: dict[str, object]) -> bool:
    row = cast(
        tuple[object, ...] | None,
        connection.execute(
            "SELECT source_type,lifecycle,block_reason,quarantine_disposition,terminal_reason,terminal_time,retention_deadline FROM capture_source WHERE source_id=?",
            (source_id,),
        ).fetchone(),
    )
    if row is None or tuple(row) != (
        "quarantine",
        "blocked",
        "framing_unresolved",
        "unprocessable",
        "salvage publication confirmed",
        marker["terminal_time"],
        marker["deadline"],
    ):
        return False
    try:
        return (
            _custody_is_clear(connection, source_id)
            and _identity_hash(connection, source_id) == marker["identity_sha256"]
        )
    except IncompleteSalvageProofError, StateDBError, ValueError:
        return False


def _checkpoint_valid(
    connection: sqlite3.Connection, source_id: str, pages: list[dict[str, object]], progress: dict[str, object]
) -> bool:
    index = cast(int, progress["page"])
    if index == len(pages):
        return (
            progress["count"] == 0
            and progress["sha256"] == _row_hash([])
            and all(connection.execute(sql, (source_id,)).fetchone() is None for sql in _SCAN_QUERIES.values())
        )
    page = pages[index]
    table = cast(str, page["table"])
    previous_by_table = {cast(str, previous["table"]): previous for previous in pages[:index]}
    for prior_table, previous in previous_by_table.items():
        if prior_table == table:
            if _page_rows(connection, source_id, prior_table, cast(list[object], previous["last"])):
                return False
        elif connection.execute(_SCAN_QUERIES[prior_table], (source_id,)).fetchone() is not None:
            return False
    if progress["count"] == page["count"] and progress["sha256"] != page["sha256"]:
        return False
    rows = _page_rows(connection, source_id, table, cast(list[object], page["last"]))
    return len(rows) == progress["count"] and _row_hash(rows) == progress["sha256"]


def terminal_authorization_valid(connection: sqlite3.Connection, source_id: str) -> bool:
    """Check frozen custody and its bounded cleanup progress without checking wall time."""
    if not connection.in_transaction:
        raise StateDBError("salvage retention requires a stable transaction")
    state = StateTransaction(connection)
    marker = state.get(StateKind.SALVAGE_SOURCE_TERMINAL, source_id)
    progress = state.get(StateKind.SALVAGE_SOURCE_TERMINAL, f"progress:{source_id}")
    plan = state.get(StateKind.SALVAGE_SOURCE_TERMINAL, f"plan:{source_id}")
    if marker is None or progress is None or not _marker_valid(marker):
        return False
    if not _source_matches_marker(connection, source_id, marker):
        return False
    if progress == {"version": 1, "complete": True}:
        return (
            plan is None
            and connection.execute(
                "SELECT 1 FROM state WHERE kind=? AND id LIKE ? LIMIT 1",
                (StateKind.CAPTURE_PHYSICAL_RECEIPT.value, f"part:{source_id}:%"),
            ).fetchone()
            is None
            and all(connection.execute(sql, (source_id,)).fetchone() is None for sql in _SCAN_QUERIES.values())
        )
    if plan is None or not _plan_valid(marker, plan, progress):
        return False
    return _checkpoint_valid(connection, source_id, cast(list[dict[str, object]], plan["pages"]), progress)


def expire_salvage_payload(connection: sqlite3.Connection, source_id: str, now_ns: int, limit: int) -> int:
    """Delete one authorized page fragment and persist its remaining keys atomically."""
    if limit <= 0:
        raise ValueError("salvage retention limit must be positive")
    if not terminal_authorization_valid(connection, source_id):
        return 0
    state = StateTransaction(connection)
    marker = state.get(StateKind.SALVAGE_SOURCE_TERMINAL, source_id)
    progress = state.get(StateKind.SALVAGE_SOURCE_TERMINAL, f"progress:{source_id}")
    if marker is None or progress is None:
        raise StateDBError("salvage retention marker disappeared")
    if now_ns < int(cast(str, marker["deadline"])):
        return 0
    plan = state.get(StateKind.SALVAGE_SOURCE_TERMINAL, f"plan:{source_id}")
    if plan is None:
        return 0
    pages = cast(list[dict[str, object]], plan["pages"])
    index = cast(int, progress["page"])
    if index == len(pages):
        return _expire_physical_receipts(connection, state, source_id, progress, limit)
    page = pages[index]
    table = cast(str, page["table"])
    rows = _page_rows(connection, source_id, table, cast(list[object], page["last"]))
    count = min(limit, len(rows))
    connection.execute(_DELETE_QUERIES[table], (source_id, source_id, count))
    remaining = rows[count:]
    if remaining:
        progress = cast(
            dict[str, object],
            {
                "version": 1,
                "page": index,
                "count": len(remaining),
                "sha256": _row_hash(remaining),
                "parts_started": False,
            },
        )
    else:
        index += 1
        following: dict[str, object] = pages[index] if index < len(pages) else {"count": 0, "sha256": _row_hash([])}
        progress = cast(
            dict[str, object],
            {
                "version": 1,
                "page": index,
                "count": following["count"],
                "sha256": following["sha256"],
                "parts_started": False,
            },
        )
    state.put(StateKind.SALVAGE_SOURCE_TERMINAL, f"progress:{source_id}", progress)
    return count


def _expire_physical_receipts(
    connection: sqlite3.Connection, state: StateTransaction, source_id: str, progress: dict[str, object], limit: int
) -> int:
    deleted = connection.execute(
        "DELETE FROM state WHERE kind=? AND id IN (SELECT id FROM state WHERE kind=? AND id LIKE ? ORDER BY id LIMIT ?)",
        (
            StateKind.CAPTURE_PHYSICAL_RECEIPT.value,
            StateKind.CAPTURE_PHYSICAL_RECEIPT.value,
            f"part:{source_id}:%",
            limit,
        ),
    ).rowcount
    remains = cast(
        tuple[int] | None,
        connection.execute(
            "SELECT 1 FROM state WHERE kind=? AND id LIKE ? LIMIT 1",
            (StateKind.CAPTURE_PHYSICAL_RECEIPT.value, f"part:{source_id}:%"),
        ).fetchone(),
    )
    if remains is None:
        state.delete(StateKind.SALVAGE_SOURCE_TERMINAL, f"plan:{source_id}")
        state.put(StateKind.SALVAGE_SOURCE_TERMINAL, f"progress:{source_id}", {"version": 1, "complete": True})
    else:
        state.put(StateKind.SALVAGE_SOURCE_TERMINAL, f"progress:{source_id}", {**progress, "parts_started": True})
    return deleted

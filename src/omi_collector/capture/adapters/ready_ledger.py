"""Read, validate, and project durable READY ledger and contract state."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from hashlib import sha256
from itertools import pairwise
from typing import TypeGuard, cast

from omi_collector.json_type_guards import is_dict as _is_dict
from omi_collector.json_type_guards import is_list as _is_list
from omi_collector.json_type_guards import is_mapping as _is_mapping

from ..domain.physical_publication import validate_physical_descriptor
from ..domain.public_audio_v2 import FrozenPublicTime, FrozenRecordProjection, Quality, project_public_timeline
from ..domain.publication_contract import ContractMode
from .collector_state_db import StateDB, StateDBError, StateKind, raise_if_sqlite_storage_fault
from .internal_audio_store import AUDIO_RECORD_SIZE


class ReadyBundleError(RuntimeError):
    """A draft cannot be safely finalized into a ready bundle."""


@dataclass(frozen=True, slots=True)
class PublicationContractState:
    """The durable producer contract and next order reservation."""

    mode: ContractMode
    next_public_order: int


@dataclass(frozen=True, slots=True)
class BundleFacts:
    start_sequence: int
    next_sequence: int
    record_count: int
    raw_sha256: str
    gaps: tuple[tuple[int, int], ...] = ()


SourceLineage = tuple[int, int, str]


@dataclass(frozen=True, slots=True)
class V2Frontier:
    sequence: int
    time: FrozenPublicTime
    pending_overflow_size: int | None
    physical_marker: str | None = None


PUBLICATION_CONTRACT_ID = "current"
UINT64_MAX = 2**64 - 1
_SHA256_HEX_LENGTH = 64
_GAP_ENDPOINT_COUNT = 2
_LEDGER_ENTRY_FIELDS = frozenset({"records_sha256", "state", "start_sequence", "next_sequence", "draft_raw_sha256"})
_V2_LEDGER_FIELDS = _LEDGER_ENTRY_FIELDS | frozenset(
    {
        "format",
        "order",
        "audio_sha256",
        "audio_bytes",
        "manifest_sha256",
        "manifest_bytes",
        "packet_count",
        "sources",
    }
)
_V2_BYTE_SPAN_FIELDS = frozenset(
    {
        "format",
        "state",
        "order",
        "audio_sha256",
        "audio_bytes",
        "manifest_sha256",
        "manifest_bytes",
        "packet_count",
        "records_sha256",
        "lineage_kind",
        "source_id",
        "source_sha256",
        "source_bytes",
        "spans",
        "seams",
        "record_count",
    }
)
_V2_SALVAGE_FIELDS = frozenset(
    {
        "format",
        "state",
        "order",
        "audio_sha256",
        "audio_bytes",
        "manifest_sha256",
        "manifest_bytes",
        "packet_count",
        "records_sha256",
        "lineage_kind",
        "record_count",
    }
)
_PUBLICATION_DATE_FIELDS = frozenset({"formed_on_utc", "recorded_on_utc_min", "recorded_on_utc_max"})
_LEDGER_SOURCE_FIELDS = frozenset({"start_sequence", "next_sequence", "raw_sha256"})
_MAX_OPUS_PACKET_BYTES = 160


def sql_all(cursor: sqlite3.Cursor) -> tuple[tuple[object, ...], ...]:
    """Fetch all rows from a SQLite cursor as tuples and close it."""
    try:
        rows = cast(list[tuple[object, ...] | sqlite3.Row], cursor.fetchall())
        return tuple(tuple(row) for row in rows)
    finally:
        cursor.close()


def canonical_json(value: object) -> bytes:
    """Serialize a JSON-compatible object deterministically without whitespace."""
    return json.dumps(value, separators=(",", ":"), sort_keys=True, allow_nan=False).encode()


def publication_contract_state(state_db: StateDB) -> PublicationContractState:
    """Read and strictly validate the single durable publication contract."""

    payload = state_db.get(StateKind.PUBLICATION_CONTRACT, PUBLICATION_CONTRACT_ID)
    return parse_publication_contract(payload)


def parse_publication_contract(payload: dict[str, object] | None) -> PublicationContractState:
    """Validate and decode a publication contract payload."""
    if payload is None or set(payload) != {"version", "mode", "next_public_order"} or payload["version"] != 1:
        raise ReadyBundleError("publication contract state is invalid")
    try:
        mode = ContractMode(cast(str, payload["mode"]))
    except (TypeError, ValueError) as error:
        raise ReadyBundleError("publication contract mode is invalid") from error
    order = payload["next_public_order"]
    if type(order) is not int or not 0 <= order <= UINT64_MAX:
        raise ReadyBundleError("publication order state is invalid")
    return PublicationContractState(mode, order)


def publication_contract_payload(contract: PublicationContractState) -> dict[str, object]:
    """Encode a publication contract state into its JSON-serializable payload."""
    return {"version": 1, "mode": contract.mode.value, "next_public_order": contract.next_public_order}


def _nonnegative_int(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ReadyBundleError("ready metadata integer is invalid")
    return value


def ledger_entry(
    records_sha256: str,
    state: str,
    source: BundleFacts,
    lineage: tuple[SourceLineage, ...] | None = None,
) -> dict[str, object]:
    """Build a READY ledger entry mapping from bundle facts and optional lineage."""
    return {
        "records_sha256": records_sha256,
        "state": state,
        "start_sequence": source.start_sequence,
        "next_sequence": source.next_sequence,
        "draft_raw_sha256": source.raw_sha256,
        **({"gaps": [list(gap) for gap in source.gaps]} if source.gaps else {}),
        **(
            {
                "sources": [
                    {"start_sequence": start, "next_sequence": end, "raw_sha256": raw_sha256}
                    for start, end, raw_sha256 in lineage
                ]
            }
            if lineage is not None
            else {}
        ),
    }


def valid_publication_dates(entry: Mapping[str, object] | Mapping[object, object]) -> bool:
    """Validate optional UTC publication date bounds on a ledger entry."""
    if not _PUBLICATION_DATE_FIELDS.intersection(entry):
        return True
    if not _PUBLICATION_DATE_FIELDS.issubset(entry):
        return False
    formed, lower, upper = (entry[field] for field in ("formed_on_utc", "recorded_on_utc_min", "recorded_on_utc_max"))
    if not _canonical_utc_date(formed):
        return False
    if lower is None or upper is None:
        return lower is None and upper is None
    return _canonical_utc_date(lower) and _canonical_utc_date(upper) and cast(str, lower) <= cast(str, upper)


def _canonical_utc_date(value: object) -> bool:
    if not isinstance(value, str):
        return False
    try:
        return date.fromisoformat(value).isoformat() == value
    except ValueError:
        return False


def entry_next_sequence(entry: object) -> int:
    """Return the validated next sequence number for a ledger entry."""
    if not _is_dict(entry):
        raise ReadyBundleError("ready publication ledger is invalid")
    return _nonnegative_int(entry["next_sequence"])


def entry_count(entry: object) -> int:
    """Return the record count covered by a ledger entry."""
    if not _is_dict(entry):
        raise ReadyBundleError("ready publication ledger is invalid")
    if entry.get("lineage_kind") in {"physical_byte_span", "salvage_only"}:
        return _nonnegative_int(entry["record_count"])
    return (
        entry_next_sequence(entry)
        - _nonnegative_int(entry["start_sequence"])
        - sum(end - start for start, end in _entry_gaps(entry))
    )


def read_ledger(state_db: StateDB) -> dict[str, object]:
    """Read and validate the complete READY publication ledger from state DB."""
    try:
        rows = state_db.list(StateKind.READY_PUBLICATION)
    except (OSError, ValueError, StateDBError) as error:
        raise_if_sqlite_storage_fault(error)
        raise ReadyBundleError("ready publication ledger is unreadable") from error
    bundles: dict[str, object] = {}
    frontier = 0
    for item_id, entry in rows:
        if item_id == "frontier":
            if set(entry) != {"value"}:
                raise ReadyBundleError("ready publication ledger is invalid")
            value = entry["value"]
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ReadyBundleError("ready publication ledger is invalid")
            frontier = value
            continue
        bundles[item_id] = entry
    _validate_ledger_values(bundles, frontier)
    validate_ledger_entries(bundles)
    return {"bundles": bundles, "frontier": frontier}


def read_ready_ledger(connection: sqlite3.Connection, artifact_id: str) -> dict[str, object] | None:
    """Return a validated ledger entry, or None when no such artifact exists."""
    row = cast(
        tuple[str] | None,
        connection.execute(
            "SELECT payload FROM state WHERE kind=? AND id=?", (StateKind.READY_PUBLICATION.value, artifact_id)
        ).fetchone(),
    )
    if row is None:
        return None
    value = cast(object, json.loads(row[0]))
    if not isinstance(value, dict) or not valid_ledger_entry(artifact_id, cast(dict[str, object], value)):
        raise ValueError("ready publication ledger is invalid")
    return cast(dict[str, object], value)


def migration_ledger(connection: sqlite3.Connection) -> dict[str, object]:
    """Read and validate the READY publication ledger directly from a SQLite connection."""
    bundles: dict[str, object] = {}
    frontier = 0
    rows = sql_all(
        connection.execute(
            "SELECT id,payload FROM state WHERE kind=? ORDER BY id", (StateKind.READY_PUBLICATION.value,)
        )
    )
    try:
        for item_id, payload in rows:
            if not isinstance(item_id, str) or not isinstance(payload, str):
                raise ValueError("ledger row type")
            value = cast(object, json.loads(payload))
            if item_id == "frontier":
                if not _is_dict(value) or set(value) != {"value"}:
                    raise ValueError("frontier")
                frontier = value["value"]
            else:
                bundles[item_id] = value
        _validate_ledger_values(bundles, frontier)
        validate_ledger_entries(bundles)
    except (json.JSONDecodeError, ValueError, TypeError) as error:
        raise ReadyBundleError("v2 ready publication ledger is invalid") from error
    return {"bundles": bundles, "frontier": frontier}


def _validate_ledger_values(bundles: object, frontier: object) -> None:
    if not _is_dict(bundles):
        raise ReadyBundleError("ready publication ledger is invalid")
    if isinstance(frontier, bool) or not isinstance(frontier, int) or frontier < 0:
        raise ReadyBundleError("ready publication ledger is invalid")


def validate_ledger_entries(bundles: Mapping[str, object]) -> None:
    """Validate every entry in the READY ledger and verify non-overlapping physical spans."""
    for item_id, entry in bundles.items():
        if not valid_ledger_entry(item_id, entry):
            raise ReadyBundleError("ready publication ledger is invalid")
    _require_unique_physical_spans(bundles)


def _require_unique_physical_spans(bundles: Mapping[str, object]) -> None:
    sources: dict[str, tuple[str, int, list[tuple[int, int]]]] = {}
    for entry in bundles.values():
        if not _is_dict(entry) or entry.get("lineage_kind") != "physical_byte_span":
            continue
        source = cast(str, entry["source_id"])
        digest = cast(str, entry["source_sha256"])
        source_bytes = cast(int, entry["source_bytes"])
        existing_digest, existing_size, intervals = sources.setdefault(source, (digest, source_bytes, []))
        if (existing_digest, existing_size) != (digest, source_bytes):
            raise ReadyBundleError("physical byte-span source identity conflicts")
        for span in cast(list[dict[str, object]], entry["spans"]):
            intervals.append((cast(int, span["byte_start"]), cast(int, span["byte_end"])))
        for seam in cast(list[dict[str, object]], entry["seams"]):
            start = cast(int, seam["byte_start"])
            prefix = cast(int, seam["decoded_prefix_bytes"])
            if prefix:
                intervals.append((start, start + prefix))
    for _, _, intervals in sources.values():
        ordered = sorted(intervals)
        if any(right[0] < left[1] for left, right in pairwise(ordered)):
            raise ReadyBundleError("physical byte-span publication overlaps existing custody")


def valid_ledger_entry(artifact_id: object, entry: object) -> bool:
    """Return True when a single READY ledger entry has a valid schema and invariants."""
    if not isinstance(artifact_id, str) or not _is_dict(entry):
        return False
    if not is_sha256(artifact_id) or not is_sha256(entry.get("records_sha256")):
        return False
    start, end = entry.get("start_sequence"), entry.get("next_sequence")
    if entry.get("format") == "omi-audio-v2":
        return _valid_v2_ledger_entry(artifact_id, entry, start, end)
    optional = set(entry) - _LEDGER_ENTRY_FIELDS
    digest = entry.get("draft_raw_sha256")
    if (
        not (optional - _PUBLICATION_DATE_FIELDS <= {"gaps", "sources"})
        or bool(optional & _PUBLICATION_DATE_FIELDS) != _PUBLICATION_DATE_FIELDS.issubset(entry)
        or entry.get("state") != "retired"
        or not _valid_range(start, end)
        or not is_sha256(digest)
    ):
        return False
    start_seq, end_seq = cast(int, start), cast(int, end)
    gaps = _parse_ledger_gaps(entry, start_seq, end_seq)
    if gaps is None or not valid_publication_dates(entry):
        return False
    facts = BundleFacts(start_seq, end_seq, end_seq - start_seq - sum(b - a for a, b in gaps), digest, gaps)
    return artifact_id == bundle_id(facts) and (
        "sources" not in entry or _parse_sources(entry["sources"], facts) is not None
    )


def _valid_v2_ledger_entry(
    _artifact_id: str, entry: Mapping[str, object] | Mapping[object, object], start: object, end: object
) -> bool:
    if entry.get("lineage_kind") == "physical_byte_span":
        return _valid_v2_byte_span_entry(entry)
    receipts = entry.get("salvage_receipts")
    optional: set[str] = {"salvage_receipts"} if receipts is not None else set()
    if entry.get("lineage_kind") == "salvage_only":
        return (
            receipts is not None
            and _valid_salvage_receipts(receipts)
            and set(entry) == _V2_SALVAGE_FIELDS | optional
            and entry.get("state") in {"ready", "retired"}
            and all(is_sha256(entry.get(name)) for name in ("records_sha256", "audio_sha256", "manifest_sha256"))
            and type(entry.get("order")) is int
            and 0 <= cast(int, entry["order"]) <= UINT64_MAX
            and all(
                type(entry.get(name)) is int and cast(int, entry[name]) > 0
                for name in ("record_count", "packet_count", "audio_bytes", "manifest_bytes")
            )
        )
    valid = all(
        (
            receipts is None or _valid_salvage_receipts(receipts),
            set(entry) == _V2_LEDGER_FIELDS | ({"gaps"} if "gaps" in entry else set()) | optional,
            entry.get("state") in {"ready", "retired"},
            _valid_range(start, end),
            type(entry.get("order")) is int,
            type(entry.get("packet_count")) is int,
            type(entry.get("audio_bytes")) is int,
            type(entry.get("manifest_bytes")) is int,
            is_sha256(entry.get("audio_sha256")),
            is_sha256(entry.get("manifest_sha256")),
        )
    )
    if not valid:
        return False
    if not all(
        (
            0 <= cast(int, entry["order"]) <= UINT64_MAX,
            cast(int, entry["packet_count"]) > 0,
            cast(int, entry["audio_bytes"]) > 0,
            cast(int, entry["manifest_bytes"]) > 0,
        )
    ):
        return False
    start_seq, end_seq = cast(int, start), cast(int, end)
    gaps = _parse_ledger_gaps(entry, start_seq, end_seq)
    digest = entry.get("draft_raw_sha256")
    if gaps is None or not isinstance(digest, str):
        return False
    facts = BundleFacts(
        start_seq, end_seq, end_seq - start_seq - sum(right - left for left, right in gaps), digest, gaps
    )
    return _parse_sources(entry.get("sources"), facts) is not None


def _valid_salvage_receipts(value: object) -> bool:
    if not _is_dict(value) or set(value) != {"version", "descriptor_sha256", "receipts"}:
        return False
    receipts = value["receipts"]
    if type(value["version"]) is not int or value["version"] != 1 or not is_sha256(value["descriptor_sha256"]):
        return False
    if not _is_dict(receipts) or not receipts:
        return False
    return all(_valid_salvage_receipt_entry(key, digest) for key, digest in receipts.items())


def _valid_salvage_receipt_entry(key: object, digest: object) -> bool:
    if not isinstance(key, str):
        return False
    source, separator, generation = key.partition(":")
    return (
        is_sha256(digest)
        and len(source) == _SHA256_HEX_LENGTH // 2
        and all(char in "0123456789abcdef" for char in source)
        and bool(separator)
        and generation.isascii()
        and generation.isdecimal()
        and str(int(generation)) == generation
    )


def salvage_receipt_bound(entry: dict[str, object], key: str, receipt: dict[str, object]) -> bool:
    """Verify a publication receipt remains bound to its immutable READY ledger."""
    binding = entry.get("salvage_receipts")
    if not _valid_salvage_receipts(binding):
        return False
    document = cast(dict[str, object], binding)
    receipts = cast(dict[str, object], document["receipts"])
    return (
        document["descriptor_sha256"] == receipt.get("descriptor_sha256")
        and receipts.get(key) == sha256(canonical_json(receipt)).hexdigest()
    )


def _valid_v2_byte_span_entry(entry: Mapping[str, object] | Mapping[object, object]) -> bool:
    source_id = entry.get("source_id")
    return (
        all(
            (
                set(entry) == _V2_BYTE_SPAN_FIELDS,
                entry.get("state") in ("ready", "retired"),
                all(
                    is_sha256(entry.get(name))
                    for name in ("records_sha256", "audio_sha256", "manifest_sha256", "source_sha256")
                ),
                all(
                    type(entry.get(name)) is int and cast(int, entry[name]) > 0
                    for name in ("record_count", "packet_count", "audio_bytes", "manifest_bytes", "source_bytes")
                ),
                type(entry.get("order")) is int and 0 <= cast(int, entry["order"]) <= UINT64_MAX,
                isinstance(source_id, str)
                and len(source_id) == _SHA256_HEX_LENGTH // 2
                and all(char in "0123456789abcdef" for char in source_id),
            )
        )
        and _valid_v2_byte_spans(entry)
        and _valid_v2_byte_seams(entry)
    )


def _valid_v2_byte_seams(entry: Mapping[str, object] | Mapping[object, object]) -> bool:
    seams = entry.get("seams")
    if not _is_list(seams):
        return False
    total_packets = 0
    for seam in seams:
        if not _is_dict(seam) or set(seam) != {
            "byte_start",
            "byte_end",
            "sha256",
            "status",
            "decoded_prefix_bytes",
            "decoded_packet_count",
            "decoded_packets_sha256",
        }:
            return False
        start, end = seam["byte_start"], seam["byte_end"]
        prefix, packets = seam["decoded_prefix_bytes"], seam["decoded_packet_count"]
        if type(start) is not int or type(end) is not int or not 0 <= start < end <= cast(int, entry["source_bytes"]):
            return False
        if type(prefix) is not int or not 0 <= prefix <= end - start or type(packets) is not int or packets < 0:
            return False
        if (
            bool(prefix) != bool(packets)
            or seam["status"] != "unresolved"
            or not is_sha256(seam["sha256"])
            or not is_sha256(seam["decoded_packets_sha256"])
        ):
            return False
        total_packets += packets
    return total_packets <= cast(int, entry["packet_count"])


def _valid_v2_byte_spans(entry: Mapping[str, object] | Mapping[object, object]) -> bool:
    spans = entry.get("spans")
    if not _is_list(spans) or not spans:
        return False
    cursor = 0
    total = 0
    for span in spans:
        if not _is_dict(span) or set(span) != {"byte_start", "byte_end", "sha256"}:
            return False
        start, end = span["byte_start"], span["byte_end"]
        if (
            type(start) is not int
            or type(end) is not int
            or not cursor <= start < end <= cast(int, entry["source_bytes"])
        ):
            return False
        if (end - start) % AUDIO_RECORD_SIZE or not is_sha256(span["sha256"]):
            return False
        total += end - start
        cursor = end
    return total == cast(int, entry["record_count"]) * AUDIO_RECORD_SIZE


def _parse_ledger_gaps(
    entry: Mapping[str, object] | Mapping[object, object], start: int, end: int
) -> tuple[tuple[int, int], ...] | None:
    if "gaps" not in entry:
        return ()
    value = entry["gaps"]
    if not _is_list(value) or not value:
        return None
    gaps: list[tuple[int, int]] = []
    cursor = start
    for item in value:
        if not _is_list(item) or len(item) != _GAP_ENDPOINT_COUNT:
            return None
        left, right = item
        if not _valid_range(left, right):
            return None
        left_seq, right_seq = cast(int, left), cast(int, right)
        if left_seq <= cursor or right_seq >= end:
            return None
        gaps.append((left_seq, right_seq))
        cursor = right_seq
    return tuple(gaps)


def source_lineage(entry: Mapping[str, object]) -> tuple[SourceLineage, ...]:
    """Read and strictly validate source slices from a ready ledger entry."""
    if "sources" not in entry:
        return ()
    start, end, digest = entry.get("start_sequence"), entry.get("next_sequence"), entry.get("draft_raw_sha256")
    if not _valid_range(start, end) or not is_sha256(digest):
        raise ReadyBundleError("ready publication ledger source lineage is invalid")
    start_seq, end_seq = cast(int, start), cast(int, end)
    gaps = _parse_ledger_gaps(entry, start_seq, end_seq)
    if gaps is None:
        raise ReadyBundleError("ready publication ledger source lineage is invalid")
    facts = BundleFacts(start_seq, end_seq, end_seq - start_seq - sum(b - a for a, b in gaps), digest, gaps)
    lineage = _parse_sources(entry["sources"], facts)
    if lineage is None:
        raise ReadyBundleError("ready publication ledger source lineage is invalid")
    return lineage


def _parse_sources(value: object, facts: BundleFacts) -> tuple[SourceLineage, ...] | None:
    if not _is_list(value) or not value:
        return None
    sources: list[SourceLineage] = []
    previous_end: int | None = None
    for item in value:
        if not _is_dict(item) or set(item) != _LEDGER_SOURCE_FIELDS:
            return None
        start, end, digest = item.get("start_sequence"), item.get("next_sequence"), item.get("raw_sha256")
        if not _valid_range(start, end) or not is_sha256(digest):
            return None
        start_seq, end_seq = cast(int, start), cast(int, end)
        if previous_end is not None and start_seq < previous_end:
            return None
        sources.append((start_seq, end_seq, digest))
        previous_end = end_seq
    if not _sources_cover_runs(tuple(sources), facts):
        return None
    return tuple(sources)


def _sources_cover_runs(sources: tuple[SourceLineage, ...], facts: BundleFacts) -> bool:
    runs = physical_runs(facts)
    run_index = 0
    cursor = runs[0][0]
    for start, end, _ in sources:
        while run_index < len(runs) and cursor == runs[run_index][1]:
            run_index += 1
            if run_index < len(runs):
                cursor = runs[run_index][0]
        if run_index == len(runs) or start != cursor or end > runs[run_index][1]:
            return False
        cursor = end
    return run_index == len(runs) - 1 and cursor == runs[-1][1]


def _entry_gaps(entry: Mapping[str, object] | Mapping[object, object]) -> tuple[tuple[int, int], ...]:
    start, end = entry["start_sequence"], entry["next_sequence"]
    if isinstance(start, bool) or not isinstance(start, int) or isinstance(end, bool) or not isinstance(end, int):
        raise ReadyBundleError("ready publication ledger is invalid")
    gaps = _parse_ledger_gaps(entry, start, end)
    if gaps is None:
        raise ReadyBundleError("ready publication ledger is invalid")
    return gaps


def entry_facts(entry: Mapping[str, object]) -> BundleFacts:
    """Extract sequence range, record count, raw digest, and gaps from a ledger entry."""
    start, end, digest = entry["start_sequence"], entry["next_sequence"], entry["draft_raw_sha256"]
    if (
        isinstance(start, bool)
        or not isinstance(start, int)
        or isinstance(end, bool)
        or not isinstance(end, int)
        or not isinstance(digest, str)
    ):
        raise ReadyBundleError("ready publication ledger is invalid")
    gaps = _entry_gaps(entry)
    return BundleFacts(start, end, end - start - sum(b - a for a, b in gaps), digest, gaps)


def is_sha256(value: object) -> TypeGuard[str]:
    """Return True when value is a 64-character lowercase hex SHA-256 string."""
    return (
        isinstance(value, str)
        and len(value) == _SHA256_HEX_LENGTH
        and all(char in "0123456789abcdef" for char in value)
    )


def _valid_range(start: object, next_sequence: object) -> bool:
    return (
        not isinstance(start, bool)
        and isinstance(start, int)
        and start >= 0
        and not isinstance(next_sequence, bool)
        and isinstance(next_sequence, int)
        and next_sequence > start
    )


def physical_runs(facts: BundleFacts) -> tuple[tuple[int, int], ...]:
    """Split a bundle's sequence range around its declared gaps into contiguous runs."""
    runs: list[tuple[int, int]] = []
    cursor = facts.start_sequence
    for start, end in facts.gaps:
        runs.append((cursor, start))
        cursor = end
    runs.append((cursor, facts.next_sequence))
    return tuple(runs)


def bundle_id(facts: BundleFacts) -> str:
    """Derive the deterministic bundle identifier from bundle facts."""
    identity = (
        f"{facts.start_sequence}:{facts.next_sequence}:{facts.raw_sha256}"
        + "".join(f":{start}-{end}" for start, end in facts.gaps)
    ).encode()
    return sha256(identity).hexdigest()


def v2_config_sha256() -> str:
    """Return the canonical SHA-256 digest of the immutable omi-audio-v2 Ogg/Opus config."""
    return sha256(
        canonical_json(
            {
                "format": "omi-audio-v2",
                "packets_per_page": 50,
                "samples_per_packet": 960,
                "channels": 1,
                "pre_skip": 0,
                "input_sample_rate": 16_000,
                "output_gain": 0,
                "mapping_family": 0,
                "stream_serial": 0,
                "vendor": "",
                "comments": [],
            }
        )
    ).hexdigest()


def v2_frontier_from_payload(
    payload: Mapping[str, object] | Mapping[object, object], *, allow_physical_marker: bool = False
) -> V2Frontier:
    """Parse and strictly validate a durable v2 publication frontier payload."""
    fields = {"version", "sequence", "time", "pending_overflow_size"}
    if allow_physical_marker and "physical_marker" in payload:
        fields.add("physical_marker")
    if set(payload) != fields or payload["version"] != 1:
        raise ReadyBundleError("v2 publication frontier is invalid")
    sequence = payload["sequence"]
    time_value = payload["time"]
    pending = payload["pending_overflow_size"]
    valid_time = _is_mapping(time_value) and set(time_value) == {
        "quality",
        "seconds",
        "utc_uncertainty_seconds",
        "causal_membership",
        "comparable_to_previous",
    }
    valid_pending = pending is None or (type(pending) is int and 1 <= pending <= _MAX_OPUS_PACKET_BYTES)
    if type(sequence) is not int or not 0 <= sequence <= UINT64_MAX or not valid_time or not valid_pending:
        raise ReadyBundleError("v2 publication frontier is invalid")
    time_mapping = cast(Mapping[str, object], time_value)
    try:
        time = FrozenPublicTime(
            cast(Quality, time_mapping["quality"]),
            cast(int, time_mapping["seconds"]),
            cast(float | None, time_mapping["utc_uncertainty_seconds"]),
            cast(str, time_mapping["causal_membership"]),
            cast(bool, time_mapping["comparable_to_previous"]),
        )
        project_public_timeline((FrozenRecordProjection(1, time),))
    except (TypeError, ValueError) as error:
        raise ReadyBundleError("v2 publication frontier is invalid") from error
    marker = payload.get("physical_marker")
    if marker is not None and not is_sha256(marker):
        raise ReadyBundleError("v2 publication physical marker is invalid")
    return V2Frontier(sequence, time, cast(int | None, pending), cast(str | None, marker))


def v2_byte_span_projection(descriptor: bytes, entry: Mapping[str, object]) -> str:
    """Validate a physical byte-span descriptor against its ledger entry and return projection SHA-256."""
    try:
        value = cast(object, json.loads(descriptor))
        validated = validate_physical_descriptor(value)
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError) as error:
        raise ReadyBundleError("physical byte-span descriptor is invalid") from error
    if canonical_json(validated) != descriptor or any(
        validated[key] != entry[key]
        for key in ("source_id", "source_sha256", "source_bytes", "spans", "seams", "record_count")
    ):
        raise ReadyBundleError("physical byte-span descriptor conflicts with its ledger")
    return cast(str, validated["record_projection_sha256"])

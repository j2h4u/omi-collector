"""Typed source admission, historical frontier calculation, overlap proof, and packet summary cache."""

from __future__ import annotations

import hmac
import json
import sqlite3
from bisect import bisect_right
from collections.abc import Iterator
from contextlib import closing
from dataclasses import dataclass, replace
from enum import StrEnum
from hashlib import sha256
from itertools import pairwise
from typing import NoReturn, Protocol, TypeGuard, cast

from omi_collector.json_type_guards import is_dict as _is_dict
from omi_collector.json_type_guards import is_tuple as _is_tuple

from ...config import ReadyConfig
from ..application.storage_fault import TransientInternalAudioStorageError
from ..domain.clock_state import ClockState
from ..domain.coverage_decision import CoverageDecisionError, decide_coverage
from ..domain.internal_audio_machine import QUARANTINE_CUSTODY_HOLD_REASONS
from ..domain.opus_duration import inspect_20ms_record
from ..domain.replay_proof import ProofPage, normalize_record, record_sha256, validate_proof_page
from . import ordered_payloads
from .collector_state_db import (
    StateDB,
    StateDBError,
    StateKind,
    raise_if_sqlite_corrupt,
    raise_if_sqlite_storage_fault,
)
from .confirmed_loss import ConfirmedLossError
from .framing_incidents import active_framing_frontier
from .historical_reconciliation import historical_decision as read_historical_decision
from .historical_reconciliation import historical_loss_end
from .internal_audio_store import (
    CaptureRecord,
    CaptureSource,
    InternalAudioStore,
    InternalAudioStoreError,
    decode_uint64,
    encode_uint64,
)
from .ordered_boundary import ordered_physical_boundary
from .ordered_custody_queries import empty_custody_is_proven, historical_rows, ordered_ledger, published_markers
from .ordered_full_replay import completed_ordered_replays
from .ordered_payloads import latest_numbered_predecessor, ordered_physical_predecessor, published_ordered_sources
from .ordered_retirement import ordered_successor
from .physical_continuation import PhysicalContinuation, completed_physical_originals, find_physical_continuation
from .ready_custody import (
    ReadyBundleResult,
    ReadyCustodyCache,
    ReadyDurabilityFatalError,
    ReadySource,
    ReplayProof,
    TypedReadyCustody,
)
from .ready_ledger import (
    ReadyBundleError,
    V2Frontier,
    entry_facts,
    is_sha256,
    physical_runs,
    source_lineage,
    v2_frontier_from_payload,
)
from .ready_ledger import sql_all as _sql_all
from .ready_storage import TYPED_PAGE_MAX as _TYPED_PAGE_MAX
from .ready_storage import sql_one as _sql_one


class ConflictingOverlapError(ReadyBundleError):
    """Two authenticated drafts claim different bytes for one sequence."""


class TypedCustodyConflictError(ReadyBundleError):
    """Typed source custody conflicts with immutable ready history."""


class TypedAdmissionConflictError(ReadyBundleError):
    """Source admission conflicts with existing ready custody or frontier."""

    def __init__(self, source_id: str, message: str) -> None:
        super().__init__(message)
        self.source_id = source_id


class ReadyOutcomeState(StrEnum):
    WAITING = "waiting"
    BLOCKED = "blocked"
    PUBLISHED = "published"
    TRANSIENT = "transient"


@dataclass(frozen=True, slots=True)
class ReadyPublicationStats:
    """Bounded facts collected while selecting a typed publication cohort."""

    source_count: int = 0
    record_count: int = 0
    audio_packets: int = 0
    threshold_packets: int = 0
    gap_count: int = 0
    gap_records: int = 0


@dataclass(frozen=True, slots=True)
class ReadyOutcome:
    state: ReadyOutcomeState
    published: tuple[ReadyBundleResult, ...] = ()
    reason: str | None = None
    remaining_at_frontier: bool = False
    retry_after_seconds: float | None = None
    stats: ReadyPublicationStats | None = None
    custody_cache: ReadyCustodyCache | None = None


@dataclass(frozen=True, slots=True)
class PublicAudioV2Options:
    """Inputs that freeze one v2 publication attempt."""

    config: ReadyConfig
    clock_state: ClockState
    frontier: int | None = None
    drained: bool = False
    page_limit: int = 128
    custody_cache: ReadyCustodyCache | None = None


@dataclass(frozen=True, slots=True)
class ReadyOverlap:
    source: ReadySource
    sequence_range: tuple[int, int]
    ready_offset: int


class TypedPublicationSource(Protocol):
    @property
    def source(self) -> CaptureSource: ...

    def source_page(self, after_ordinal: int = -1, limit: int = 128) -> object: ...


@dataclass(frozen=True, slots=True)
class TypedPage:
    source: CaptureSource
    after_ordinal: int
    records: tuple[CaptureRecord, ...]


@dataclass(frozen=True, slots=True)
class SqlitePublicationSource:
    store: InternalAudioStore
    source_id: str

    @property
    def source(self) -> CaptureSource:
        source = self.store.get_source(self.source_id)
        if source is None:
            raise ReadyBundleError("typed publication source disappeared")
        return source

    def source_page(self, after_ordinal: int = -1, limit: int = 128) -> TypedPage:
        source = self.source
        records = self.store.read_record_page(self.source_id, after_ordinal, limit)
        if self.source != source:
            raise ReadyBundleError("typed publication source changed during page read")
        return TypedPage(source, after_ordinal, records)


@dataclass(frozen=True, slots=True)
class TypedAdmission:
    reader: TypedPublicationSource
    snapshot: CaptureSource
    admitted_lifecycle: str
    admitted_count: int
    admitted_sha256: str
    cursor: int = 0
    member_ordinal: int | None = None
    certified_prefix_count: int | None = None
    coverage_digest: str | None = None


@dataclass(frozen=True, slots=True)
class TypedSlice:
    admission: TypedAdmission
    start_ordinal: int
    record_count: int
    start_sequence: int
    next_sequence: int
    raw_sha256: str
    first_size: int
    final_overflow_size: int | None
    audio_packets: int
    continuity_breaks: tuple[int, ...]


@dataclass(frozen=True, slots=True)
class SourceCoverage:
    source_id: str
    old: tuple[object, ...]
    proposed: tuple[object, ...]


def is_nonnegative_int(value: object) -> TypeGuard[int]:
    """Return True if value is a non-negative exact int (excluding bool)."""
    return type(value) is int and value >= 0


def typed_fail_stop(audio_store: InternalAudioStore, message: str) -> NoReturn:
    """Fail-stop the audio store with a fatal error message."""
    audio_store._fail_stop(message)


def validate_typed_request(frontier: int | None, drained: bool, page_limit: int) -> None:
    """Validate page limit and frontier bounds for typed v2 publication."""
    if type(page_limit) is not int or not 0 < page_limit <= _TYPED_PAGE_MAX:
        raise ReadyBundleError("typed publication page limit is invalid")
    if frontier is not None and (type(frontier) is not int or not 0 <= frontier < 2**64):
        raise ReadyBundleError("typed publication frontier is invalid")
    if drained and frontier is None:
        raise ReadyBundleError("a drained typed publication requires its durable frontier")


def v2_frontier(state_db: StateDB) -> V2Frontier | None:
    """Read the current v2 publication frontier from durable state."""
    payload = state_db.get(StateKind.PUBLICATION_V2_FRONTIER, "current")
    if payload is None:
        return None
    return v2_frontier_from_payload(payload)


def require_slices_after_v2_frontier(slices: tuple[TypedSlice, ...], frontier: V2Frontier | None) -> None:
    """Reject any unique slice whose records precede or overlap the committed v2 frontier."""
    if frontier is not None and any(item.start_sequence <= frontier.sequence for item in slices):
        raise ReadyBundleError("unique source records precede the committed v2 frontier")


def v2_frontier_payload(frontier: V2Frontier) -> dict[str, object]:
    """Serialize a V2Frontier into its durable state payload."""
    payload: dict[str, object] = {
        "version": 1,
        "sequence": frontier.sequence,
        "time": {
            "quality": frontier.time.quality,
            "seconds": frontier.time.seconds,
            "utc_uncertainty_seconds": frontier.time.utc_uncertainty_seconds,
            "causal_membership": frontier.time.causal_membership,
            "comparable_to_previous": frontier.time.comparable_to_previous,
        },
        "pending_overflow_size": frontier.pending_overflow_size,
    }
    if frontier.physical_marker is not None:
        payload["physical_marker"] = frontier.physical_marker
    return payload


def continuous_coverage_end(start: int, limit: int, intervals: list[tuple[int, int]]) -> int:
    """Advance only through overlapping or adjacent independently numbered evidence."""
    position = start
    for lower, upper in sorted(intervals):
        if lower > position:
            break
        position = max(position, upper)
        if position >= limit:
            return limit
    return position


def bounded_historical_frontier(
    frontier: int, intervals: list[tuple[int, int]], losses: list[tuple[int, int]], boundaries: list[tuple[int, int]]
) -> int:
    """Iteratively narrow a requested frontier to the earliest uncovered historical boundary."""
    while True:
        covered = [interval for interval in intervals if interval[1] <= frontier]
        covered.extend((start, min(end, frontier)) for start, end in losses if start < frontier)
        narrowed = frontier
        for start, limit in boundaries:
            if start >= narrowed:
                continue
            reachable = continuous_coverage_end(start, limit, covered)
            if reachable < limit:
                narrowed = min(narrowed, reachable)
        if narrowed == frontier:
            return frontier
        frontier = narrowed


def historical_admission_frontier(
    state_db: StateDB, frontier: int | None, source_ids: frozenset[str] = frozenset()
) -> int | None:
    """Stop at historical unknown audio, including uncovered portions after a proven prefix."""
    if frontier is None:
        return None
    try:
        with closing(state_db.open_connection(read_only=True)) as connection, state_db.access(connection):
            connection.execute("BEGIN")
            return historical_proven_frontier(connection, frontier, source_ids)
    except (OSError, StateDBError, sqlite3.DatabaseError, ValueError, TypeError, ConfirmedLossError) as error:
        raise_if_sqlite_storage_fault(error)
        raise ReadyBundleError("historical publication frontier is unreadable") from error


def physical_requested_frontier(state_db: StateDB, repeat_end: int) -> int:
    """Bound physical continuation frontier by any active unresolved framing frontier."""
    unresolved = active_framing_frontier(state_db)
    return repeat_end if unresolved is None else min(repeat_end, unresolved)


def ordered_flush_admissions(
    state_db: StateDB, admissions: tuple[TypedAdmission, ...], threshold: int
) -> tuple[tuple[TypedAdmission, ...], int]:
    """Release only through the earliest numbered predecessor of held physical audio."""
    with closing(state_db.open_connection(read_only=True)) as connection, state_db.access(connection):
        connection.execute("BEGIN")
        boundary = ordered_payloads.next_ordered_physical_start(connection)
        if boundary is not None and any(item.snapshot.sequence_start == boundary for item in admissions):
            entries = ordered_ledger(connection)
            latest = max(
                (item for item in entries.values() if type(item.get("order")) is int),
                key=lambda item: cast(int, item["order"]),
                default=None,
            )
            return admissions, 1 if latest is not None and latest.get(
                "lineage_kind"
            ) == "physical_byte_span" else threshold
    if boundary is None:
        return admissions, threshold
    preceding = tuple(item for item in admissions if item.snapshot.sequence_start + item.admitted_count <= boundary)
    return preceding, 1 if preceding else threshold


def physical_cohort_permit(
    state_db: StateDB, sources: tuple[TypedPublicationSource, ...] | list[TypedPublicationSource]
):
    """Look up an active physical continuation permit matching any supplied source."""
    with closing(state_db.open_connection(read_only=True)) as connection, state_db.access(connection):
        connection.execute("BEGIN")
        return find_physical_continuation(connection, frozenset(source.source.source_id for source in sources))


def historical_decision(connection: sqlite3.Connection, source_id: str) -> str | None:
    """Read historical custody decision for a source, wrapping ConfirmedLossError."""
    try:
        return read_historical_decision(connection, source_id)
    except ConfirmedLossError as error:
        raise ReadyBundleError("historical loss evidence is unreadable") from error


def _completed_ordered_handoff(connection: sqlite3.Connection, frontier: V2Frontier) -> int | None:
    entries, markers = ordered_ledger(connection), published_markers(connection)
    starts: list[int] = []
    for artifact, (marker_id, marker) in markers.items():
        if artifact not in entries or not isinstance(marker.get("ordering"), dict):
            continue
        successor = ordered_successor(connection, artifact, marker_id, entries, markers)
        if successor is None or successor in markers:
            continue
        end = entries[successor].get("next_sequence")
        if type(end) is int and end <= frontier.sequence + 1:
            starts.append(ordered_physical_predecessor(connection, artifact).source_start)
    return max(starts, default=None)


def _ordered_live_boundary(
    connection: sqlite3.Connection, source_ids: frozenset[str], completed: frozenset[str]
) -> int | None:
    """Recognize a physical-to-live handoff only after earlier custody is resolved."""
    rows = _sql_all(
        connection.execute(
            "SELECT source_id,sequence_start FROM capture_source s "
            "WHERE NOT EXISTS (SELECT 1 FROM capture_historical_custody h WHERE h.source_id=s.source_id) "
            "ORDER BY sequence_start,source_id"
        )
    )
    rows = [row for row in rows if row[0] in source_ids]
    if not rows:
        return None
    source_id, raw_start = rows[0]
    start = decode_uint64(cast(bytes, raw_start))
    pending = historical_rows(connection)
    if any(
        row.source_id not in completed
        and cast(bytes, row.sequence_start) <= cast(bytes, raw_start)
        and (row.committed_count != 0 or not empty_custody_is_proven(connection, row))
        for row in pending
    ):
        return None
    row = _sql_one(
        connection.execute(
            "SELECT payload FROM state WHERE kind=? AND id='current'", (StateKind.PUBLICATION_V2_FRONTIER.value,)
        )
    )
    if row is None:
        return None
    payload = cast(object, json.loads(cast(str, row[0])))
    if not isinstance(payload, dict):
        raise ReadyBundleError("v2 publication frontier is invalid")
    frontier = v2_frontier_from_payload(cast(dict[str, object], payload))
    try:
        marker = ordered_physical_boundary(connection, str(source_id), frontier.sequence)
        if marker is None:
            return _completed_ordered_handoff(connection, frontier)
        predecessor = latest_numbered_predecessor(connection)
    except ValueError:
        return None
    return predecessor.source_start if predecessor.source_start < start else None


def _ordered_historical_boundaries(
    connection: sqlite3.Connection,
    boundaries: list[tuple[int, int]],
    source_ids: frozenset[str],
    completed: frozenset[str],
) -> list[tuple[int, int]]:
    ordered_boundary = _ordered_live_boundary(connection, source_ids, completed) if boundaries else None
    return (
        boundaries
        if ordered_boundary is None
        else [(start, end) for start, end in boundaries if start > ordered_boundary]
    )


def _verified_audio_intervals(connection: sqlite3.Connection, source_ids: frozenset[str]) -> list[tuple[int, int]]:
    rows = _sql_all(
        connection.execute(
            "SELECT source.sequence_start,leg.verified_count,source.source_id,source.lifecycle FROM capture_source source "
            "JOIN capture_read_leg leg ON leg.source_id=source.source_id "
            "WHERE source.lifecycle IN ('sealed_waiting','covered','retiring') "
            "AND leg.verified_count=source.committed_count "
            "AND leg.verified_sha256=source.committed_sha256 AND leg.done_next=source.sequence_limit "
            "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody h WHERE h.source_id=source.source_id)"
        )
    )
    intervals: list[tuple[int, int]] = []
    for start_value, count, source_id, lifecycle in rows:
        if lifecycle == "sealed_waiting" and source_id not in source_ids:
            continue
        start = decode_uint64(cast(bytes, start_value))
        if type(count) is not int:
            raise ReadyBundleError("verified custody has invalid count")
        intervals.append((start, start + count))
    return intervals


def _completed_historical_sources(connection: sqlite3.Connection) -> frozenset[str]:
    return (
        completed_physical_originals(connection)
        | published_ordered_sources(connection)
        | completed_ordered_replays(connection)
        | frozenset(
            row.source_id
            for row in historical_rows(connection)
            if row.committed_count == 0 and empty_custody_is_proven(connection, row)
        )
    )


def _collect_historical_custody_bounds(
    connection: sqlite3.Connection,
    source_ids: frozenset[str],
    completed: frozenset[str],
    permit: PhysicalContinuation | None,
    frontier: int,
) -> tuple[int, list[tuple[int, int]], list[tuple[int, int]], list[tuple[int, int]]]:
    rows = _sql_all(
        connection.execute(
            "SELECT source.source_id,source.sequence_start,source.sequence_limit,source.committed_count,"
            "source.certified_prefix_count,custody.prior_lifecycle,custody.disposition "
            "FROM capture_historical_custody custody JOIN capture_source source ON source.source_id=custody.source_id "
            "WHERE custody.disposition IN ('pending','admitted') ORDER BY source.sequence_start"
        )
    )
    intervals: list[tuple[int, int]] = []
    losses: list[tuple[int, int]] = []
    boundaries: list[tuple[int, int]] = []
    for source_id_value, start_value, limit_value, count_value, prefix_value, lifecycle, disposition in rows:
        source_id = str(source_id_value)
        start, limit = decode_uint64(cast(bytes, start_value)), decode_uint64(cast(bytes, limit_value))
        decision = historical_decision(connection, source_id)
        if source_id in completed or (permit is not None and source_id == permit.original_id):
            continue
        if decision != "legacy_custody" or (disposition == "pending" and source_id not in source_ids):
            if disposition == "pending":
                frontier = min(frontier, start)
            continue
        count = count_value if lifecycle == "sealed_waiting" else prefix_value
        if type(count) is not int:
            raise ReadyBundleError("historical custody has no certified count")
        intervals.append((start, start + count))
        loss_end = historical_loss_end(connection, source_id)
        if loss_end is not None:
            losses.append((start + count, loss_end))
            if loss_end < limit:
                boundaries.append((loss_end, limit))
    return frontier, intervals, losses, boundaries


def historical_proven_frontier(connection: sqlite3.Connection, frontier: int, source_ids: frozenset[str]) -> int:
    """Compute the maximum proven frontier given historical custody and verified intervals."""
    completed = _completed_historical_sources(connection)
    permit = find_physical_continuation(connection, source_ids)
    if permit is not None:
        frontier = min(frontier, permit.repeat_end)
    frontier, intervals, losses, boundaries = _collect_historical_custody_bounds(
        connection, source_ids, completed, permit, frontier
    )
    if boundaries:
        boundaries = _ordered_historical_boundaries(connection, boundaries, source_ids, completed)
        intervals.extend(_verified_audio_intervals(connection, source_ids))
    return bounded_historical_frontier(frontier, intervals, losses, boundaries)


def _unpublished_sources(
    sources: dict[str, tuple[TypedPublicationSource, CaptureSource]], completed: frozenset[str]
) -> dict[str, tuple[TypedPublicationSource, CaptureSource]]:
    return {key: value for key, value in sources.items() if key not in completed}


def _index_typed_sources(
    sources: tuple[TypedPublicationSource, ...] | list[TypedPublicationSource],
) -> dict[str, tuple[TypedPublicationSource, CaptureSource]]:
    supplied: dict[str, tuple[TypedPublicationSource, CaptureSource]] = {}
    for reader in sources:
        snapshot = reader.source
        if snapshot.source_id in supplied:
            raise ReadyBundleError("typed publication source is duplicated")
        supplied[snapshot.source_id] = (reader, snapshot)
    return supplied


def _admit_typed_source(
    connection: sqlite3.Connection,
    audio_store: InternalAudioStore,
    source_id: str,
    entry: tuple[TypedPublicationSource, CaptureSource],
    frontier: int | None,
) -> TypedAdmission | None:
    reader, supplied_snapshot = entry
    current = audio_store.get_source(source_id)
    if current is None or current != supplied_snapshot:
        raise ReadyBundleError("typed publication source snapshot changed")
    row = cast(
        tuple[object, ...] | None,
        _sql_one(
            connection.execute(
                "SELECT certified_prefix_count, coverage_digest, block_reason, "
                "quarantine_disposition, terminal_time, retention_deadline, "
                "EXISTS(SELECT 1 FROM capture_historical_custody h "
                "WHERE h.source_id=capture_source.source_id AND h.disposition='pending') "
                "FROM capture_source WHERE source_id=?",
                (source_id,),
            )
        ),
    )
    if row is None:
        raise ReadyBundleError("typed publication source disappeared")
    historical = bool(row[6])
    decision = (
        "legacy_custody" if historical and historical_decision(connection, source_id) == "legacy_custody" else None
    )
    held = historical and decision != "legacy_custody"
    admitted = _typed_admission(reader, current, (*row[:6], held))
    if admitted is None or not _admission_has_custody(connection, admitted, decision):
        return None
    if frontier is not None and current.sequence_start + admitted.admitted_count > frontier:
        return None
    return admitted


def typed_source_admissions(
    audio_store: InternalAudioStore,
    sources: tuple[TypedPublicationSource, ...] | list[TypedPublicationSource],
    frontier: int | None,
) -> tuple[TypedAdmission, ...]:
    """Admit verified sealed or certified blocked sources bounded by the publication frontier."""
    supplied = _index_typed_sources(sources)
    admissions: list[TypedAdmission] = []
    try:
        with (
            closing(audio_store.state_db.open_connection(read_only=True)) as connection,
            audio_store.state_db.access(connection),
        ):
            connection.execute("BEGIN")
            completed = (
                completed_ordered_replays(connection)
                | published_ordered_sources(connection)
                | completed_physical_originals(connection)
            )
            for source_id, entry in _unpublished_sources(supplied, completed).items():
                admitted = _admit_typed_source(connection, audio_store, source_id, entry, frontier)
                if admitted is not None:
                    admissions.append(admitted)
    except (OSError, StateDBError, sqlite3.DatabaseError, ValueError) as error:
        raise_if_sqlite_storage_fault(error)
        raise ReadyBundleError("typed publication source state is unreadable") from error
    return tuple(sorted(admissions, key=lambda item: (item.snapshot.sequence_start, item.snapshot.source_id)))


def matches_historical_custody(admission: TypedAdmission, row: tuple[object, ...], disposition: str) -> bool:
    """Verify an admitted snapshot matches its persisted historical custody record."""
    identity = (
        admission.snapshot.source_type,
        admission.admitted_lifecycle,
        admission.snapshot.committed_count,
        admission.snapshot.committed_sha256,
        admission.certified_prefix_count,
    )
    frozen = (row[2], row[3]) if row[1] == "sealed_waiting" else (row[4], row[5])
    return (
        tuple(row[:5]) == identity
        and row[6] == disposition
        and frozen == (admission.admitted_count, admission.admitted_sha256)
    )


def _admission_has_custody(connection: sqlite3.Connection, admission: TypedAdmission, decision: str | None) -> bool:
    source_id = admission.snapshot.source_id
    if decision == "legacy_custody":
        custody = _sql_one(
            connection.execute(
                "SELECT prior_source_type,prior_lifecycle,prior_count,prior_sha256,"
                "prior_certified_count,prior_coverage_digest,disposition "
                "FROM capture_historical_custody WHERE source_id=?",
                (source_id,),
            )
        )
        if custody is None or not matches_historical_custody(admission, tuple(custody), "pending"):
            raise ReadyBundleError("historical admission differs from prior custody")
        return True
    return (
        _sql_one(
            connection.execute(
                "SELECT 1 FROM capture_read_leg WHERE source_id=? AND verified_count=? "
                "AND verified_sha256=? AND done_next=? LIMIT 1",
                (
                    source_id,
                    admission.admitted_count,
                    admission.admitted_sha256,
                    encode_uint64(admission.snapshot.sequence_start + admission.admitted_count),
                ),
            )
        )
        is not None
    )


def _typed_admission(
    reader: TypedPublicationSource, snapshot: CaptureSource, certification: tuple[object, ...]
) -> TypedAdmission | None:
    if certification[6]:
        return None
    if snapshot.source_type not in {"attempt", "draft", "quarantine"}:
        raise ReadyBundleError("typed publication source type is invalid")
    if snapshot.lifecycle == "sealed_waiting":
        count, digest = snapshot.committed_count, snapshot.committed_sha256
    elif snapshot.lifecycle == "blocked":
        certified = blocked_typed_certification(snapshot, certification[:6])
        if certified is None:
            return None
        count, digest = certified
    else:
        return None
    if count <= 0 or snapshot.sequence_start + count > snapshot.sequence_limit:
        raise ReadyBundleError("typed publication source checkpoint is invalid")
    certified_count = certification[0] if type(certification[0]) is int else None
    coverage_digest = certification[1] if isinstance(certification[1], str) else None
    return TypedAdmission(
        reader,
        snapshot,
        snapshot.lifecycle,
        count,
        digest,
        certified_prefix_count=certified_count,
        coverage_digest=coverage_digest,
    )


def blocked_typed_certification(snapshot: CaptureSource, certification: tuple[object, ...]) -> tuple[int, str] | None:
    """Validate quarantine certification metadata for a blocked source."""
    count, digest, block_reason, disposition, terminal_time, retention_deadline = certification
    if block_reason in QUARANTINE_CUSTODY_HOLD_REASONS:
        return None
    if snapshot.source_type != "quarantine":
        raise ReadyBundleError("blocked typed publication source lacks quarantine custody")
    if disposition in {None, "unclassified", "unprocessable"}:
        return None
    if disposition != "published_prefix":
        raise ReadyBundleError("blocked typed publication source disposition is invalid")
    if not _valid_quarantine_retention(terminal_time, retention_deadline):
        raise ReadyBundleError("blocked typed publication source retention evidence is incomplete")
    if type(count) is not int or count <= 0 or not isinstance(digest, str) or not is_sha256(digest):
        return None
    if count > snapshot.committed_count:
        raise ReadyBundleError("typed certified prefix exceeds its source")
    return count, digest


def _valid_quarantine_retention(terminal_time: object, retention_deadline: object) -> bool:
    if not isinstance(terminal_time, str) or not isinstance(retention_deadline, str):
        return False
    try:
        terminal = int(terminal_time)
        deadline = int(retention_deadline)
    except ValueError:
        return False
    return 0 <= terminal <= deadline


def typed_records(
    admission: TypedAdmission, start_ordinal: int, count: int, page_limit: int
) -> Iterator[CaptureRecord]:
    """Stream authenticated CaptureRecord items for a slice of an admitted source."""
    if start_ordinal < 0 or count < 0 or start_ordinal + count > admission.admitted_count:
        raise ReadyBundleError("typed source slice is outside its admitted prefix")
    cursor = start_ordinal - 1
    end = start_ordinal + count
    while cursor < end - 1:
        requested = min(page_limit, end - cursor - 1)
        page = admission.reader.source_page(cursor, requested)
        page_source = getattr(page, "source", None)
        page_after = getattr(page, "after_ordinal", None)
        records = getattr(page, "records", None)
        if not isinstance(page_source, CaptureSource) or page_after != cursor or not _is_tuple(records):
            raise ReadyBundleError("typed source page is invalid")
        require_typed_snapshot(page_source, admission)
        if not records or len(records) > requested:
            raise ReadyBundleError("typed source page ended before its frozen slice")
        for record in records:
            if not isinstance(record, CaptureRecord) or record.source_id != admission.snapshot.source_id:
                raise ReadyBundleError("typed source record is invalid")
            if record.ordinal != cursor + 1 or record.ordinal >= end:
                raise ReadyBundleError("typed source page range is invalid")
            yield record
            cursor = record.ordinal


def _typed_ready_overlap(
    admission: TypedAdmission,
    custody: TypedReadyCustody,
    overlap: ReadyOverlap,
    page_limit: int,
) -> None:
    start, end = overlap.sequence_range
    ordinal = start - admission.snapshot.sequence_start
    proof = custody.proofs[overlap.source.result.bundle_id]
    expected_hashes = _replay_proof_hashes(custody.state_db, proof, overlap.ready_offset, end - start)
    run_index = 0
    for offset, (record, expected_hash) in enumerate(
        zip(typed_records(admission, ordinal, end - start, page_limit), expected_hashes, strict=True)
    ):
        publication_index = overlap.ready_offset + offset
        while publication_index >= proof.runs[run_index].next_record_index:
            run_index += 1
        try:
            normalized = normalize_record(record.raw_bytes, proof.runs[run_index])
        except ValueError as error:
            raise ConflictingOverlapError("typed ready overlap cannot be normalized") from error
        if not hmac.compare_digest(record_sha256(normalized), expected_hash):
            raise ConflictingOverlapError("typed ready overlap conflicts with its source record")


def _replay_proof_hashes(
    state_db: StateDB, proof: ReplayProof, first_record_index: int, record_count: int
) -> tuple[bytes, ...]:
    end = first_record_index + record_count
    if first_record_index < 0 or record_count <= 0 or end > proof.record_count:
        raise ReadyDurabilityFatalError("private replay proof request is outside its root")
    hashes: list[bytes] = []
    try:
        with closing(state_db.open_connection(read_only=True)) as connection, state_db.access(connection):
            connection.execute("BEGIN")
            root = _sql_one(
                connection.execute(
                    "SELECT lifecycle,proof_content_sha256 FROM ready_replay_proof WHERE bundle_id=?",
                    (proof.bundle_id,),
                )
            )
            if root is None or tuple(root) != ("active", proof.proof_content_sha256):
                raise ValueError("proof root changed")
            for page_ordinal, (page_first, page_count, page_sha256) in enumerate(proof.index):
                page_end = page_first + page_count
                if page_end <= first_record_index or page_first >= end:
                    continue
                row = _sql_one(
                    connection.execute(
                        "SELECT first_record_index,record_count,hashes,page_sha256 "
                        "FROM ready_replay_proof_page WHERE bundle_id=? AND page_ordinal=?",
                        (proof.bundle_id, page_ordinal),
                    )
                )
                if row is None or not (
                    type(row[0]) is int
                    and type(row[1]) is int
                    and isinstance(row[2], bytes)
                    and isinstance(row[3], bytes)
                ):
                    raise ValueError("proof page is missing")
                page = ProofPage(cast(int, row[0]), cast(int, row[1]), cast(bytes, row[2]), cast(bytes, row[3]))
                values = validate_proof_page(page, expected_first_record_index=page_first)
                if (page.record_count, page.page_sha256) != (page_count, page_sha256):
                    raise ValueError("proof page does not match index")
                left = max(first_record_index, page_first) - page_first
                right = min(end, page_end) - page_first
                hashes.extend(values[left:right])
    except (OSError, StateDBError, sqlite3.DatabaseError, ValueError) as error:
        raise_if_sqlite_storage_fault(error)
        raise ReadyDurabilityFatalError("private replay proof page is corrupt") from error
    if len(hashes) != record_count:
        raise ReadyDurabilityFatalError("private replay proof pages do not cover the replay")
    return tuple(hashes)


def _typed_active_segments(source: ReadySource) -> Iterator[tuple[int, int, int]]:
    offset = 0
    for start, end in physical_runs(source.facts):
        yield start, end, offset
        offset += end - start


def _typed_retired_full_proof(
    admission: TypedAdmission, custody: TypedReadyCustody
) -> tuple[str, dict[str, object]] | None:
    start = admission.snapshot.sequence_start
    end = start + admission.admitted_count
    for bundle_id, entry in custody.entries.items():
        if entry["state"] != "retired":
            continue
        lineage = source_lineage(entry)
        if (start, end, admission.admitted_sha256) in lineage:
            return bundle_id, entry
    return None


def _typed_reject_partial_retired_overlap(admission: TypedAdmission, custody: TypedReadyCustody) -> None:
    start = admission.snapshot.sequence_start + admission.cursor
    end = admission.snapshot.sequence_start + admission.admitted_count
    if _typed_retired_full_proof(admission, custody) is not None:
        return
    for entry in custody.entries.values():
        if entry["state"] != "retired" or entry.get("lineage_kind") in {"physical_byte_span", "salvage_only"}:
            continue
        if any(start < run_end and run_start < end for run_start, run_end in physical_runs(entry_facts(entry))):
            raise TypedCustodyConflictError("typed source overlaps retired custody without exact full-source lineage")


def typed_full_ready_proofs(
    admission: TypedAdmission, custody: TypedReadyCustody, page_limit: int
) -> tuple[tuple[str, dict[str, object]], ...] | None:
    """Return full-source ready proofs covering an entire admission, or None if not fully covered."""
    retired = _typed_retired_full_proof(admission, custody)
    if retired is not None:
        return (retired,)
    _typed_reject_partial_retired_overlap(admission, custody)
    start = admission.snapshot.sequence_start
    end = start + admission.admitted_count
    cursor, proofs = _typed_ready_traversal(admission, custody, page_limit, start_cursor=start)
    return proofs if cursor == end else None


def _typed_ready_traversal(
    admission: TypedAdmission,
    custody: TypedReadyCustody,
    page_limit: int,
    *,
    start_cursor: int,
) -> tuple[int, tuple[tuple[str, dict[str, object]], ...]]:
    """Prove the contiguous active-custody prefix beginning at an absolute sequence cursor."""
    cursor = start_cursor
    end = admission.snapshot.sequence_start + admission.admitted_count
    proofs: list[tuple[str, dict[str, object]]] = []
    for source in custody.active:
        for run_start, run_end, ready_offset in _typed_active_segments(source):
            if run_end <= cursor:
                continue
            if run_start > cursor:
                return cursor, tuple(proofs)
            overlap_end = min(run_end, end)
            _typed_ready_overlap(
                admission,
                custody,
                ReadyOverlap(source, (cursor, overlap_end), ready_offset + cursor - run_start),
                page_limit,
            )
            proof = (source.result.bundle_id, custody.entries[source.result.bundle_id])
            if not proofs or proofs[-1][0] != proof[0]:
                proofs.append(proof)
            cursor = overlap_end
            if cursor == end:
                return cursor, tuple(proofs)
    return cursor, tuple(proofs)


def typed_ready_prefix(
    admission: TypedAdmission, custody: TypedReadyCustody, page_limit: int
) -> tuple[int, tuple[tuple[str, dict[str, object]], ...]]:
    """Prove the contiguous ready prefix of an admission starting from its current cursor."""
    if admission.cursor == admission.admitted_count:
        return admission.cursor, ()
    retired = _typed_retired_full_proof(admission, custody)
    if retired is not None:
        return admission.admitted_count, (retired,)
    _typed_reject_partial_retired_overlap(admission, custody)
    cursor, proofs = _typed_ready_traversal(
        admission,
        custody,
        page_limit,
        start_cursor=admission.snapshot.sequence_start + admission.cursor,
    )
    return cursor - admission.snapshot.sequence_start, proofs


def require_typed_snapshot(current: CaptureSource, admission: TypedAdmission) -> None:
    """Verify a source's immutable identity and lifecycle remain consistent with its admission."""
    frozen = admission.snapshot
    current_identity = (
        current.source_id,
        current.source_type,
        current.sequence_start,
        current.sequence_limit,
        current.committed_count,
        current.committed_sha256,
    )
    frozen_identity = (
        frozen.source_id,
        frozen.source_type,
        frozen.sequence_start,
        frozen.sequence_limit,
        frozen.committed_count,
        frozen.committed_sha256,
    )
    if current_identity != frozen_identity or current.lifecycle not in {
        admission.admitted_lifecycle,
        "covered",
        "retiring",
    }:
        raise ReadyBundleError("typed publication source identity changed")


def require_typed_admissions_current(
    audio_store: InternalAudioStore,
    admissions: tuple[TypedAdmission, ...],
) -> None:
    """Verify all admitted sources still exist and match their frozen snapshots."""
    for admission in admissions:
        current = audio_store.get_source(admission.snapshot.source_id)
        if current is None:
            raise ReadyBundleError("typed publication source disappeared")
        require_typed_snapshot(current, admission)


def require_typed_summary_certification_current(
    audio_store: InternalAudioStore, admissions: tuple[TypedAdmission, ...]
) -> None:
    """Verify certified prefix counts and coverage digests did not change since admission."""
    try:
        with (
            closing(audio_store.state_db.open_connection(read_only=True)) as connection,
            audio_store.state_db.access(connection),
        ):
            for admission in admissions:
                row = _sql_one(
                    connection.execute(
                        "SELECT certified_prefix_count,coverage_digest FROM capture_source WHERE source_id=?",
                        (admission.snapshot.source_id,),
                    )
                )
                if row is None or tuple(row) != (admission.certified_prefix_count, admission.coverage_digest):
                    raise ReadyBundleError("typed packet summary certification changed")
    except (OSError, StateDBError, sqlite3.DatabaseError) as error:
        raise_if_sqlite_storage_fault(error)
        raise ReadyBundleError("typed packet summary certification is unreadable") from error


def rebind_typed_slices(
    slices: tuple[TypedSlice, ...], admissions: tuple[TypedAdmission, ...]
) -> tuple[TypedSlice, ...]:
    """Rebind slice admission references to persisted cohort member admissions."""
    by_source = {item.snapshot.source_id: item for item in admissions}
    if len(by_source) != len(admissions):
        raise ReadyBundleError("typed publication source is duplicated")
    try:
        return tuple(replace(item, admission=by_source[item.admission.snapshot.source_id]) for item in slices)
    except KeyError as error:
        raise ReadyBundleError("typed publication slice lost its cohort member") from error


def typed_slice(admission: TypedAdmission, start_ordinal: int, count: int, page_limit: int) -> TypedSlice:
    """Scan one contiguous slice of an admitted source and compute digest, packet count, and breaks."""
    digest = sha256()
    audio_packets = 0
    first_size = 0
    previous_overflow: int | None = None
    breaks: list[int] = []
    seen = 0
    for record in typed_records(admission, start_ordinal, count, page_limit):
        raw = record.raw_bytes
        digest.update(raw)
        try:
            layout = inspect_20ms_record(raw)
        except ValueError as error:
            raise ReadyBundleError("typed source contains an invalid 20 ms Opus packet") from error
        if seen == 0:
            first_size = layout.first_size
        elif previous_overflow is not None and layout.first_size != previous_overflow:
            breaks.append(admission.snapshot.sequence_start + record.ordinal)
        seen += 1
        audio_packets += layout.packet_count
        previous_overflow = layout.overflow_size
    if seen != count:
        raise ReadyBundleError("typed source slice ended before its frozen count")
    return TypedSlice(
        admission,
        start_ordinal,
        count,
        admission.snapshot.sequence_start + start_ordinal,
        admission.snapshot.sequence_start + start_ordinal + count,
        digest.hexdigest(),
        first_size,
        previous_overflow,
        audio_packets,
        tuple(breaks),
    )


def typed_raw_digest(slices: tuple[TypedSlice, ...], page_limit: int) -> str:
    """Compute the combined raw SHA-256 digest across an ordered sequence of slices."""
    digest = sha256()
    for item in slices:
        for record in typed_records(item.admission, item.start_ordinal, item.record_count, page_limit):
            digest.update(record.raw_bytes)
    return digest.hexdigest()


def normalize_typed_admissions(
    admissions: tuple[TypedAdmission, ...],
    page_limit: int,
    custody: TypedReadyCustody | None = None,
    precomputed: tuple[TypedSlice, ...] = (),
    frontier: V2Frontier | None = None,
) -> tuple[TypedSlice, ...]:
    """Deduplicate admitted sources against ready custody and one another into ordered unique slices."""
    normalized: list[TypedSlice] = []
    ends: list[int] = []
    prepared = {item.admission.snapshot.source_id: item for item in precomputed}
    for admission in admissions:
        remaining = admission.admitted_count - admission.cursor
        if remaining <= 0:
            continue
        candidate = prepared.pop(admission.snapshot.source_id, None) or typed_slice(
            admission, admission.cursor, remaining, page_limit
        )
        if (
            candidate.admission != admission
            or candidate.start_ordinal != admission.cursor
            or candidate.record_count != remaining
        ):
            raise ReadyBundleError("typed precomputed source slice does not match its admission")
        if admission.cursor == 0 and candidate.raw_sha256 != admission.admitted_sha256:
            raise ReadyBundleError("typed source rows do not match its admitted checkpoint")
        try:
            ready_unique = (
                (candidate,) if custody is None else _unique_against_typed_ready(candidate, custody, page_limit)
            )
        except (ConflictingOverlapError, TypedCustodyConflictError) as error:
            raise TypedAdmissionConflictError(admission.snapshot.source_id, str(error)) from error
        if frontier is not None and any(item.start_sequence <= frontier.sequence for item in ready_unique):
            raise TypedAdmissionConflictError(
                admission.snapshot.source_id, "unique source records precede the committed v2 frontier"
            )
        for ready_slice in ready_unique:
            index = bisect_right(ends, ready_slice.start_sequence)
            for unique in _unique_against_typed(ready_slice, normalized, index, page_limit):
                position = bisect_right(ends, unique.start_sequence)
                normalized.insert(position, unique)
                ends.insert(position, unique.next_sequence)
    return tuple(normalized)


def _unique_against_typed_ready(
    candidate: TypedSlice, custody: TypedReadyCustody, page_limit: int
) -> tuple[TypedSlice, ...]:
    _typed_reject_partial_retired_overlap(candidate.admission, custody)
    end = candidate.next_sequence
    cursor = candidate.start_sequence
    unique: list[TypedSlice] = []
    for source in custody.active:
        for run_start, run_end, ready_offset in _typed_active_segments(source):
            if run_end <= cursor:
                continue
            if run_start >= end:
                break
            if cursor < run_start:
                unique.append(crop_typed_slice(candidate, cursor, min(run_start, end), page_limit))
                cursor = min(run_start, end)
            overlap_end = min(run_end, end)
            if cursor < overlap_end:
                _typed_ready_overlap(
                    candidate.admission,
                    custody,
                    ReadyOverlap(source, (cursor, overlap_end), ready_offset + cursor - run_start),
                    page_limit,
                )
                cursor = overlap_end
            if cursor == end:
                return tuple(unique)
        if cursor == end:
            break
    if cursor < end:
        unique.append(crop_typed_slice(candidate, cursor, end, page_limit))
    return tuple(unique)


def _unique_against_typed(
    candidate: TypedSlice, normalized: list[TypedSlice], index: int, page_limit: int
) -> tuple[TypedSlice, ...]:
    end = candidate.next_sequence
    cursor = candidate.start_sequence
    unique: list[TypedSlice] = []
    while index < len(normalized):
        retained = normalized[index]
        if retained.start_sequence >= end:
            break
        if cursor < retained.start_sequence:
            unique.append(crop_typed_slice(candidate, cursor, min(retained.start_sequence, end), page_limit))
            cursor = min(retained.start_sequence, end)
        overlap_end = min(retained.next_sequence, end)
        if cursor < overlap_end:
            _compare_typed_overlap(candidate, retained, cursor, overlap_end, page_limit)
            cursor = overlap_end
        if cursor == end:
            break
        index += 1
    if cursor < end:
        unique.append(crop_typed_slice(candidate, cursor, end, page_limit))
    return tuple(unique)


def _compare_typed_overlap(left: TypedSlice, right: TypedSlice, start: int, end: int, page_limit: int) -> None:
    left_start = left.start_ordinal + start - left.start_sequence
    right_start = right.start_ordinal + start - right.start_sequence
    left_rows = typed_records(left.admission, left_start, end - start, page_limit)
    right_rows = typed_records(right.admission, right_start, end - start, page_limit)
    for left_record, right_record in zip(left_rows, right_rows, strict=True):
        if left_record.raw_bytes != right_record.raw_bytes:
            raise ConflictingOverlapError("authenticated typed source overlap has conflicting record bytes")


def crop_typed_slice(source: TypedSlice, start: int, end: int, page_limit: int) -> TypedSlice:
    """Restrict a slice to the sub-interval [start, end)."""
    if not source.start_sequence <= start < end <= source.next_sequence:
        raise ReadyBundleError("typed source crop is invalid")
    if (start, end) == (source.start_sequence, source.next_sequence):
        return source
    ordinal = source.start_ordinal + start - source.start_sequence
    return typed_slice(source.admission, ordinal, end - start, page_limit)


def typed_stats(
    admissions: tuple[TypedAdmission, ...], slices: tuple[TypedSlice, ...], threshold: int
) -> ReadyPublicationStats:
    """Aggregate publication statistics from normalized slices."""
    gaps = tuple(
        (left.next_sequence, right.start_sequence)
        for left, right in pairwise(slices)
        if left.next_sequence < right.start_sequence
    )
    return ReadyPublicationStats(
        source_count=len(admissions),
        record_count=sum(item.record_count for item in slices),
        audio_packets=sum(item.audio_packets for item in slices),
        threshold_packets=threshold,
        gap_count=len(gaps),
        gap_records=sum(end - start for start, end in gaps),
    )


def typed_coverage_proposal(connection: sqlite3.Connection, admission: TypedAdmission) -> SourceCoverage:
    """Build a compare-and-swap coverage transition proposal for one fully covered source."""
    row = _sql_one(
        connection.execute(
            "SELECT lifecycle,source_type,block_reason,quarantine_disposition,terminal_time,retention_deadline,"
            "committed_count,committed_sha256,closure_frontier,certified_prefix_count,coverage_digest,"
            "retirement_cursor "
            "FROM capture_source WHERE source_id=?",
            (admission.snapshot.source_id,),
        )
    )
    if row is None:
        raise ReadyBundleError("typed source disappeared before coverage commit")
    old = tuple(row)
    _require_typed_coverage_source(old, admission)
    proposed = list(old)
    try:
        phase, retirement_cursor = decide_coverage(
            cast(str, old[0]), admission.admitted_count, admission.snapshot.committed_count
        )
    except CoverageDecisionError as error:
        raise ReadyBundleError(str(error)) from None
    proposed[0] = phase.value
    proposed[8] = encode_uint64(admission.snapshot.sequence_start + admission.admitted_count)
    proposed[10] = admission.admitted_sha256
    proposed[11] = retirement_cursor
    return SourceCoverage(admission.snapshot.source_id, old, tuple(proposed))


def typed_source_coverage_state(audio_store: InternalAudioStore, source_id: str) -> tuple[object, ...] | None:
    """Read current coverage columns for a capture_source during ambiguous commit inspection."""
    try:
        with (
            closing(audio_store.state_db.open_connection(read_only=True)) as connection,
            audio_store.state_db.access(connection),
        ):
            row = _sql_one(
                connection.execute(
                    "SELECT lifecycle,source_type,block_reason,quarantine_disposition,terminal_time,retention_deadline,"
                    "committed_count,committed_sha256,closure_frontier,certified_prefix_count,coverage_digest,"
                    "retirement_cursor FROM capture_source WHERE source_id=?",
                    (source_id,),
                )
            )
    except (OSError, StateDBError, sqlite3.DatabaseError, TransientInternalAudioStorageError) as error:
        raise_if_sqlite_corrupt(error)
        typed_fail_stop(audio_store, f"typed replay coverage could not be inspected: {error}")
    return None if row is None else tuple(row)


def _require_typed_coverage_source(state: tuple[object, ...], admission: TypedAdmission) -> None:
    snapshot = admission.snapshot
    expected_closure = None if snapshot.closure_frontier is None else encode_uint64(snapshot.closure_frontier)
    valid = (
        state[0] == admission.admitted_lifecycle
        and state[1] == snapshot.source_type
        and state[6] == snapshot.committed_count
        and state[7] == snapshot.committed_sha256
        and state[8] == expected_closure
        and state[11] is None
    )
    if admission.admitted_lifecycle == "blocked":
        certification = (state[9], state[10], state[2], state[3], state[4], state[5])
        valid = valid and blocked_typed_certification(snapshot, certification) == (
            admission.admitted_count,
            admission.admitted_sha256,
        )
    if not valid:
        raise ReadyBundleError("typed source changed before coverage commit")


def apply_typed_coverage(connection: sqlite3.Connection, coverage: tuple[SourceCoverage, ...]) -> None:
    """Apply compare-and-swap coverage transitions to capture_source rows."""
    for item in coverage:
        changed = connection.execute(
            "UPDATE capture_source SET lifecycle=?,closure_frontier=?,coverage_digest=?,retirement_cursor=? "
            "WHERE source_id=? AND lifecycle=? AND source_type=? AND block_reason IS ? "
            "AND quarantine_disposition IS ? AND terminal_time IS ? AND retention_deadline IS ? "
            "AND committed_count=? AND committed_sha256=? "
            "AND closure_frontier IS ? AND certified_prefix_count IS ? AND coverage_digest IS ? "
            "AND retirement_cursor IS ?",
            (
                item.proposed[0],
                item.proposed[8],
                item.proposed[10],
                item.proposed[11],
                item.source_id,
                *item.old,
            ),
        )
        if changed.rowcount != 1:
            raise ReadyBundleError("typed source changed before coverage commit")


def disjoint_packet_summary(
    audio_store: InternalAudioStore,
    admissions: tuple[TypedAdmission, ...],
    custody: TypedReadyCustody,
    page_limit: int,
    threshold: int,
) -> tuple[int, tuple[TypedSlice, ...], ReadyPublicationStats] | None:
    """Use cached per-source packet summaries when all admitted sources are disjoint from ready custody."""
    intervals = tuple(
        (item.snapshot.sequence_start, item.snapshot.sequence_start + item.admitted_count) for item in admissions
    )
    if any(item.cursor != 0 or item.member_ordinal is not None for item in admissions):
        return None
    if any(left[1] > right[0] for left, right in pairwise(intervals)):
        return None
    ready_runs = tuple(
        run
        for entry in custody.entries.values()
        if entry.get("lineage_kind") not in {"physical_byte_span", "salvage_only"}
        for run in physical_runs(entry_facts(entry))
    )
    if any(
        start < ready_end and ready_start < end for start, end in intervals for ready_start, ready_end in ready_runs
    ):
        return None
    packet_counts: list[int] = []
    fresh_slices: list[TypedSlice] = []
    for admission in admissions:
        payload = audio_store.state_db.get(StateKind.PACKET_SUMMARY, admission.snapshot.source_id)
        if not _valid_packet_summary(payload, admission):
            slice_ = typed_slice(admission, 0, admission.admitted_count, page_limit)
            if slice_.raw_sha256 != admission.admitted_sha256:
                raise ReadyBundleError("typed packet summary source hash changed")
            count = slice_.audio_packets
            fresh_slices.append(slice_)
        else:
            count = cast(int, payload["audio_packets"])
        packet_counts.append(count)
    gaps = tuple((left[1], right[0]) for left, right in pairwise(intervals) if left[1] < right[0])
    stats = ReadyPublicationStats(
        source_count=len(admissions),
        record_count=sum(item.admitted_count for item in admissions),
        audio_packets=sum(packet_counts),
        threshold_packets=threshold,
        gap_count=len(gaps),
        gap_records=sum(end - start for start, end in gaps),
    )
    return sum(packet_counts), tuple(fresh_slices), stats


def _typed_packet_fingerprint(admission: TypedAdmission) -> str:
    return sha256(
        json.dumps(
            (
                admission.snapshot.source_id,
                admission.snapshot.source_type,
                admission.snapshot.lifecycle,
                admission.snapshot.sequence_start,
                admission.snapshot.sequence_limit,
                admission.snapshot.committed_count,
                admission.snapshot.committed_sha256,
                admission.admitted_count,
                admission.admitted_sha256,
                admission.certified_prefix_count,
                admission.coverage_digest,
            ),
            separators=(",", ":"),
        ).encode()
    ).hexdigest()


def normalized_wait_key(
    admissions: tuple[TypedAdmission, ...], custody: TypedReadyCustody, threshold: int, frontier: V2Frontier | None
) -> str:
    """Compute a deterministic cache key for a sub-threshold normalized wait result."""
    identity = (
        [(_typed_packet_fingerprint(item), item.cursor, item.member_ordinal) for item in admissions],
        custody.entries,
        [(key, proof.proof_content_sha256) for key, proof in sorted(custody.proofs.items())],
        threshold,
        None if frontier is None else v2_frontier_payload(frontier),
    )
    return sha256(json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def cached_normalized_wait(
    audio_store: InternalAudioStore,
    admissions: tuple[TypedAdmission, ...],
    key: str,
    threshold: int,
    custody_cache: ReadyCustodyCache,
) -> ReadyOutcome | None:
    """Return a cached waiting_for_threshold outcome when certification and inputs match."""
    cached = audio_store.state_db.get(StateKind.PACKET_SUMMARY, "normalized_wait")
    if cached is None or cached.get("key") != key or type(cached.get("remaining")) is not bool:
        return None
    values = cached.get("stats")
    if not _valid_normalized_wait_stats(values):
        return None
    stats = ReadyPublicationStats(*values)
    if stats.audio_packets >= threshold or stats.threshold_packets != threshold:
        return None
    require_typed_summary_certification_current(audio_store, admissions)
    return ReadyOutcome(
        ReadyOutcomeState.WAITING,
        reason="waiting_for_threshold",
        remaining_at_frontier=cast(bool, cached["remaining"]),
        stats=stats,
        custody_cache=custody_cache,
    )


def persist_normalized_wait(
    audio_store: InternalAudioStore,
    cache_key: str,
    remaining: bool,
    stats: ReadyPublicationStats,
) -> None:
    """Store a sub-threshold normalized wait summary in the PACKET_SUMMARY state table."""
    audio_store.state_db.put(
        StateKind.PACKET_SUMMARY,
        "normalized_wait",
        {
            "key": cache_key,
            "remaining": remaining,
            "stats": [
                stats.source_count,
                stats.record_count,
                stats.audio_packets,
                stats.threshold_packets,
                stats.gap_count,
                stats.gap_records,
            ],
        },
    )


def _valid_normalized_wait_stats(values: object) -> TypeGuard[list[int]]:
    if not isinstance(values, list):
        return False
    items = cast(list[object], values)
    return len(items) == len(ReadyPublicationStats.__dataclass_fields__) and all(
        type(value) is int and value >= 0 for value in items
    )


def persist_typed_packet_summaries(audio_store: InternalAudioStore, fresh_slices: tuple[TypedSlice, ...]) -> None:
    """Persist verified per-source packet summaries, tolerating transient SQLite lock contention."""
    if not fresh_slices:
        return
    try:
        with audio_store.publication_transaction() as (state, connection):
            for slice_ in fresh_slices:
                admission = slice_.admission
                row = _sql_one(
                    connection.execute(
                        "SELECT source_type,lifecycle,sequence_start,sequence_limit,committed_count,"
                        "committed_sha256,certified_prefix_count,coverage_digest "
                        "FROM capture_source WHERE source_id=?",
                        (admission.snapshot.source_id,),
                    )
                )
                expected = (
                    admission.snapshot.source_type,
                    admission.admitted_lifecycle,
                    encode_uint64(admission.snapshot.sequence_start),
                    encode_uint64(admission.snapshot.sequence_limit),
                    admission.snapshot.committed_count,
                    admission.snapshot.committed_sha256,
                    admission.certified_prefix_count,
                    admission.coverage_digest,
                )
                if row is None or tuple(row) != expected:
                    raise ReadyBundleError("typed packet summary source changed during scan")
                state.put(
                    StateKind.PACKET_SUMMARY,
                    admission.snapshot.source_id,
                    _packet_summary_payload(admission, slice_.audio_packets),
                )
    except InternalAudioStoreError as error:
        code = error.sqlite_errorcode
        if type(code) is not int or code & 0xFF not in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}:
            raise
        try:
            for slice_ in fresh_slices:
                admission = slice_.admission
                if audio_store.state_db.get(
                    StateKind.PACKET_SUMMARY, admission.snapshot.source_id
                ) != _packet_summary_payload(admission, slice_.audio_packets):
                    return
        except TransientInternalAudioStorageError:
            return
    except TransientInternalAudioStorageError:
        return


def _packet_summary_payload(admission: TypedAdmission, audio_packets: int) -> dict[str, object]:
    return {
        "schema_version": 1,
        "sequence_start": admission.snapshot.sequence_start,
        "admitted_count": admission.admitted_count,
        "admitted_sha256": admission.admitted_sha256,
        "audio_packets": audio_packets,
        "source_fingerprint": _typed_packet_fingerprint(admission),
    }


def _valid_packet_summary(payload: object, admission: TypedAdmission) -> TypeGuard[dict[str, object]]:
    return (
        _is_dict(payload)
        and set(payload)
        == {
            "schema_version",
            "sequence_start",
            "admitted_count",
            "admitted_sha256",
            "audio_packets",
            "source_fingerprint",
        }
        and type(payload["schema_version"]) is int
        and payload["schema_version"] == 1
        and type(payload["sequence_start"]) is int
        and payload["sequence_start"] == admission.snapshot.sequence_start
        and type(payload["admitted_count"]) is int
        and payload["admitted_count"] == admission.admitted_count
        and isinstance(payload["admitted_sha256"], str)
        and hmac.compare_digest(cast(str, payload["admitted_sha256"]), admission.admitted_sha256)
        and type(payload["audio_packets"]) is int
        and payload["audio_packets"] >= 0
        and payload["source_fingerprint"] == _typed_packet_fingerprint(admission)
    )


def delete_packet_summary(connection: sqlite3.Connection, source_id: str) -> None:
    """Remove any cached packet summary for a retired source."""
    connection.execute(
        "DELETE FROM state WHERE kind=? AND id=?",
        (StateKind.PACKET_SUMMARY.value, source_id),
    )

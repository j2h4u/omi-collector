"""V2 stage preparation, pure reservation building, materialization, proof verification, and commit."""

from __future__ import annotations

import errno
import hmac
import json
import os
import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass, replace
from hashlib import sha256
from itertools import pairwise
from pathlib import Path
from typing import cast

from omi_collector.json_type_guards import is_dict as _is_dict

from ..application.storage_fault import TransientInternalAudioStorageError
from ..domain.clock_state import ClockState
from ..domain.opus_duration import RecordAudioLayout, inspect_mono_20ms_record
from ..domain.public_audio_v2 import (
    BoundaryFact,
    FrozenRecordProjection,
    PublicProjection,
    canonical_manifest,
    derive_artifact_id,
    project_public_timeline,
)
from ..domain.public_time_facts import FrozenTimePredecessor, PublicTimeProjection
from ..domain.publication_contract import ContractMode
from ..domain.publication_recovery import (
    CohortFact,
    CommitEvidence,
    CommitExpectation,
    MemberCursor,
    ProofFact,
    SourceExpectation,
    StageCustody,
    classify_commit,
)
from ..domain.replay_proof import (
    NormalizationMode,
    NormalizationRun,
    ProofPage,
    normalize_record,
    pack_normalization_runs,
    record_sha256,
    unpack_page_index,
    validate_proof_page,
)
from . import ready_admission, ready_custody, ready_storage
from .collector_state_db import (
    StateDB,
    StateDBError,
    StateKind,
    StateTransaction,
    raise_if_sqlite_corrupt,
    raise_if_sqlite_storage_fault,
)
from .internal_audio_store import (
    CaptureRecord,
    InternalAudioStore,
    InternalAudioStoreError,
    decode_uint64,
    encode_uint64,
)
from .ordered_boundary import ordered_physical_boundary, ordered_replay_boundary
from .ordered_full_replay import completed_ordered_replays
from .physical_continuation import find_physical_continuation, physical_continuation
from .ready_admission import (
    SourceCoverage,
    TypedAdmission,
    TypedSlice,
    apply_typed_coverage,
    crop_typed_slice,
    require_slices_after_v2_frontier,
    typed_coverage_proposal,
    typed_fail_stop,
    typed_raw_digest,
    typed_records,
    typed_slice,
    v2_frontier,
)
from .ready_custody import (
    V2_REPLAY_PROOF_COLUMNS,
    PendingV2Stage,
    PublishedV2Artifact,
    ReadyBundleResult,
    ReadyCustodyCache,
    ReadyDurabilityFatalError,
    v2_descriptor_basis,
)
from .ready_ledger import (
    PUBLICATION_CONTRACT_ID,
    UINT64_MAX,
    BundleFacts,
    PublicationContractState,
    ReadyBundleError,
    V2Frontier,
    canonical_json,
    is_sha256,
    ledger_entry,
    parse_publication_contract,
    physical_runs,
    publication_contract_payload,
    v2_config_sha256,
)
from .ready_ledger import sql_all as _sql_all
from .ready_storage import (
    MANIFEST_NAME as _MANIFEST_NAME,
)
from .ready_storage import (
    READY_DIRECTORY_CREATE_MODE as _READY_DIRECTORY_CREATE_MODE,
)
from .ready_storage import (
    READY_FILE_MODE as _READY_FILE_MODE,
)
from .ready_storage import (
    V2_AUDIO_NAME as _V2_AUDIO_NAME,
)
from .ready_storage import (
    V2ProofContent,
    V2StageProof,
)
from .ready_storage import (
    sql_one as _sql_one,
)
from .staging_contract import FatalInternalAudioStorageError
from .v2_audio import V2AudioDigest, hash_v2_audio, write_v2_audio

_V2_STAGE_ROW_COLUMNS = 18
_V2_STAGE_RANGE_COLUMNS = 7
_REPLAY_PROOF_PAGE_COLUMNS = 5
_V2_NONCE_BYTES = 32
_DURABILITY_IO_FAILURE = "durability_io_error"


@dataclass(frozen=True, slots=True)
class TypedCohort:
    cohort_id: str
    lifecycle: str
    threshold: int
    frontier: int | None
    cursor: int
    config_digest: str
    admissions: tuple[TypedAdmission, ...]


@dataclass(frozen=True, slots=True)
class MemberProgress:
    member_ordinal: int
    old_cursor: int
    new_cursor: int


@dataclass(frozen=True, slots=True)
class V2PreparedGroup:
    slices: tuple[TypedSlice, ...]
    facts: BundleFacts
    projection_sha256: str
    projection: PublicProjection
    audio: V2AudioDigest
    config_sha256: str
    clock_state: ClockState
    initial_frontier: V2Frontier | None
    final_frontier: V2Frontier


@dataclass(frozen=True, slots=True)
class V2Stage:
    stage_id: str
    group_identity: str
    path: Path
    artifact_id: str
    order: int
    nonce: bytes
    descriptor: bytes
    descriptor_sha256: str
    manifest: bytes
    manifest_sha256: str
    group: V2PreparedGroup
    owner_token: str


@dataclass(frozen=True, slots=True)
class V2StageSeed:
    """Order and nonce minted inside a stage reservation transaction."""

    order: int
    nonce: bytes


@dataclass(frozen=True, slots=True)
class V2StageReservation:
    """Pure precomputed v2 stage intent and its proof content digest."""

    stage: V2Stage
    proof_content_sha256: str


@dataclass(frozen=True, slots=True)
class StoredV2Stage:
    stage_id: str
    identity: str
    owned_path: str
    nonce: bytes
    order: int
    artifact_id: str
    config_sha256: str
    descriptor: bytes
    descriptor_sha256: str
    audio_sha256: str
    manifest_sha256: str
    physical_count: int
    packet_count: int
    page_count: int
    audio_bytes: int
    pending_overflow: int | None


@dataclass(frozen=True, slots=True)
class V2ResumeContext:
    ready_root: Path
    clock_state: ClockState
    page_limit: int
    custody_cache: ReadyCustodyCache | None
    prepared_slices: tuple[TypedSlice, ...] | None


@dataclass(frozen=True, slots=True)
class V2Commit:
    cohort: TypedCohort
    stage: V2Stage
    entry: dict[str, object]
    progress: tuple[MemberProgress, ...]
    coverage: tuple[SourceCoverage, ...]
    all_complete: bool


def _typed_physical_groups(slices: tuple[TypedSlice, ...], page_limit: int) -> tuple[tuple[TypedSlice, ...], ...]:
    physical: list[TypedSlice] = []
    for item in slices:
        cursor = item.start_sequence
        for boundary in (*item.continuity_breaks, item.next_sequence):
            physical.append(crop_typed_slice(item, cursor, boundary, page_limit))
            cursor = boundary
    groups: list[list[TypedSlice]] = []
    previous: TypedSlice | None = None
    for item in physical:
        split = previous is not None and (
            previous.next_sequence != item.start_sequence
            or (previous.final_overflow_size is not None and previous.final_overflow_size != item.first_size)
        )
        if split or not groups:
            groups.append([])
        groups[-1].append(item)
        previous = item
    return tuple(tuple(group) for group in groups)


def v2_physical_groups(slices: tuple[TypedSlice, ...], page_limit: int) -> tuple[tuple[TypedSlice, ...], ...]:
    """Partition normalized slices into physical v2 artifact groups, folding zero-packet runs forward."""
    groups: list[tuple[TypedSlice, ...]] = []
    pending: list[TypedSlice] = []
    for group in _typed_physical_groups(slices, page_limit):
        if sum(item.audio_packets for item in group) == 0:
            pending.extend(group)
            continue
        groups.append((*pending, *group))
        pending.clear()
    if pending and groups:
        groups[-1] = (*groups[-1], *pending)
    return tuple(groups)


def _v2_physical_records(slices: tuple[TypedSlice, ...], page_limit: int) -> Iterator[tuple[int, CaptureRecord]]:
    for item in slices:
        for record in typed_records(item.admission, item.start_ordinal, item.record_count, page_limit):
            yield item.admission.snapshot.sequence_start + record.ordinal, record


def prepare_v2_group(
    slices: tuple[TypedSlice, ...],
    page_limit: int,
    clock_state: ClockState,
    initial_frontier: V2Frontier | None,
) -> V2PreparedGroup:
    """Hash audio packets and freeze the public timeline projection for one v2 artifact group."""
    if not slices:
        raise ReadyBundleError("cannot publish an empty v2 group")
    raw_digest = sha256()

    def packets() -> Iterator[bytes]:
        for item in slices:
            slice_digest = sha256()
            for record in typed_records(item.admission, item.start_ordinal, item.record_count, page_limit):
                raw_digest.update(record.raw_bytes)
                slice_digest.update(record.raw_bytes)
                try:
                    layout = inspect_mono_20ms_record(record.raw_bytes)
                except ValueError as error:
                    raise ReadyBundleError("v2 source contains invalid mono 20 ms Opus") from error
                yield from layout.packets
            if slice_digest.hexdigest() != item.raw_sha256:
                raise ReadyBundleError("v2 source slice changed during publication")

    try:
        audio = hash_v2_audio(packets())
    except ValueError as error:
        raise ReadyBundleError("v2 audio stream is invalid") from error
    projection, final_frontier, projection_sha256 = _freeze_v2_public_projection(
        slices, page_limit, clock_state, initial_frontier
    )
    count = sum(item.record_count for item in slices)
    gaps = tuple(
        (left.next_sequence, right.start_sequence)
        for left, right in pairwise(slices)
        if left.next_sequence < right.start_sequence
    )
    facts = BundleFacts(slices[0].start_sequence, slices[-1].next_sequence, count, raw_digest.hexdigest(), gaps)
    return V2PreparedGroup(
        slices,
        facts,
        projection_sha256,
        projection,
        audio,
        v2_config_sha256(),
        clock_state,
        initial_frontier,
        final_frontier,
    )


def _freeze_v2_public_projection(
    slices: tuple[TypedSlice, ...],
    page_limit: int,
    clock_state: ClockState,
    initial_frontier: V2Frontier | None,
) -> tuple[PublicProjection, V2Frontier, str]:
    digest = sha256(b"omi-audio-v2-record-projection-v1\0")
    final_frontier = initial_frontier
    seen = False

    def records() -> Iterator[FrozenRecordProjection]:
        nonlocal final_frontier, seen
        for index, (_sequence, _record, _layout, projected, frontier) in enumerate(
            _v2_projected_records(slices, page_limit, clock_state, initial_frontier)
        ):
            value = canonical_json(
                {
                    "record_index": index,
                    "packet_count": projected.packet_count,
                    "time": {
                        "quality": projected.time.quality,
                        "seconds": projected.time.seconds,
                        "utc_uncertainty_seconds": projected.time.utc_uncertainty_seconds,
                        "causal_membership": projected.time.causal_membership,
                        "comparable_to_previous": projected.time.comparable_to_previous,
                    },
                    "boundary_before": sorted(projected.boundary_before),
                }
            )
            digest.update(len(value).to_bytes(8, "big"))
            digest.update(value)
            final_frontier = frontier
            seen = True
            yield projected

    projection = project_public_timeline(records())
    if not seen or final_frontier is None:
        raise ReadyBundleError("v2 group has no physical records")
    return projection, final_frontier, digest.hexdigest()


def _v2_projected_records(
    slices: tuple[TypedSlice, ...],
    page_limit: int,
    clock_state: ClockState,
    initial_frontier: V2Frontier | None,
) -> Iterator[tuple[int, CaptureRecord, RecordAudioLayout, FrozenRecordProjection, V2Frontier]]:
    previous = initial_frontier
    clock_projection = PublicTimeProjection.from_state(clock_state)
    for sequence, record in _v2_physical_records(slices, page_limit):
        try:
            layout = inspect_mono_20ms_record(record.raw_bytes)
        except ValueError as error:
            raise ReadyBundleError("v2 source contains invalid mono 20 ms Opus") from error
        adjacent = previous is not None and previous.sequence + 1 == sequence
        predecessor = FrozenTimePredecessor(previous.sequence, previous.time) if adjacent and previous else None
        time = clock_projection.freeze(
            sequence=sequence,
            raw_timestamp=record.device_timestamp,
            predecessor=predecessor,
        )
        facts: set[BoundaryFact] = set()
        if previous is not None and previous.physical_marker is not None:
            facts.add("time_incomparable")
        elif previous is not None and not adjacent:
            facts.add("source_loss")
        elif (
            previous is not None
            and previous.pending_overflow_size is not None
            and previous.pending_overflow_size != layout.first_size
        ):
            facts.add("time_incomparable")
        if not time.comparable_to_previous:
            facts.add("time_incomparable")
        projected = FrozenRecordProjection(layout.packet_count, time, frozenset(facts))
        previous = V2Frontier(sequence, time, layout.overflow_size)
        yield sequence, record, layout, projected, previous


def _v2_descriptor(group: V2PreparedGroup) -> bytes:
    initial = None if group.initial_frontier is None else ready_admission.v2_frontier_payload(group.initial_frontier)
    sources: list[dict[str, object]] = [
        {
            "source_id": item.admission.snapshot.source_id,
            "start_ordinal": item.start_ordinal,
            "record_count": item.record_count,
            "sequence_start": item.start_sequence,
            "next_sequence": item.next_sequence,
            "raw_sha256": item.raw_sha256,
        }
        for item in group.slices
    ]
    return canonical_json(
        {
            "format": "omi-audio-v2-private-descriptor-v1",
            "config_sha256": group.config_sha256,
            "projector": "public-time-facts-v1",
            "clock_state": group.clock_state.to_payload(),
            "physical": {
                "start_sequence": group.facts.start_sequence,
                "next_sequence": group.facts.next_sequence,
                "record_count": group.facts.record_count,
                "raw_sha256": group.facts.raw_sha256,
                "gaps": [list(item) for item in group.facts.gaps],
            },
            "sources": sources,
            "record_projection_sha256": group.projection_sha256,
            "initial_frontier": initial,
            "final_frontier": ready_admission.v2_frontier_payload(group.final_frontier),
        }
    )


def _v2_normalization_runs(group: V2PreparedGroup, page_limit: int) -> tuple[NormalizationRun, ...]:
    runs: list[NormalizationRun] = []
    for index, (_sequence, record, _layout, projection, _frontier) in enumerate(
        _v2_projected_records(group.slices, page_limit, group.clock_state, group.initial_frontier)
    ):
        if projection.time.quality == "unknown":
            mode = NormalizationMode.RAW
            offset = 0.0
        else:
            mode = NormalizationMode.MAPPED
            offset = float(projection.time.seconds - record.device_timestamp)
        boundary = int("source_loss" in projection.boundary_before)
        boundary |= 2 * int(
            "time_incomparable" in projection.boundary_before or not projection.time.comparable_to_previous
        )
        if runs and boundary == 0 and runs[-1].mode is mode and runs[-1].offset_seconds == offset:
            runs[-1] = replace(runs[-1], next_record_index=index + 1)
        else:
            runs.append(NormalizationRun(index, index + 1, offset, mode, boundary))
    return tuple(runs)


def _v2_normalized_records(
    group: V2PreparedGroup,
    page_limit: int,
    runs: tuple[NormalizationRun, ...],
) -> Iterator[bytes]:
    run_index = 0
    for index, (_, record) in enumerate(_v2_physical_records(group.slices, page_limit)):
        while index >= runs[run_index].next_record_index:
            run_index += 1
        yield normalize_record(record.raw_bytes, runs[run_index])


def _v2_packets_from_frozen(group: V2PreparedGroup, page_limit: int) -> Iterator[bytes]:
    projection, final_frontier, projection_sha256 = _freeze_v2_public_projection(
        group.slices, page_limit, group.clock_state, group.initial_frontier
    )
    if (
        projection != group.projection
        or final_frontier != group.final_frontier
        or projection_sha256 != group.projection_sha256
    ):
        raise ReadyBundleError("v2 frozen record projection changed")
    for _sequence, _record, layout, _projection, _frontier in _v2_projected_records(
        group.slices, page_limit, group.clock_state, group.initial_frontier
    ):
        yield from layout.packets


def _require_v2_stage_space(audio_store: InternalAudioStore, ready_root: Path, group: V2PreparedGroup) -> None:
    ready_storage.require_v2_space(
        audio_store,
        ready_root,
        (group.facts.record_count, len(_v2_descriptor(group)), len(group.slices), group.audio.byte_count),
    )


@contextmanager
def _prepare_v2_stage_proof(group: V2PreparedGroup, page_limit: int) -> Iterator[V2StageProof]:
    descriptor = _v2_descriptor(group)
    descriptor_sha256 = sha256(descriptor).hexdigest()
    runs = _v2_normalization_runs(group, page_limit)
    packed_runs = pack_normalization_runs(runs, record_count=group.facts.record_count)
    records_digest = sha256()

    def normalized_records() -> Iterator[bytes]:
        for record in _v2_normalized_records(group, page_limit, runs):
            records_digest.update(record)
            yield record

    with ready_storage.proof_page_scratch(normalized_records(), record_count=group.facts.record_count) as (
        page_index,
        scratch,
    ):
        yield V2StageProof(descriptor, descriptor_sha256, packed_runs, records_digest.hexdigest(), page_index, scratch)


def create_v2_stage(
    audio_store: InternalAudioStore,
    ready_root: Path,
    cohort: TypedCohort,
    group: V2PreparedGroup,
    page_limit: int,
) -> V2Stage:
    """Verify space, stream normalized proof pages, and durably reserve one v2 stage intent."""
    _require_v2_stage_space(audio_store, ready_root, group)
    with _prepare_v2_stage_proof(group, page_limit) as proof:
        return _reserve_v2_stage(audio_store, ready_root, cohort, group, proof)


def build_v2_stage_reservation(
    ready_root: Path,
    cohort: TypedCohort,
    group: V2PreparedGroup,
    proof: V2StageProof,
    seed: V2StageSeed,
) -> V2StageReservation:
    """Build deterministic v2 stage intent metadata, manifest, and proof content digest."""
    artifact_id = derive_artifact_id(
        stage_nonce=seed.nonce,
        order=seed.order,
        config_sha256=group.config_sha256,
        descriptor_sha256=proof.descriptor_sha256,
    )
    identity = f"{cohort.cohort_id}:{cohort.cursor}:{artifact_id}"
    stage_id = sha256(identity.encode()).hexdigest()
    path = ready_root / f".{artifact_id}.{stage_id[:16]}.stage"
    manifest = canonical_manifest(
        artifact_id=artifact_id,
        order=seed.order,
        audio_sha256=group.audio.sha256,
        projection=group.projection,
    )
    manifest_sha256 = sha256(manifest).hexdigest()
    proof_content_sha256 = ready_storage.v2_proof_content_sha256(
        V2ProofContent(
            artifact_id,
            seed.order,
            group.audio.sha256,
            manifest_sha256,
            proof.records_sha256,
            group.facts.record_count,
            group.audio.packet_count,
            group.projection_sha256,
            proof.page_index,
            proof.packed_runs,
            proof.descriptor,
        )
    )
    stage = V2Stage(
        stage_id,
        identity,
        path,
        artifact_id,
        seed.order,
        seed.nonce,
        proof.descriptor,
        proof.descriptor_sha256,
        manifest,
        manifest_sha256,
        group,
        stage_id,
    )
    return V2StageReservation(stage, proof_content_sha256)


def _reserve_v2_stage(
    audio_store: InternalAudioStore,
    ready_root: Path,
    cohort: TypedCohort,
    group: V2PreparedGroup,
    proof: V2StageProof,
) -> V2Stage:
    with audio_store.publication_transaction() as (state, connection):
        contract = parse_publication_contract(state.get(StateKind.PUBLICATION_CONTRACT, PUBLICATION_CONTRACT_ID))
        if contract.next_public_order == UINT64_MAX:
            raise ReadyBundleError("v2 publication order is exhausted")
        if _sql_one(
            connection.execute(
                "SELECT (SELECT count(*) FROM ready_output_stage) + (SELECT count(*) FROM ready_v2_output_stage)"
            )
        ) != (0,):
            raise ReadyBundleError("another publication stage is active")
        if _sql_one(
            connection.execute("SELECT lifecycle,cursor FROM publication_cohort WHERE cohort_id=?", (cohort.cohort_id,))
        ) != ("accepted", cohort.cursor):
            raise ReadyBundleError("v2 cohort changed before stage intent")
        order = contract.next_public_order
        reservation = build_v2_stage_reservation(
            ready_root, cohort, group, proof, V2StageSeed(order, os.urandom(_V2_NONCE_BYTES))
        )
        stage = reservation.stage
        connection.execute(
            "INSERT INTO ready_v2_output_stage(stage_id,group_identity,owned_path,stage_nonce,public_order,"
            "artifact_id,config_sha256,descriptor,descriptor_sha256,expected_audio_sha256,"
            "expected_manifest_sha256,expected_physical_count,expected_packet_count,expected_page_count,"
            "expected_audio_bytes,pending_overflow_size,owner_token) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                stage.stage_id,
                stage.group_identity,
                str(stage.path),
                stage.nonce,
                encode_uint64(order),
                stage.artifact_id,
                group.config_sha256,
                proof.descriptor,
                proof.descriptor_sha256,
                group.audio.sha256,
                stage.manifest_sha256,
                group.facts.record_count,
                group.audio.packet_count,
                group.audio.page_count,
                group.audio.byte_count,
                group.final_frontier.pending_overflow_size,
                stage.owner_token,
            ),
        )
        connection.executemany(
            "INSERT INTO ready_v2_stage_range(stage_id,range_ordinal,source_id,start_ordinal,record_count,"
            "sequence_start,next_sequence,raw_sha256) VALUES (?,?,?,?,?,?,?,?)",
            (
                (
                    stage.stage_id,
                    index,
                    item.admission.snapshot.source_id,
                    item.start_ordinal,
                    item.record_count,
                    encode_uint64(item.start_sequence),
                    encode_uint64(item.next_sequence),
                    item.raw_sha256,
                )
                for index, item in enumerate(group.slices)
            ),
        )
        connection.execute(
            "INSERT INTO ready_replay_proof(bundle_id,lifecycle,stage_id,owner_token,record_count,records_sha256,"
            "manifest_sha256,page_index,normalization_runs,immutable_metadata,proof_content_sha256,format,"
            "public_order,audio_sha256,packet_count) "
            "VALUES (?,'staging',?,?,?,?,?,?,?,?,?,'omi-audio-v2',?,?,?)",
            (
                stage.artifact_id,
                stage.stage_id,
                stage.owner_token,
                group.facts.record_count,
                proof.records_sha256,
                stage.manifest_sha256,
                proof.page_index,
                proof.packed_runs,
                proof.descriptor,
                reservation.proof_content_sha256,
                encode_uint64(order),
                group.audio.sha256,
                group.audio.packet_count,
            ),
        )
        ready_storage.insert_replay_proof_pages(connection, stage.artifact_id, proof.scratch)
        changed = connection.execute(
            "UPDATE publication_cohort SET lifecycle='staging' WHERE cohort_id=? AND lifecycle='accepted' AND cursor=?",
            (cohort.cohort_id, cohort.cursor),
        )
        if changed.rowcount != 1:
            raise ReadyBundleError("v2 cohort changed before stage intent")
        state.put(
            StateKind.PUBLICATION_CONTRACT,
            PUBLICATION_CONTRACT_ID,
            publication_contract_payload(PublicationContractState(ContractMode.V2_OPEN, order + 1)),
        )
        state.mark_publication_changed()
    return stage


def load_v2_stage(
    audio_store: InternalAudioStore,
    ready_root: Path,
    cohort: TypedCohort,
    page_limit: int,
) -> V2Stage:
    """Reload and verify the active v2 stage intent and its staging replay proof."""
    try:
        with (
            closing(audio_store.state_db.open_connection(read_only=True)) as connection,
            audio_store.state_db.access(connection),
        ):
            rows = _sql_all(
                connection.execute(
                    "SELECT stage_id,group_identity,owned_path,stage_nonce,public_order,artifact_id,config_sha256,"
                    "descriptor,descriptor_sha256,expected_audio_sha256,expected_manifest_sha256,"
                    "expected_physical_count,expected_packet_count,expected_page_count,expected_audio_bytes,"
                    "pending_overflow_size,owner_token,failure_reason FROM ready_v2_output_stage ORDER BY stage_id"
                )
            )
            if len(rows) != 1:
                raise ReadyBundleError("STAGING cohort does not own exactly one v2 stage intent")
            row = rows[0]
            range_rows = _sql_all(
                connection.execute(
                    "SELECT range_ordinal,source_id,start_ordinal,record_count,sequence_start,next_sequence,raw_sha256 "
                    "FROM ready_v2_stage_range WHERE stage_id=? ORDER BY range_ordinal",
                    (row[0],),
                )
            )
    except (OSError, StateDBError, sqlite3.DatabaseError) as error:
        raise_if_sqlite_storage_fault(error)
        raise ReadyBundleError("v2 stage intent is unreadable") from error
    stored = _parse_stored_v2_stage(row, ready_root, cohort)
    slices = _load_v2_stage_slices(cohort, range_rows, page_limit)
    if not slices:
        raise ReadyBundleError("v2 stage has no source ranges")
    group = _rebuild_v2_stage_group(stored, slices, page_limit)
    manifest = canonical_manifest(
        artifact_id=stored.artifact_id,
        order=stored.order,
        audio_sha256=group.audio.sha256,
        projection=group.projection,
    )
    _require_rebuilt_v2_stage(stored, group, manifest)
    stage = V2Stage(
        stored.stage_id,
        stored.identity,
        Path(stored.owned_path),
        stored.artifact_id,
        stored.order,
        stored.nonce,
        stored.descriptor,
        stored.descriptor_sha256,
        manifest,
        stored.manifest_sha256,
        group,
        stored.stage_id,
    )
    _require_v2_staging_proof(audio_store.state_db, stage, page_limit)
    return stage


def _rebuild_v2_stage_group(stored: StoredV2Stage, slices: tuple[TypedSlice, ...], page_limit: int) -> V2PreparedGroup:
    basis = v2_descriptor_basis(stored.descriptor)
    gaps = tuple(
        (left.next_sequence, right.start_sequence)
        for left, right in pairwise(slices)
        if left.next_sequence < right.start_sequence
    )
    facts = BundleFacts(
        slices[0].start_sequence,
        slices[-1].next_sequence,
        sum(item.record_count for item in slices),
        typed_raw_digest(tuple(slices), page_limit),
        gaps,
    )
    projected = _freeze_v2_public_projection(slices, page_limit, basis[0], basis[1])
    if projected[1] != basis[2] or projected[2] != basis[3]:
        raise ReadyBundleError("v2 stage frozen projection changed")
    provisional = V2PreparedGroup(
        slices,
        facts,
        basis[3],
        projected[0],
        V2AudioDigest(stored.packet_count, stored.page_count, stored.audio_bytes, stored.audio_sha256),
        stored.config_sha256,
        basis[0],
        basis[1],
        basis[2],
    )
    actual_audio = hash_v2_audio(_v2_packets_from_frozen(provisional, page_limit))
    return replace(provisional, audio=actual_audio)


def _require_rebuilt_v2_stage(stored: StoredV2Stage, group: V2PreparedGroup, manifest: bytes) -> None:
    expected = (
        stored.physical_count,
        stored.packet_count,
        stored.page_count,
        stored.audio_bytes,
        stored.pending_overflow,
        stored.config_sha256,
        stored.descriptor,
        stored.audio_sha256,
        stored.manifest_sha256,
    )
    actual = (
        group.facts.record_count,
        group.audio.packet_count,
        group.audio.page_count,
        group.audio.byte_count,
        group.final_frontier.pending_overflow_size,
        v2_config_sha256(),
        _v2_descriptor(group),
        group.audio.sha256,
        sha256(manifest).hexdigest(),
    )
    if actual != expected:
        raise ReadyBundleError("v2 stage frozen output changed")


def _parse_stored_v2_stage(row: tuple[object, ...], ready_root: Path, cohort: TypedCohort) -> StoredV2Stage:
    if len(row) != _V2_STAGE_ROW_COLUMNS or row[17] == _DURABILITY_IO_FAILURE:
        raise ReadyBundleError("v2 stage is blocked by a recorded durability I/O failure")
    if not all(
        (
            isinstance(row[0], str),
            isinstance(row[1], str),
            isinstance(row[2], str),
            isinstance(row[3], bytes),
            len(cast(bytes, row[3])) == _V2_NONCE_BYTES,
            isinstance(row[4], bytes),
            is_sha256(row[5]),
            is_sha256(row[6]),
            isinstance(row[7], bytes),
            is_sha256(row[8]),
            is_sha256(row[9]),
            is_sha256(row[10]),
            type(row[11]) is int,
            type(row[12]) is int,
            type(row[13]) is int,
            type(row[14]) is int,
            row[15] is None or type(row[15]) is int,
            row[16] == row[0],
            row[17] is None,
        )
    ):
        raise ReadyBundleError("v2 stage ownership is invalid")
    stored = StoredV2Stage(
        cast(str, row[0]),
        cast(str, row[1]),
        cast(str, row[2]),
        cast(bytes, row[3]),
        decode_uint64(cast(bytes, row[4])),
        cast(str, row[5]),
        cast(str, row[6]),
        cast(bytes, row[7]),
        cast(str, row[8]),
        cast(str, row[9]),
        cast(str, row[10]),
        cast(int, row[11]),
        cast(int, row[12]),
        cast(int, row[13]),
        cast(int, row[14]),
        cast(int | None, row[15]),
    )
    expected_identity = f"{cohort.cohort_id}:{cohort.cursor}:{stored.artifact_id}"
    expected_path = ready_root / f".{stored.artifact_id}.{stored.stage_id[:16]}.stage"
    derived_artifact = derive_artifact_id(
        stage_nonce=stored.nonce,
        order=stored.order,
        config_sha256=stored.config_sha256,
        descriptor_sha256=stored.descriptor_sha256,
    )
    if not all(
        (
            stored.identity == expected_identity,
            stored.stage_id == sha256(stored.identity.encode()).hexdigest(),
            stored.owned_path == str(expected_path),
            stored.artifact_id == derived_artifact,
            sha256(stored.descriptor).hexdigest() == stored.descriptor_sha256,
        )
    ):
        raise ReadyBundleError("v2 stage immutable identity changed")
    return stored


def _load_v2_stage_slices(
    cohort: TypedCohort,
    range_rows: tuple[tuple[object, ...], ...],
    page_limit: int,
) -> tuple[TypedSlice, ...]:
    by_source = {item.snapshot.source_id: item for item in cohort.admissions}
    slices: list[TypedSlice] = []
    for expected_ordinal, raw in enumerate(range_rows):
        if len(raw) != _V2_STAGE_RANGE_COLUMNS:
            raise ReadyBundleError("v2 stage source ranges are invalid")
        if not all(
            (
                raw[0] == expected_ordinal,
                isinstance(raw[1], str),
                raw[1] in by_source,
                type(raw[2]) is int,
                type(raw[3]) is int,
                isinstance(raw[4], bytes),
                isinstance(raw[5], bytes),
                is_sha256(raw[6]),
            )
        ):
            raise ReadyBundleError("v2 stage source ranges are invalid")
        item = typed_slice(by_source[cast(str, raw[1])], cast(int, raw[2]), cast(int, raw[3]), page_limit)
        if (item.start_sequence, item.next_sequence, item.raw_sha256) != (
            decode_uint64(cast(bytes, raw[4])),
            decode_uint64(cast(bytes, raw[5])),
            raw[6],
        ):
            raise ReadyBundleError("v2 stage source range changed")
        slices.append(item)
    return tuple(slices)


def _require_v2_staging_proof(state_db: StateDB, stage: V2Stage, page_limit: int) -> None:
    runs = _v2_normalization_runs(stage.group, page_limit)
    packed_runs = pack_normalization_runs(runs, record_count=stage.group.facts.record_count)
    normalized_digest = sha256()
    try:
        with closing(state_db.open_connection(read_only=True)) as connection, state_db.access(connection):
            root = _sql_one(
                connection.execute(
                    "SELECT lifecycle,stage_id,owner_token,record_count,records_sha256,manifest_sha256,page_index,"
                    "normalization_runs,immutable_metadata,proof_content_sha256,format,public_order,audio_sha256,"
                    "packet_count FROM ready_replay_proof WHERE bundle_id=?",
                    (stage.artifact_id,),
                )
            )
            pages = _sql_all(
                connection.execute(
                    "SELECT page_ordinal,first_record_index,record_count,hashes,page_sha256 "
                    "FROM ready_replay_proof_page WHERE bundle_id=? ORDER BY page_ordinal",
                    (stage.artifact_id,),
                )
            )
    except (OSError, StateDBError, sqlite3.DatabaseError) as error:
        raise_if_sqlite_storage_fault(error)
        raise ReadyDurabilityFatalError("v2 staging replay proof is unreadable") from error
    if root is None or len(root) != V2_REPLAY_PROOF_COLUMNS:
        raise ReadyDurabilityFatalError("v2 staging replay proof is missing")
    page_index = root[6]
    records_sha256 = root[4]
    if not isinstance(page_index, bytes) or not isinstance(records_sha256, str):
        raise ReadyDurabilityFatalError("v2 staging replay proof is invalid")
    try:
        index = unpack_page_index(page_index, record_count=stage.group.facts.record_count)
        expected_hashes = validated_v2_stage_hashes(pages, index)
        normalized = _v2_normalized_records(stage.group, page_limit, runs)
        for record, expected_hash in zip(normalized, expected_hashes, strict=True):
            normalized_digest.update(record)
            if not hmac.compare_digest(record_sha256(record), expected_hash):
                raise ValueError
    except (IndexError, TypeError, ValueError) as error:
        raise ReadyDurabilityFatalError("v2 staging replay proof pages are corrupt") from error
    content_sha256 = ready_storage.v2_proof_content_sha256(
        V2ProofContent(
            stage.artifact_id,
            stage.order,
            stage.group.audio.sha256,
            stage.manifest_sha256,
            normalized_digest.hexdigest(),
            stage.group.facts.record_count,
            stage.group.audio.packet_count,
            stage.group.projection_sha256,
            page_index,
            packed_runs,
            stage.descriptor,
        )
    )
    expected = (
        "staging",
        stage.stage_id,
        stage.owner_token,
        stage.group.facts.record_count,
        normalized_digest.hexdigest(),
        stage.manifest_sha256,
        page_index,
        packed_runs,
        stage.descriptor,
        content_sha256,
        "omi-audio-v2",
        encode_uint64(stage.order),
        stage.group.audio.sha256,
        stage.group.audio.packet_count,
    )
    if tuple(root) != expected:
        raise ReadyDurabilityFatalError("v2 staging replay proof root is corrupt")


def validated_v2_stage_hashes(
    pages: tuple[tuple[object, ...], ...],
    index: tuple[tuple[int, int, bytes], ...],
) -> tuple[bytes, ...]:
    """Validate and extract per-record hashes from ordered replay proof pages."""
    expected_hashes: list[bytes] = []
    for ordinal, raw in enumerate(pages):
        if len(raw) != _REPLAY_PROOF_PAGE_COLUMNS or raw[0] != ordinal:
            raise ValueError
        page = ProofPage(cast(int, raw[1]), cast(int, raw[2]), cast(bytes, raw[3]), cast(bytes, raw[4]))
        hashes = validate_proof_page(page, expected_first_record_index=index[ordinal][0])
        if (page.record_count, page.page_sha256) != (index[ordinal][1], index[ordinal][2]):
            raise ValueError
        expected_hashes.extend(hashes)
    return tuple(expected_hashes)


def require_v2_stage_frontier(audio_store: InternalAudioStore, stage: V2Stage) -> None:
    """Verify the stage's initial frontier and physical continuation marker still match durable state."""
    initial = stage.group.initial_frontier
    ordinary = None if initial is None else replace(initial, physical_marker=None)
    if ordinary != v2_frontier(audio_store.state_db):
        typed_fail_stop(audio_store, "v2 stage frontier differs from committed frontier")
    expected = physical_boundary_frontier(audio_store.state_db, ordinary, stage.group.slices)
    if initial != expected:
        typed_fail_stop(audio_store, "v2 physical continuation proof changed")
    require_slices_after_v2_frontier(stage.group.slices, initial)


def physical_boundary_frontier(
    state_db: StateDB, frontier: V2Frontier | None, slices: tuple[TypedSlice, ...]
) -> V2Frontier | None:
    """Attach any ordered or physical continuation boundary marker to the preceding v2 frontier."""
    if frontier is None or not slices:
        return frontier
    first = slices[0]
    if first.start_sequence <= frontier.sequence:
        return frontier
    with closing(state_db.open_connection(read_only=True)) as connection, state_db.access(connection):
        connection.execute("BEGIN")
        ordered_marker = ordered_physical_boundary(connection, first.admission.snapshot.source_id, frontier.sequence)
        if ordered_marker is not None:
            return replace(frontier, physical_marker=ordered_marker)
        replay_marker = ordered_replay_boundary(connection, first.admission.snapshot.source_id, frontier.sequence)
        if replay_marker is not None:
            return replace(frontier, physical_marker=replay_marker)
        rows = _sql_all(
            connection.execute("SELECT id,payload FROM state WHERE kind=?", (StateKind.PHYSICAL_IMPORT.value,))
        )
        for marker_id, payload in rows:
            document = cast(object, json.loads(cast(str, payload)))
            if not _is_dict(document) or document.get("state") != "published":
                continue
            anchor = document.get("anchor")
            if not _is_dict(anchor) or anchor.get("repeat_source_id") != first.admission.snapshot.source_id:
                continue
            proof = physical_continuation(connection, cast(str, marker_id))
            if proof.repeat_start == first.start_sequence:
                return replace(frontier, physical_marker=proof.marker_id)
    return frontier


def publish_v2_stage(
    audio_store: InternalAudioStore,
    cohort: TypedCohort,
    stage: V2Stage,
    context: V2ResumeContext,
    custody_cache: ReadyCustodyCache | None,
) -> tuple[ReadyBundleResult, ReadyCustodyCache | None]:
    """Materialize files, verify prior custody, commit the stage, and extend the custody cache."""
    result = materialize_v2_stage_with_failure_latch(audio_store, cohort, stage, context.page_limit)
    reusable = custody_cache
    pending = PendingV2Stage(stage.artifact_id, stage.path)
    if reusable is not None:
        ready_custody.require_v2_prior_custody(context.ready_root, audio_store.state_db, reusable, pending)
    commit_v2_stage(audio_store, cohort, stage, result, context.page_limit)
    if reusable is not None:
        published = PublishedV2Artifact(pending, result, _v2_ledger_entry(stage, result.records_sha256))
        reusable = ready_custody.extend_v2_custody(context.ready_root, audio_store.state_db, reusable, published)
    return result, reusable


def materialize_v2_stage(stage: V2Stage, page_limit: int) -> ReadyBundleResult:
    """Write and fsync v2 audio and manifest files into the ready directory."""
    destination = ready_storage.materialize_v2_files(
        stage.path,
        stage.artifact_id,
        lambda path, require_name: require_v2_destination(path, stage, require_name=require_name),
        lambda: _write_v2_stage(stage, page_limit),
    )
    return ReadyBundleResult(
        stage.artifact_id,
        destination,
        stage.group.facts.next_sequence,
        stage.group.facts.record_count,
        _v2_stage_records_sha256(stage, page_limit),
    )


def materialize_v2_stage_with_failure_latch(
    audio_store: InternalAudioStore,
    cohort: TypedCohort,
    stage: V2Stage,
    page_limit: int,
) -> ReadyBundleResult:
    """Materialize a v2 stage and verify its staging proof, latching EIO failures durably."""
    try:
        result = materialize_v2_stage(stage, page_limit)
        _require_v2_staging_proof(audio_store.state_db, stage, page_limit)
        return result
    except OSError as error:
        if error.errno != errno.EIO:
            raise
        _latch_v2_durability_failure(audio_store, cohort, stage)
        raise ReadyBundleError("v2 stage is blocked by a recorded durability I/O failure") from error


def _latch_v2_durability_failure(audio_store: InternalAudioStore, cohort: TypedCohort, stage: V2Stage) -> None:
    try:
        with audio_store.publication_transaction() as (state, connection):
            cohort_row = _sql_one(
                connection.execute(
                    "SELECT lifecycle,cursor FROM publication_cohort WHERE cohort_id=?", (cohort.cohort_id,)
                )
            )
            stage_row = _sql_one(
                connection.execute(
                    "SELECT group_identity,owned_path,owner_token,failure_reason FROM ready_v2_output_stage "
                    "WHERE stage_id=?",
                    (stage.stage_id,),
                )
            )
            expected = (stage.group_identity, str(stage.path), stage.owner_token)
            if cohort_row != ("staging", cohort.cursor) or stage_row is None or tuple(stage_row)[:3] != expected:
                raise ReadyDurabilityFatalError("v2 durability failure could not be attached to its stage")
            if stage_row[3] == _DURABILITY_IO_FAILURE:
                return
            if stage_row[3] is not None:
                raise ReadyDurabilityFatalError("v2 durability failure encountered an invalid stage latch")
            changed = connection.execute(
                "UPDATE ready_v2_output_stage SET failure_reason=? WHERE stage_id=? AND group_identity=? "
                "AND owned_path=? AND owner_token=? AND failure_reason IS NULL",
                (_DURABILITY_IO_FAILURE, stage.stage_id, *expected),
            )
            if changed.rowcount != 1:
                raise ReadyDurabilityFatalError("v2 durability failure latch lost its compare-and-swap")
            state.mark_publication_changed()
    except FatalInternalAudioStorageError:
        raise
    except Exception as error:
        if _v2_durability_failure_is_latched(audio_store, cohort, stage):
            return
        raise ReadyDurabilityFatalError("v2 durability failure could not be recorded") from error


def _v2_durability_failure_is_latched(audio_store: InternalAudioStore, cohort: TypedCohort, stage: V2Stage) -> bool:
    try:
        with (
            closing(audio_store.state_db.open_connection(read_only=True)) as connection,
            audio_store.state_db.access(connection),
        ):
            row = _sql_one(
                connection.execute(
                    "SELECT p.lifecycle,p.cursor,s.group_identity,s.owned_path,s.owner_token,s.failure_reason "
                    "FROM publication_cohort AS p JOIN ready_v2_output_stage AS s ON s.stage_id=? "
                    "WHERE p.cohort_id=?",
                    (stage.stage_id, cohort.cohort_id),
                )
            )
    except (OSError, StateDBError, sqlite3.DatabaseError, TransientInternalAudioStorageError) as error:
        raise_if_sqlite_corrupt(error)
        return False
    return row == (
        "staging",
        cohort.cursor,
        stage.group_identity,
        str(stage.path),
        stage.owner_token,
        _DURABILITY_IO_FAILURE,
    )


def _write_v2_stage(stage: V2Stage, page_limit: int) -> None:
    stage.path.mkdir(mode=_READY_DIRECTORY_CREATE_MODE)
    ready_storage.require_operator_ready_directory(stage.path)
    audio_path = stage.path / _V2_AUDIO_NAME
    try:
        write_v2_audio(audio_path, _v2_packets_from_frozen(stage.group, page_limit), stage.group.audio)
    except ValueError as error:
        raise ReadyBundleError("v2 audio changed while staging") from error
    audio_path.chmod(_READY_FILE_MODE)
    ready_storage.sync_regular_file(audio_path)
    ready_storage.write_file(stage.path / _MANIFEST_NAME, stage.manifest)
    ready_storage.sync_directory(stage.path)


def require_v2_destination(path: Path, stage: V2Stage, *, require_name: bool = True) -> None:
    """Verify the materialized ready artifact directory has exact files, permissions, and digests."""
    if (
        path.is_symlink()
        or not path.is_dir()
        or (require_name and path.name != stage.artifact_id)
        or {item.name for item in path.iterdir()} != {_V2_AUDIO_NAME, _MANIFEST_NAME}
    ):
        raise ReadyBundleError("v2 ready artifact inventory is invalid")
    audio_path = path / _V2_AUDIO_NAME
    manifest_path = path / _MANIFEST_NAME
    if any(item.is_symlink() or not item.is_file() for item in (audio_path, manifest_path)):
        raise ReadyBundleError("v2 ready artifact inventory is unsafe")
    ready_storage.require_v2_operator_access(path)
    if (
        ready_storage.digest(audio_path) != stage.group.audio.sha256
        or ready_storage.digest(manifest_path) != stage.manifest_sha256
    ):
        raise ReadyBundleError("v2 ready artifact changed")


def _v2_stage_records_sha256(stage: V2Stage, page_limit: int) -> str:
    digest = sha256()
    runs = _v2_normalization_runs(stage.group, page_limit)
    for record in _v2_normalized_records(stage.group, page_limit, runs):
        digest.update(record)
    return digest.hexdigest()


def _v2_ledger_entry(stage: V2Stage, records_sha256: str) -> dict[str, object]:
    entry = ledger_entry(
        records_sha256,
        "ready",
        stage.group.facts,
        tuple((item.start_sequence, item.next_sequence, item.raw_sha256) for item in stage.group.slices),
    )
    entry.update(
        format="omi-audio-v2",
        order=stage.order,
        audio_sha256=stage.group.audio.sha256,
        audio_bytes=stage.group.audio.byte_count,
        manifest_sha256=stage.manifest_sha256,
        manifest_bytes=len(stage.manifest),
        packet_count=stage.group.audio.packet_count,
    )
    return entry


def commit_v2_stage(
    audio_store: InternalAudioStore,
    cohort: TypedCohort,
    stage: V2Stage,
    result: ReadyBundleResult,
    page_limit: int,
) -> None:
    """Commit a materialized v2 stage to the ledger, frontier, cohort, and source coverage."""
    _require_v2_staging_proof(audio_store.state_db, stage, page_limit)
    progress = typed_member_progress(cohort, stage.group.facts)
    all_complete = all(
        item.new_cursor == admission.admitted_count for item, admission in zip(progress, cohort.admissions, strict=True)
    )
    coverage = typed_coverage_proposals(audio_store, cohort.admissions, progress)
    entry = _v2_ledger_entry(stage, result.records_sha256)
    proposal = V2Commit(cohort, stage, entry, progress, coverage, all_complete)
    for attempt in range(2):
        try:
            commit_v2_stage_once(audio_store, proposal)
            return
        except (InternalAudioStoreError, sqlite3.DatabaseError, TransientInternalAudioStorageError) as error:
            raise_if_sqlite_corrupt(error)
            state = inspect_v2_commit(audio_store, proposal, result.path)
            if state == "proposed":
                return
            if state == "old" and attempt == 0:
                continue
            if state == "old":
                raise_if_sqlite_storage_fault(error)
                raise ReadyBundleError("v2 final commit was rolled back") from error
            typed_fail_stop(audio_store, "ambiguous v2 final commit has a third state")
    raise AssertionError("unreachable")


def inspect_v2_commit(audio_store: InternalAudioStore, proposal: V2Commit, destination: Path) -> str:
    """Classify an ambiguous v2 final commit outcome as 'old', 'proposed', or 'third'."""
    cohort, stage = proposal.cohort, proposal.stage
    try:
        require_v2_destination(destination, stage)
        entry = audio_store.state_db.get(StateKind.READY_PUBLICATION, stage.artifact_id)
        frontier = audio_store.state_db.get(StateKind.PUBLICATION_V2_FRONTIER, "current")
        with (
            closing(audio_store.state_db.open_connection(read_only=True)) as connection,
            audio_store.state_db.access(connection),
        ):
            cohort_row = _sql_one(
                connection.execute(
                    "SELECT lifecycle,cursor FROM publication_cohort WHERE cohort_id=?", (cohort.cohort_id,)
                )
            )
            stage_row = _sql_one(
                connection.execute(
                    "SELECT group_identity,owned_path,owner_token,failure_reason FROM ready_v2_output_stage "
                    "WHERE stage_id=?",
                    (stage.stage_id,),
                )
            )
            proof = _sql_one(
                connection.execute(
                    "SELECT lifecycle,stage_id,owner_token FROM ready_replay_proof WHERE bundle_id=?",
                    (stage.artifact_id,),
                )
            )
            member_rows = _sql_all(
                connection.execute(
                    "SELECT member_ordinal,cursor FROM publication_cohort_member WHERE cohort_id=? "
                    "ORDER BY member_ordinal",
                    (cohort.cohort_id,),
                )
            )
    except (
        OSError,
        ReadyBundleError,
        StateDBError,
        sqlite3.DatabaseError,
        TransientInternalAudioStorageError,
    ) as error:
        raise_if_sqlite_corrupt(error)
        return "third"
    source_states = tuple(
        ready_admission.typed_source_coverage_state(audio_store, item.source_id) for item in proposal.coverage
    )
    stage_custody = (
        StageCustody.ABSENT
        if stage_row is None
        else StageCustody.OWNED
        if stage_row == (stage.group_identity, str(stage.path), stage.owner_token, None)
        else StageCustody.CONFLICTING
    )
    evidence = CommitEvidence(
        entry=entry,
        frontier=frontier,
        cohort=None if cohort_row is None else CohortFact(cast(str, cohort_row[0]), cast(int, cohort_row[1])),
        members=tuple(MemberCursor(cast(int, row[0]), cast(int, row[1])) for row in member_rows),
        proof=None if proof is None else ProofFact(cast(str, proof[0]), cast(str, proof[1]), cast(str, proof[2])),
        stage=stage_custody,
        sources=source_states,
    )
    expectation = CommitExpectation(
        entry=proposal.entry,
        old_frontier=(
            None
            if stage.group.initial_frontier is None
            else ready_admission.v2_frontier_payload(replace(stage.group.initial_frontier, physical_marker=None))
        ),
        proposed_frontier=ready_admission.v2_frontier_payload(stage.group.final_frontier),
        old_cohort_cursor=cohort.cursor,
        complete=proposal.all_complete,
        old_members=tuple(MemberCursor(item.member_ordinal, item.old_cursor) for item in proposal.progress),
        proposed_members=tuple(MemberCursor(item.member_ordinal, item.new_cursor) for item in proposal.progress),
        stage_id=stage.stage_id,
        owner=stage.owner_token,
        sources=tuple(SourceExpectation(item.old, item.proposed) for item in proposal.coverage),
    )
    return classify_commit(evidence, expectation)


def commit_v2_stage_once(audio_store: InternalAudioStore, proposal: V2Commit) -> None:
    """Execute the single atomic transaction committing one materialized v2 stage."""
    stage = proposal.stage
    with audio_store.publication_transaction() as (state, connection):
        _require_v2_commit_ownership(state, connection, proposal)
        _activate_v2_commit_proof(connection, stage)
        _publish_v2_commit_ledger(state, proposal)
        _record_ordered_successor(state, proposal)
        _record_ordered_replay_successors(state, connection, proposal)
        if proposal.all_complete:
            _record_completed_physical_continuation(state, connection, proposal)
        _advance_v2_commit_members(connection, proposal)
        apply_typed_coverage(connection, proposal.coverage)
        _finish_v2_commit(connection, proposal)
        state.mark_publication_changed()


def _record_ordered_successor(state: StateTransaction, proposal: V2Commit) -> None:
    initial = proposal.stage.group.initial_frontier
    if initial is None or initial.physical_marker is None:
        return
    marker = state.get(StateKind.PHYSICAL_IMPORT, initial.physical_marker)
    if marker is None or "ordering" not in marker:
        return
    predecessor = marker.get("artifact_id")
    if not isinstance(predecessor, str):
        raise ReadyBundleError("ordered successor predecessor is invalid")
    receipt: dict[str, object] = {"physical_artifact": predecessor, "successor_artifact": proposal.stage.artifact_id}
    existing = state.get(StateKind.ORDERED_SUCCESSOR, initial.physical_marker)
    if existing is not None and existing != receipt:
        raise ReadyBundleError("ordered successor receipt conflicts")
    if existing is None:
        state.put(StateKind.ORDERED_SUCCESSOR, initial.physical_marker, receipt)


def _record_ordered_replay_successors(
    state: StateTransaction, connection: sqlite3.Connection, proposal: V2Commit
) -> None:
    order = cast(int, proposal.entry["order"])
    start = proposal.stage.group.slices[0].start_sequence
    for source_id in completed_ordered_replays(connection):
        replay = state.get(StateKind.ORDERED_FULL_REPLAY, source_id)
        if replay is None or type(replay.get("source_start")) is not int or start <= cast(int, replay["source_start"]):
            continue
        predecessor = replay.get("predecessor_artifact")
        if not isinstance(predecessor, str):
            raise ReadyBundleError("ordered replay predecessor is invalid")
        entry = state.get(StateKind.READY_PUBLICATION, predecessor)
        if entry is None or entry.get("order") != order - 1:
            continue
        receipt: dict[str, object] = {
            "predecessor_artifact": predecessor,
            "successor_artifact": proposal.stage.artifact_id,
        }
        old = state.get(StateKind.ORDERED_REPLAY_SUCCESSOR, source_id)
        if old is not None and old != receipt:
            raise ReadyBundleError("ordered replay successor receipt conflicts")
        if old is None:
            state.put(StateKind.ORDERED_REPLAY_SUCCESSOR, source_id, receipt)


def _record_completed_physical_continuation(
    state: StateTransaction, connection: sqlite3.Connection, proposal: V2Commit
) -> None:
    if len(proposal.cohort.admissions) != 1:
        return
    source_id = proposal.cohort.admissions[0].snapshot.source_id
    permit = find_physical_continuation(connection, frozenset({source_id}))
    if permit is None:
        return
    receipt: dict[str, object] = {
        "marker_id": permit.marker_id,
        "physical_artifact_id": permit.artifact_id,
        "repeat_id": permit.repeat_id,
        "repeat_sha256": permit.repeat_sha256,
        "repeat_start": permit.repeat_start,
        "repeat_end": permit.repeat_end,
        "last_artifact_id": proposal.stage.artifact_id,
    }
    receipt["receipt_sha256"] = sha256(canonical_json(receipt)).hexdigest()
    state.put(StateKind.PHYSICAL_CONTINUATION, permit.marker_id, receipt)


def _activate_v2_commit_proof(connection: sqlite3.Connection, stage: V2Stage) -> None:
    activated = connection.execute(
        "UPDATE ready_replay_proof SET lifecycle='active' WHERE bundle_id=? AND lifecycle='staging' "
        "AND stage_id=? AND owner_token=?",
        (stage.artifact_id, stage.stage_id, stage.owner_token),
    )
    if activated.rowcount != 1:
        raise ReadyDurabilityFatalError("v2 private replay proof activation changed")


def _publish_v2_commit_ledger(state: StateTransaction, proposal: V2Commit) -> None:
    stage = proposal.stage
    state.put(StateKind.READY_PUBLICATION, stage.artifact_id, proposal.entry)
    frontier_payload = state.get(StateKind.READY_PUBLICATION, "frontier")
    if frontier_payload is None:
        old_frontier = 0
    elif set(frontier_payload) == {"value"} and type(frontier_payload["value"]) is int:
        old_frontier = cast(int, frontier_payload["value"])
    else:
        raise ReadyBundleError("ready publication frontier is invalid")
    state.put(
        StateKind.READY_PUBLICATION,
        "frontier",
        {"value": max(old_frontier, stage.group.facts.next_sequence)},
    )
    state.put(
        StateKind.PUBLICATION_V2_FRONTIER, "current", ready_admission.v2_frontier_payload(stage.group.final_frontier)
    )


def _advance_v2_commit_members(connection: sqlite3.Connection, proposal: V2Commit) -> None:
    cohort = proposal.cohort
    for item in proposal.progress:
        if not advance_cohort_member_cursor(connection, cohort.cohort_id, item):
            raise ReadyBundleError("v2 cohort member changed before final commit")


def advance_cohort_member_cursor(connection: sqlite3.Connection, cohort_id: str, item: MemberProgress) -> bool:
    """Compare-and-swap one publication_cohort_member cursor forward."""
    changed = connection.execute(
        "UPDATE publication_cohort_member SET cursor=? WHERE cohort_id=? AND member_ordinal=? AND cursor=?",
        (item.new_cursor, cohort_id, item.member_ordinal, item.old_cursor),
    )
    return changed.rowcount == 1


def _finish_v2_commit(connection: sqlite3.Connection, proposal: V2Commit) -> None:
    stage = proposal.stage
    connection.execute("DELETE FROM ready_v2_output_stage WHERE stage_id=?", (stage.stage_id,))
    _advance_v2_commit_cohort(connection, proposal)


def _require_v2_commit_ownership(
    state: StateTransaction,
    connection: sqlite3.Connection,
    proposal: V2Commit,
) -> None:
    cohort, stage = proposal.cohort, proposal.stage
    row = _sql_one(
        connection.execute("SELECT lifecycle,cursor FROM publication_cohort WHERE cohort_id=?", (cohort.cohort_id,))
    )
    if row != ("staging", cohort.cursor):
        raise ReadyBundleError("v2 cohort changed before final commit")
    stage_row = _sql_one(
        connection.execute(
            "SELECT group_identity,owned_path,owner_token,failure_reason FROM ready_v2_output_stage WHERE stage_id=?",
            (stage.stage_id,),
        )
    )
    if stage_row != (stage.group_identity, str(stage.path), stage.owner_token, None):
        raise ReadyBundleError("v2 stage ownership changed before final commit")
    proof = _sql_one(
        connection.execute(
            "SELECT lifecycle,stage_id,owner_token FROM ready_replay_proof WHERE bundle_id=?",
            (stage.artifact_id,),
        )
    )
    if proof != ("staging", stage.stage_id, stage.owner_token):
        raise ReadyDurabilityFatalError("v2 stage has no complete private replay proof")
    if state.get(StateKind.READY_PUBLICATION, stage.artifact_id) is not None:
        raise ReadyBundleError("v2 artifact identity already exists in the publication ledger")


def _advance_v2_commit_cohort(connection: sqlite3.Connection, proposal: V2Commit) -> None:
    cohort = proposal.cohort
    if proposal.all_complete:
        changed = connection.execute(
            "DELETE FROM publication_cohort WHERE cohort_id=? AND lifecycle='staging' AND cursor=?",
            (cohort.cohort_id, cohort.cursor),
        )
        message = "v2 cohort completion changed before final commit"
    else:
        changed = connection.execute(
            "UPDATE publication_cohort SET lifecycle='accepted',cursor=? WHERE cohort_id=? "
            "AND lifecycle='staging' AND cursor=?",
            (cohort.cursor + 1, cohort.cohort_id, cohort.cursor),
        )
        message = "v2 cohort cursor changed before final commit"
    if changed.rowcount != 1:
        raise ReadyBundleError(message)


def typed_member_progress(cohort: TypedCohort, facts: BundleFacts) -> tuple[MemberProgress, ...]:
    """Compute updated per-member cursors after covering facts."""
    runs = physical_runs(facts)
    result: list[MemberProgress] = []
    for admission in cohort.admissions:
        if admission.member_ordinal is None:
            raise ReadyBundleError("typed cohort member is missing its ordinal")
        absolute = admission.snapshot.sequence_start + admission.cursor
        limit = admission.snapshot.sequence_start + admission.admitted_count
        for start, end in runs:
            if end <= absolute:
                continue
            if start > absolute:
                break
            absolute = min(limit, max(absolute, end))
            if absolute == limit:
                break
        result.append(
            MemberProgress(
                admission.member_ordinal,
                admission.cursor,
                absolute - admission.snapshot.sequence_start,
            )
        )
    return tuple(result)


def typed_coverage_proposals(
    audio_store: InternalAudioStore,
    admissions: tuple[TypedAdmission, ...],
    progress: tuple[MemberProgress, ...],
) -> tuple[SourceCoverage, ...]:
    """Build coverage transition proposals for every cohort member reaching its admitted count."""
    proposals: list[SourceCoverage] = []
    try:
        with (
            closing(audio_store.state_db.open_connection(read_only=True)) as connection,
            audio_store.state_db.access(connection),
        ):
            for item, admission in zip(progress, admissions, strict=True):
                if item.old_cursor == admission.admitted_count or item.new_cursor != admission.admitted_count:
                    continue
                proposals.append(typed_coverage_proposal(connection, admission))
    except (OSError, StateDBError, sqlite3.DatabaseError) as error:
        raise_if_sqlite_storage_fault(error)
        raise ReadyBundleError("typed coverage state is unreadable") from error
    return tuple(proposals)

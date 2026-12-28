"""Authenticated v2 ready custody: active replay proofs, ready sources and reusable caches."""

from __future__ import annotations

import json
import os
import sqlite3
from collections.abc import Callable, Mapping
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import cast

from omi_collector.json_type_guards import is_dict as _is_dict
from omi_collector.json_type_guards import is_mapping as _is_mapping

from ..domain.clock_state import ClockState, ClockStateError
from ..domain.replay_proof import NormalizationRun, unpack_normalization_runs, unpack_page_index
from . import ready_storage
from .collector_state_db import StateDB, StateDBError, StateKind, raise_if_sqlite_storage_fault
from .internal_audio_store import decode_uint64
from .ready_ledger import (
    UINT64_MAX,
    BundleFacts,
    ReadyBundleError,
    V2Frontier,
    canonical_json,
    entry_count,
    entry_facts,
    is_sha256,
    read_ledger,
    sql_all,
    v2_byte_span_projection,
    v2_frontier_from_payload,
)
from .salvage_projection import SALVAGE_PROOF_FORMAT, salvage_leg_from_payload, salvage_proof_root
from .staging_contract import FatalInternalAudioStorageError

V2_REPLAY_PROOF_COLUMNS = 14
_UINT64_BYTES = 8
_UINT32_MAX = (1 << 32) - 1


class ReadyDurabilityFatalError(FatalInternalAudioStorageError):
    """A READY durability failure could not be recorded safely."""


@dataclass(frozen=True, slots=True)
class ReadyBundleResult:
    """One ready bundle made durable during this call."""

    bundle_id: str
    path: Path
    next_sequence: int | None
    record_count: int
    records_sha256: str


SourceRevision = tuple[tuple[str, int, int, int, int, int, int], ...]


def source_revision(*roots: Path, extras: tuple[Path, ...] = ()) -> SourceRevision:
    """Return cheap filesystem identity for publication inputs, without opening payloads."""
    entries: list[tuple[str, int, int, int, int, int, int]] = []
    for root in (*roots, *extras):
        paths = (root, *root.iterdir()) if root.is_dir() else (root,)
        for path in paths:
            try:
                info = path.lstat()
            except FileNotFoundError:
                continue
            entries.append(
                (str(path), info.st_dev, info.st_ino, info.st_mode, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
            )
            if path.is_dir() and not path.is_symlink():
                for child in path.iterdir():
                    try:
                        child_info = child.lstat()
                    except FileNotFoundError:
                        continue
                    entries.append(
                        (
                            str(child),
                            child_info.st_dev,
                            child_info.st_ino,
                            child_info.st_mode,
                            child_info.st_size,
                            child_info.st_mtime_ns,
                            child_info.st_ctime_ns,
                        )
                    )
    return tuple(sorted(entries))


@dataclass(frozen=True, slots=True)
class ReadySource:
    """A validated ready bundle used only to compare replayed payloads."""

    result: ReadyBundleResult
    facts: BundleFacts
    time_ranges: tuple[Mapping[str, object], ...]


@dataclass(frozen=True, slots=True)
class ReplayProof:
    bundle_id: str
    lifecycle: str
    stage_id: str
    owner_token: str
    record_count: int
    records_sha256: str
    manifest_sha256: str
    page_index: bytes
    normalization_runs: bytes
    immutable_metadata: bytes
    proof_content_sha256: str
    index: tuple[tuple[int, int, bytes], ...]
    runs: tuple[NormalizationRun, ...]


@dataclass(frozen=True, slots=True)
class TypedReadyCustody:
    state_db: StateDB
    active: tuple[ReadySource, ...]
    entries: dict[str, dict[str, object]]
    proofs: dict[str, ReplayProof]


@dataclass(frozen=True, slots=True)
class ReadyCustodyCache:
    """Authenticated ready custody reusable while its complete identity is unchanged."""

    revision: SourceRevision
    proof_revision: tuple[tuple[object, ...], ...]
    custody: TypedReadyCustody


@dataclass(frozen=True, slots=True)
class PendingV2Stage:
    """The identity of a v2 stage whose artifact is being published into ready custody."""

    artifact_id: str
    path: Path


@dataclass(frozen=True, slots=True)
class PublishedV2Artifact:
    """A committed v2 artifact with the ledger entry its commit must have recorded."""

    stage: PendingV2Stage
    result: ReadyBundleResult
    entry: dict[str, object]


@dataclass(frozen=True, slots=True)
class _V2ActiveProofRow:
    stage_id: str
    owner: str
    record_count: int
    records_sha256: str
    manifest_sha256: str
    page_index: bytes
    packed_runs: bytes
    descriptor: bytes
    content_sha256: str
    order: int
    audio_sha256: str
    packet_count: int


def _visible_children(root: Path) -> tuple[Path, ...]:
    return tuple(path for path in root.iterdir() if not path.name.startswith("."))


def _ready_start(source: ReadySource) -> int:
    return source.facts.start_sequence


def v2_descriptor_basis(
    descriptor: bytes,
) -> tuple[ClockState, V2Frontier | None, V2Frontier | None, str]:
    try:
        value = cast(object, json.loads(descriptor))
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError) as error:
        raise ReadyBundleError("v2 stage descriptor is invalid") from error
    if not _is_dict(value) or canonical_json(value) != descriptor:
        raise ReadyBundleError("v2 stage descriptor is invalid")
    fields = {
        "format",
        "config_sha256",
        "projector",
        "clock_state",
        "physical",
        "sources",
        "record_projection_sha256",
        "initial_frontier",
        "final_frontier",
    }
    if value.get("format") == "omi-audio-v2-private-descriptor-v2":
        fields.add("salvage")
        if not isinstance(value.get("salvage"), list) or not value["salvage"]:
            raise ReadyBundleError("v2 stage descriptor is invalid")
    elif value.get("format") != "omi-audio-v2-private-descriptor-v1":
        raise ReadyBundleError("v2 stage descriptor is invalid")
    if set(value) != fields or value.get("projector") != "public-time-facts-v1":
        raise ReadyBundleError("v2 stage descriptor is invalid")
    initial_value = value.get("initial_frontier")
    final_value = value.get("final_frontier")
    clock_value = value.get("clock_state")
    projection_sha256 = value.get("record_projection_sha256")
    if initial_value is not None and not _is_mapping(initial_value):
        raise ReadyBundleError("v2 stage descriptor frontier is invalid")
    pure_salvage = value.get("format") == "omi-audio-v2-private-descriptor-v2" and value.get("physical") is None
    if (
        (not _is_mapping(final_value) and not (pure_salvage and final_value is None))
        or not _is_dict(clock_value)
        or not is_sha256(projection_sha256)
    ):
        raise ReadyBundleError("v2 stage descriptor frontier is invalid")
    try:
        clock_state = ClockState.from_payload(cast(dict[str, object], clock_value))
    except ClockStateError as error:
        raise ReadyBundleError("v2 stage clock basis is invalid") from error
    initial = None if initial_value is None else v2_frontier_from_payload(initial_value, allow_physical_marker=True)
    final = None if final_value is None else v2_frontier_from_payload(cast(Mapping[str, object], final_value))
    return clock_state, initial, final, cast(str, projection_sha256)


def read_v2_ready_source(
    path: Path, entry: Mapping[str, object], should_defer: Callable[[], bool] | None = None
) -> ReadySource:
    _require_v2_ready_files(path, entry, should_defer)
    facts = entry_facts(entry)
    return ReadySource(
        ReadyBundleResult(
            path.name,
            path,
            facts.next_sequence,
            facts.record_count,
            cast(str, entry["records_sha256"]),
        ),
        facts,
        (),
    )


def _require_v2_ready_files(
    path: Path, entry: Mapping[str, object], should_defer: Callable[[], bool] | None = None
) -> None:
    if (
        path.is_symlink()
        or not path.is_dir()
        or {item.name for item in path.iterdir()}
        != {
            ready_storage.V2_AUDIO_NAME,
            ready_storage.MANIFEST_NAME,
        }
    ):
        raise ReadyBundleError("v2 ready artifact inventory is invalid")
    audio = path / ready_storage.V2_AUDIO_NAME
    manifest = path / ready_storage.MANIFEST_NAME
    if any(item.is_symlink() or not item.is_file() for item in (audio, manifest)):
        raise ReadyBundleError("v2 ready artifact is unsafe")
    ready_storage.require_v2_operator_access(path)
    audio_digest = ready_storage.digest(audio) if should_defer is None else ready_storage.digest(audio, should_defer)
    manifest_digest = (
        ready_storage.digest(manifest) if should_defer is None else ready_storage.digest(manifest, should_defer)
    )
    if audio_digest != entry["audio_sha256"] or manifest_digest != entry["manifest_sha256"]:
        raise ReadyBundleError("v2 ready artifact digest conflicts with its ledger")
    manifest_value = ready_storage.read_json(manifest)
    if not _is_dict(manifest_value) or manifest_value.get("format") != "omi-audio-v2":
        raise ReadyBundleError("v2 ready manifest is invalid")
    if (
        manifest_value.get("id") != path.name
        or manifest_value.get("order") != entry["order"]
        or manifest_value.get("audio_sha256") != entry["audio_sha256"]
        or manifest_value.get("packet_count") != entry["packet_count"]
    ):
        raise ReadyBundleError("v2 ready manifest conflicts with its ledger")


def v2_active_proof(row: tuple[object, ...], artifact_id: str, entry: Mapping[str, object]) -> ReplayProof:
    proof_row = parse_v2_active_proof_row(row, artifact_id)
    projection_sha256 = (
        v2_byte_span_projection(proof_row.descriptor, entry)
        if entry.get("lineage_kind") == "physical_byte_span"
        else v2_descriptor_basis(proof_row.descriptor)[3]
    )
    expected_content = ready_storage.v2_proof_content_sha256(
        ready_storage.V2ProofContent(
            artifact_id,
            proof_row.order,
            proof_row.audio_sha256,
            proof_row.manifest_sha256,
            proof_row.records_sha256,
            proof_row.record_count,
            proof_row.packet_count,
            projection_sha256,
            proof_row.page_index,
            proof_row.packed_runs,
            proof_row.descriptor,
        )
    )
    if (
        proof_row.record_count,
        proof_row.records_sha256,
        proof_row.manifest_sha256,
        proof_row.order,
        proof_row.audio_sha256,
        proof_row.packet_count,
        proof_row.content_sha256,
    ) != (
        entry_count(entry),
        entry["records_sha256"],
        entry["manifest_sha256"],
        entry["order"],
        entry["audio_sha256"],
        entry["packet_count"],
        expected_content,
    ):
        raise ReadyDurabilityFatalError("active v2 replay proof conflicts with its ledger")
    if entry.get("lineage_kind") == "salvage_only":
        descriptor = cast(dict[str, object], json.loads(proof_row.descriptor))
        values = descriptor.get("salvage")
        if not isinstance(values, list):
            raise ReadyDurabilityFatalError("salvage proof descriptor is invalid")
        legs = tuple(salvage_leg_from_payload(item) for item in cast(list[object], values))
        root = salvage_proof_root(legs)
        if (
            (proof_row.record_count, proof_row.records_sha256, proof_row.page_index, proof_row.packed_runs)
            != (len(legs), root.hex(), root, SALVAGE_PROOF_FORMAT)
            or descriptor.get("physical") is not None
            or descriptor.get("sources") != []
        ):
            raise ReadyDurabilityFatalError("salvage proof is invalid")
        return ReplayProof(
            artifact_id,
            "active",
            proof_row.stage_id,
            proof_row.owner,
            proof_row.record_count,
            proof_row.records_sha256,
            proof_row.manifest_sha256,
            proof_row.page_index,
            proof_row.packed_runs,
            proof_row.descriptor,
            proof_row.content_sha256,
            (),
            (),
        )
    index = unpack_page_index(proof_row.page_index, record_count=proof_row.record_count)
    runs = unpack_normalization_runs(proof_row.packed_runs, record_count=proof_row.record_count)
    return ReplayProof(
        artifact_id,
        "active",
        proof_row.stage_id,
        proof_row.owner,
        proof_row.record_count,
        proof_row.records_sha256,
        proof_row.manifest_sha256,
        proof_row.page_index,
        proof_row.packed_runs,
        proof_row.descriptor,
        proof_row.content_sha256,
        index,
        runs,
    )


def parse_v2_active_proof_row(row: tuple[object, ...], artifact_id: str) -> _V2ActiveProofRow:
    if len(row) != V2_REPLAY_PROOF_COLUMNS or row[0] != artifact_id or row[1] != "active":
        raise ReadyDurabilityFatalError("active v2 replay proof is invalid")
    if not all(
        (
            isinstance(row[2], str),
            isinstance(row[3], str),
            type(row[4]) is int,
            isinstance(row[5], str),
            isinstance(row[6], str),
            isinstance(row[7], bytes),
            isinstance(row[8], bytes),
            isinstance(row[9], bytes),
            isinstance(row[10], str),
            isinstance(row[11], bytes) and len(row[11]) == _UINT64_BYTES,
            isinstance(row[12], str),
            type(row[13]) is int,
        )
    ):
        raise ReadyDurabilityFatalError("active v2 replay proof has invalid columns")
    if not 1 <= cast(int, row[4]) <= _UINT32_MAX or not 1 <= cast(int, row[13]) <= UINT64_MAX:
        raise ReadyDurabilityFatalError("active v2 replay proof has invalid counts")
    return _V2ActiveProofRow(
        cast(str, row[2]),
        cast(str, row[3]),
        cast(int, row[4]),
        cast(str, row[5]),
        cast(str, row[6]),
        cast(bytes, row[7]),
        cast(bytes, row[8]),
        cast(bytes, row[9]),
        cast(str, row[10]),
        decode_uint64(cast(bytes, row[11])),
        cast(str, row[12]),
        cast(int, row[13]),
    )


def replay_proof_rows(state_db: StateDB) -> tuple[tuple[object, ...], ...]:
    try:
        with closing(state_db.open_connection(read_only=True)) as connection, state_db.access(connection):
            return sql_all(
                connection.execute(
                    "SELECT bundle_id,lifecycle,stage_id,owner_token,record_count,records_sha256,manifest_sha256,"
                    "page_index,normalization_runs,immutable_metadata,proof_content_sha256,public_order,"
                    "audio_sha256,packet_count,format "
                    "FROM ready_replay_proof ORDER BY bundle_id"
                )
            )
    except (OSError, StateDBError, sqlite3.DatabaseError) as error:
        raise_if_sqlite_storage_fault(error)
        raise ReadyDurabilityFatalError("private replay proof roots are unreadable") from error


def v2_replay_proof_rows(state_db: StateDB) -> tuple[tuple[object, ...], ...]:
    try:
        with closing(state_db.open_connection(read_only=True)) as connection, state_db.access(connection):
            return sql_all(
                connection.execute(
                    "SELECT bundle_id,lifecycle,stage_id,owner_token,record_count,records_sha256,manifest_sha256,"
                    "page_index,normalization_runs,immutable_metadata,proof_content_sha256,public_order,"
                    "audio_sha256,packet_count FROM ready_replay_proof WHERE format='omi-audio-v2' AND lifecycle='active' "
                    "ORDER BY bundle_id"
                )
            )
    except (OSError, StateDBError, sqlite3.DatabaseError) as error:
        raise_if_sqlite_storage_fault(error)
        raise ReadyDurabilityFatalError("active v2 replay proofs are unreadable") from error


def require_v2_prior_custody(
    ready_root: Path, state_db: StateDB, previous: ReadyCustodyCache, stage: PendingV2Stage
) -> None:
    revision = source_revision(ready_root)
    ignored = (str(stage.path), str(ready_root / stage.artifact_id))

    def prior_paths(value: SourceRevision) -> SourceRevision:
        return tuple(
            entry
            for entry in value
            if entry[0] != str(ready_root)
            and not any(entry[0] == path or entry[0].startswith(path + os.sep) for path in ignored)
        )

    root = next((entry for entry in revision if entry[0] == str(ready_root)), None)
    old_root = next((entry for entry in previous.revision if entry[0] == str(ready_root)), None)
    root_identity = None if root is None else root[:4]
    old_root_identity = None if old_root is None else old_root[:4]
    entries = cast(dict[str, object], read_ledger(state_db)["bundles"])
    old_entries = {
        key: value
        for key, value in entries.items()
        if key != stage.artifact_id
        and _is_dict(value)
        and (value.get("format") == "omi-audio-v2" or value.get("state") == "retired")
    }
    proof_rows = tuple(row for row in replay_proof_rows(state_db) if row[0] != stage.artifact_id)
    previous_proofs = tuple(row for row in previous.proof_revision if row[0] != stage.artifact_id)
    if (
        root_identity is None
        or root_identity != old_root_identity
        or prior_paths(revision) != prior_paths(previous.revision)
        or old_entries != previous.custody.entries
        or proof_rows != previous_proofs
    ):
        raise ReadyBundleError("v2 ready custody changed during publication")


def extend_v2_custody(
    ready_root: Path, state_db: StateDB, previous: ReadyCustodyCache, published: PublishedV2Artifact
) -> ReadyCustodyCache:
    """Add one newly committed artifact to authenticated custody."""
    stage, result, expected_entry = published.stage, published.result, published.entry
    require_v2_prior_custody(ready_root, state_db, previous, stage)
    revision = source_revision(ready_root)
    all_entries = cast(dict[str, dict[str, object]], read_ledger(state_db)["bundles"])
    entries = {
        key: value
        for key, value in all_entries.items()
        if value.get("format") == "omi-audio-v2" or value.get("state") == "retired"
    }
    entry = entries.get(stage.artifact_id)
    if entry is None or entry != expected_entry:
        raise ReadyBundleError("v2 committed ledger entry changed")
    source = None if entry.get("lineage_kind") == "salvage_only" else read_v2_ready_source(result.path, entry)
    if source is None:
        _require_v2_ready_files(result.path, entry)
    rows = {cast(str, row[0]): row for row in v2_replay_proof_rows(state_db)}
    if stage.artifact_id not in rows:
        raise ReadyDurabilityFatalError("v2 committed replay proof is missing")
    _require_no_salvage_proof_pages(state_db, {stage.artifact_id: entry})
    try:
        proof = v2_active_proof(rows[stage.artifact_id], stage.artifact_id, entry)
    except (ReadyBundleError, ValueError, TypeError, IndexError) as error:
        raise ReadyDurabilityFatalError("v2 committed replay proof is corrupt") from error
    require_v2_prior_custody(ready_root, state_db, previous, stage)
    proof_revision = replay_proof_rows(state_db)
    if (
        revision != source_revision(ready_root)
        or next((row for row in proof_revision if row[0] == stage.artifact_id), None)
        != (*rows[stage.artifact_id], "omi-audio-v2")
        or state_db.get(StateKind.READY_PUBLICATION, stage.artifact_id) != entry
    ):
        raise ReadyBundleError("v2 ready custody changed during authentication")
    custody = TypedReadyCustody(
        state_db,
        previous.custody.active
        if source is None
        else tuple(sorted((*previous.custody.active, source), key=_ready_start)),
        entries,
        {**previous.custody.proofs, stage.artifact_id: proof},
    )
    return ReadyCustodyCache(revision, proof_revision, custody)


def v2_ready_custody(
    ready_root: Path,
    state_db: StateDB,
    previous: ReadyCustodyCache | None = None,
    should_defer: Callable[[], bool] | None = None,
    *,
    pending: str | None = None,
) -> ReadyCustodyCache:
    ledger = read_ledger(state_db)
    entries = {
        bundle_id: cast(dict[str, object], entry)
        for bundle_id, entry in cast(dict[str, object], ledger["bundles"]).items()
        if _is_dict(entry) and (entry.get("format") == "omi-audio-v2" or entry.get("state") == "retired")
    }
    revision = source_revision(ready_root)
    proof_revision = replay_proof_rows(state_db)
    if (
        previous is not None
        and previous.revision == revision
        and previous.proof_revision == proof_revision
        and previous.custody.entries == entries
    ):
        return previous
    active_ids = {bundle_id for bundle_id, entry in entries.items() if entry["state"] == "ready"}
    paths = tuple(
        sorted((path for path in _visible_children(ready_root) if path.name != pending), key=lambda p: p.name)
    )
    if {path.name for path in paths} != active_ids:
        raise ReadyBundleError("v2 ready files do not match the active publication ledger")
    for path in paths:
        if entries[path.name].get("lineage_kind") in {"physical_byte_span", "salvage_only"}:
            _require_v2_ready_files(path, entries[path.name], should_defer)
    active = tuple(
        sorted(
            (
                read_v2_ready_source(path, entries[path.name], should_defer)
                for path in paths
                if entries[path.name].get("lineage_kind") not in {"physical_byte_span", "salvage_only"}
            ),
            key=_ready_start,
        )
    )
    rows = {cast(str, row[0]): row for row in v2_replay_proof_rows(state_db)}
    if set(rows) != active_ids:
        raise ReadyDurabilityFatalError("active v2 replay proofs do not match the ledger")
    _require_no_salvage_proof_pages(state_db, {key: entries[key] for key in active_ids})
    try:
        proofs = {
            bundle_id: v2_active_proof(rows[bundle_id], bundle_id, entries[bundle_id]) for bundle_id in active_ids
        }
    except (ReadyBundleError, ValueError, TypeError, IndexError) as error:
        raise ReadyDurabilityFatalError("active v2 replay proof is corrupt") from error
    if revision != source_revision(ready_root):
        raise ReadyBundleError("v2 ready custody changed during authentication")
    return ReadyCustodyCache(revision, proof_revision, TypedReadyCustody(state_db, active, entries, proofs))


def _require_no_salvage_proof_pages(state_db: StateDB, entries: Mapping[str, Mapping[str, object]]) -> None:
    salvage_ids = {key for key, entry in entries.items() if entry.get("lineage_kind") == "salvage_only"}
    if not salvage_ids:
        return
    with closing(state_db.open_connection(read_only=True)) as connection, state_db.access(connection):
        rows = sql_all(connection.execute("SELECT DISTINCT bundle_id FROM ready_replay_proof_page"))
    if any(row[0] in salvage_ids for row in rows):
        raise ReadyDurabilityFatalError("salvage proof has numbered pages")

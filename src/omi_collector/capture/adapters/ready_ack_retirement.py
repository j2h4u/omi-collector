"""Validate public audio v2 acknowledgements and retire their ready artifacts."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from pathlib import Path
from typing import cast

from omi_collector.json_type_guards import is_dict as _is_dict

from ..domain.public_audio_v2 import parse_v2_acknowledged
from . import ready_custody, ready_storage
from .collector_state_db import StateDB, StateDBError, StateKind, raise_if_sqlite_storage_fault
from .ready_custody import (
    ReadyBundleResult,
    ReadyCustodyCache,
    ReadyDurabilityFatalError,
    source_revision,
)
from .ready_ledger import ReadyBundleError, entry_count, entry_next_sequence, read_ledger
from .sqlite_compaction import mark_retirement_compaction_pending


def acknowledged_public_audio_v2(checkpoint_path: Path) -> tuple[tuple[str, str], ...]:
    """Read one strict public audio v2 acknowledgement snapshot."""
    if not checkpoint_path.exists():
        return ()
    try:
        return parse_v2_acknowledged(ready_storage.read_json(checkpoint_path))
    except ValueError as error:
        raise ReadyBundleError("public audio v2 checkpoint is invalid") from error


def acknowledged_public_audio_v2_needs_retirement(state_db: StateDB, acknowledged: tuple[tuple[str, str], ...]) -> bool:
    """Validate the full ACK batch and report whether any artifact is still ready."""
    if not acknowledged:
        return False
    entries = cast(dict[str, object], read_ledger(state_db)["bundles"])
    return _require_v2_acknowledgement_metadata(entries, acknowledged)


def resume_retired_public_audio_v2(ready_root: Path, state_db: StateDB) -> None:
    """Finish filesystem removal for v2 retirements already committed in SQLite."""
    ready_storage.prepare_directory(ready_root)
    entries = cast(dict[str, object], read_ledger(state_db)["bundles"])
    for artifact_id, entry in entries.items():
        if _is_dict(entry) and entry.get("format") == "omi-audio-v2" and entry.get("state") == "retired":
            ready_storage.remove_v2_artifact(ready_root / artifact_id, "retired public audio v2 artifact")


def retire_acknowledged_public_audio_v2(
    ready_root: Path,
    state_db: StateDB,
    checkpoint_path: Path,
    *,
    custody_cache: ReadyCustodyCache | None = None,
    should_defer: Callable[[], bool] | None = None,
) -> tuple[ReadyBundleResult, ...]:
    """Retire only ready v2 artifacts after the full ACK batch authenticates."""
    checkpoint_revision = source_revision(checkpoint_path)
    acknowledged = acknowledged_public_audio_v2(checkpoint_path)
    entries = _preflight_v2_ack_retirement(ready_root, state_db, acknowledged, custody_cache, should_defer)
    if entries is None:
        return ()
    if (
        source_revision(checkpoint_path) != checkpoint_revision
        or acknowledged_public_audio_v2(checkpoint_path) != acknowledged
    ):
        raise ReadyBundleError("public audio v2 acknowledgement changed before retirement")
    if should_defer is not None and should_defer():
        return ()
    retired: list[ReadyBundleResult] = []
    for artifact_id, _ in acknowledged:
        entry = entries[artifact_id]
        if entry["state"] == "retired":
            continue
        entry = _record_v2_retirement(state_db, artifact_id, entry)
        path = ready_root / artifact_id
        ready_storage.remove_v2_artifact(path, "retired public audio v2 artifact")
        retired.append(
            ReadyBundleResult(
                artifact_id,
                path,
                None
                if entry.get("lineage_kind") in {"physical_byte_span", "salvage_only"}
                else entry_next_sequence(entry),
                entry_count(entry),
                cast(str, entry["records_sha256"]),
            )
        )
        if should_defer is not None and should_defer():
            break
    return tuple(retired)


def _preflight_v2_ack_retirement(
    ready_root: Path,
    state_db: StateDB,
    acknowledged: tuple[tuple[str, str], ...],
    custody_cache: ReadyCustodyCache | None,
    should_defer: Callable[[], bool] | None,
) -> dict[str, dict[str, object]] | None:
    if not acknowledged:
        return None
    ledger = read_ledger(state_db)
    entries = cast(dict[str, object], ledger["bundles"])
    needs_retirement = _require_v2_acknowledgement_metadata(entries, acknowledged)
    if not needs_retirement:
        return None
    if should_defer is not None and should_defer():
        return None
    resume_retired_public_audio_v2(ready_root, state_db)
    try:
        cache = ready_custody.v2_ready_custody(ready_root, state_db, custody_cache, should_defer)
    except ready_storage.ReadyMaintenanceDeferredError:
        return None
    _require_v2_acknowledgements(cache.custody.entries, cache, acknowledged)
    return cache.custody.entries


def _require_v2_acknowledgements(
    entries: Mapping[str, object],
    cache: ReadyCustodyCache,
    acknowledged: tuple[tuple[str, str], ...],
) -> None:
    _require_v2_acknowledgement_metadata(entries, acknowledged)
    for artifact_id, _ in acknowledged:
        entry = cast(dict[str, object], entries[artifact_id])
        if entry["state"] == "ready" and artifact_id not in cache.custody.proofs:
            raise ReadyDurabilityFatalError("public audio v2 acknowledgement has no active replay proof")


def _require_v2_acknowledgement_metadata(
    entries: Mapping[str, object], acknowledged: tuple[tuple[str, str], ...]
) -> bool:
    needs_retirement = False
    seen: set[str] = set()
    for artifact_id, audio_sha256 in acknowledged:
        if artifact_id in seen:
            raise ReadyBundleError("public audio v2 acknowledgement has a duplicate artifact")
        seen.add(artifact_id)
        entry = entries.get(artifact_id)
        if (
            not _is_dict(entry)
            or entry.get("format") != "omi-audio-v2"
            or entry.get("audio_sha256") != audio_sha256
            or entry.get("state") not in {"ready", "retired"}
        ):
            raise ReadyBundleError("public audio v2 acknowledgement is not a published artifact")
        needs_retirement |= entry["state"] == "ready"
    return needs_retirement


def _record_v2_retirement(state_db: StateDB, artifact_id: str, entry: dict[str, object]) -> dict[str, object]:
    updated = dict(entry)
    updated["state"] = "retired"
    try:
        with state_db.transaction() as transaction:
            if transaction.get(StateKind.READY_PUBLICATION, artifact_id) != entry:
                raise ReadyBundleError("public audio v2 custody changed before retirement")
            transaction.put_retired_ready_publication(artifact_id, updated)
            if not transaction.delete_active_replay_proof(artifact_id):
                raise ReadyDurabilityFatalError("public audio v2 ACK found no active replay proof")
            mark_retirement_compaction_pending(transaction)
    except (OSError, StateDBError) as error:
        raise_if_sqlite_storage_fault(error)
        raise ReadyBundleError("public audio v2 retirement could not be recorded") from error
    return updated

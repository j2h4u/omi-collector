"""Typed publication cohort lifecycle, ready-custody advancement, conflict blocking, and source retirement."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable, Iterable
from contextlib import closing
from dataclasses import dataclass, replace
from hashlib import sha256
from pathlib import Path
from typing import cast

from omi_collector.json_type_guards import is_dict as _is_dict

from ..application.storage_fault import TransientInternalAudioStorageError
from ..domain.internal_audio_machine import (
    AudioAction,
    AudioPhase,
    AuthenticatedConflict,
    BeginRetirement,
    CohortAction,
    CohortEvent,
    CohortPhase,
    CompleteRetire,
    ExistingReadyCustody,
    QualifiedDrained,
    QualifiedPhysicalContinuation,
    ReadyCustody,
    cohort_transition,
    transition,
)
from ..domain.internal_audio_machine import (
    RetirementStep as RetirementStepEvent,
)
from . import ready_admission, ready_custody
from .collector_state_db import (
    StateDB,
    StateDBError,
    StateKind,
    StateTransaction,
    raise_if_sqlite_corrupt,
    raise_if_sqlite_storage_fault,
)
from .internal_audio_store import (
    InternalAudioStore,
    InternalAudioStoreError,
    decode_uint64,
    encode_uint64,
)
from .ordered_boundary import ordered_source_held
from .physical_continuation import find_physical_continuation
from .physical_receipts import physical_read_head
from .ready_admission import (
    ConflictingOverlapError,
    SourceCoverage,
    SqlitePublicationSource,
    TypedAdmission,
    TypedAdmissionConflictError,
    TypedCustodyConflictError,
    TypedSlice,
    apply_typed_coverage,
    blocked_typed_certification,
    delete_packet_summary,
    historical_decision,
    is_nonnegative_int,
    matches_historical_custody,
    require_slices_after_v2_frontier,
    require_typed_admissions_current,
    typed_coverage_proposal,
    typed_fail_stop,
    typed_full_ready_proofs,
    typed_ready_prefix,
    v2_frontier,
)
from .ready_custody import (
    ReadyBundleResult,
    ReadyCustodyCache,
    TypedReadyCustody,
)
from .ready_ledger import (
    ReadyBundleError,
    is_sha256,
    v2_config_sha256,
    v2_frontier_from_payload,
)
from .ready_ledger import sql_all as _sql_all
from .ready_storage import TYPED_PAGE_MAX as _TYPED_PAGE_MAX
from .ready_storage import sql_one as _sql_one
from .ready_v2_stage import (
    MemberProgress,
    TypedCohort,
    V2PreparedGroup,
    V2ResumeContext,
    V2Stage,
    advance_cohort_member_cursor,
    create_v2_stage,
    load_v2_stage,
    physical_boundary_frontier,
    prepare_v2_group,
    publish_v2_stage,
    require_v2_stage_frontier,
    typed_coverage_proposals,
)
from .salvage_projection import FrozenSalvageLeg, salvage_leg_from_payload, salvage_leg_payload
from .sqlite_compaction import mark_retirement_compaction_pending


@dataclass(frozen=True, slots=True)
class ConflictDisposition:
    admission: TypedAdmission
    old: tuple[object, ...]
    proposed: tuple[object, ...]


@dataclass(frozen=True, slots=True)
class CustodyCommit:
    cohort: TypedCohort
    proposed: TypedCohort
    progress: tuple[MemberProgress, ...]
    coverage: tuple[SourceCoverage, ...]
    proofs: dict[str, dict[str, object]]
    all_complete: bool


@dataclass(frozen=True, slots=True)
class RetirementStep:
    source_id: str
    committed_count: int
    coverage_digest: str
    old_cursor: int
    page_limit: int


@dataclass(frozen=True, slots=True)
class RetirementResult:
    cursor: int | None
    progressed: bool


def _require_cohort_decision(
    phase: CohortPhase,
    event: CohortEvent,
    action: CohortAction,
    next_phase: CohortPhase | None,
) -> None:
    decision = cohort_transition(phase, event)
    if decision.action is not action or decision.next_phase is not next_phase:
        raise ReadyBundleError(f"publication cohort FSM refused {type(event).__name__}")


def _require_audio_decision(
    phase: AudioPhase,
    event: ReadyCustody | BeginRetirement | RetirementStepEvent | AuthenticatedConflict,
    action: AudioAction,
    next_phase: AudioPhase | None,
) -> None:
    decision = transition(phase, event)
    if decision.action is not action or decision.next_phase is not next_phase:
        raise ReadyBundleError(f"capture source FSM refused {type(event).__name__}")


def resume_v2_cohort(
    audio_store: InternalAudioStore,
    cohort: TypedCohort,
    context: V2ResumeContext,
) -> tuple[list[ReadyBundleResult], ReadyCustodyCache | None]:
    """Drive an accepted or staging v2 cohort to completion, resuming safely after crashes."""
    if cohort.config_digest != v2_config_sha256():
        raise ReadyBundleError("v2 publication cohort config does not match the active contract")
    published: list[ReadyBundleResult] = []
    current: TypedCohort | None = cohort
    custody_cache = context.custody_cache
    prepared_slices = context.prepared_slices
    groups: Iterable[tuple[TypedSlice, ...]] | None = None
    group_iter = None
    while current is not None:
        require_typed_admissions_current(audio_store, current.admissions)
        if current.lifecycle == "staging":
            stage = load_v2_stage(audio_store, context.ready_root, current, context.page_limit)
            require_v2_stage_frontier(audio_store, stage)
            custody_cache = ready_custody.v2_ready_custody(
                context.ready_root, audio_store.state_db, custody_cache, pending=stage.artifact_id
            )
        elif current.lifecycle == "accepted":
            custody_cache = ready_custody.v2_ready_custody(context.ready_root, audio_store.state_db, custody_cache)
            if group_iter is None:
                slices = accepted_typed_slices(
                    audio_store, current, context.page_limit, custody_cache.custody, prepared_slices
                )
                require_slices_after_v2_frontier(slices, v2_frontier(audio_store.state_db))
                prepared_slices = None
                groups = (slices,) if current.salvage or any(item.audio_packets for item in slices) else ()
                group_iter = iter(groups)
            custody_cache = ready_custody.v2_ready_custody(context.ready_root, audio_store.state_db, custody_cache)
            try:
                current = _advance_typed_ready_custody(
                    audio_store, current, custody_cache, context.ready_root, context.page_limit
                )
            except TypedAdmissionConflictError as error:
                typed_fail_stop(
                    audio_store,
                    f"accepted v2 cohort custody conflicts for source {error.source_id}",
                )
            if current is None:
                break
            next_group = next(group_iter, ())
            if not next_group and not current.salvage:
                typed_fail_stop(audio_store, "accepted v2 cohort has no unique source slices")
            group = prepare_v2_group(
                _rebind_group_slices(next_group, current.admissions),
                context.page_limit,
                context.clock_state,
                physical_boundary_frontier(audio_store.state_db, v2_frontier(audio_store.state_db), next_group),
                (current.salvage, audio_store.state_db),
            )
            stage = ensure_v2_stage(audio_store, context.ready_root, current, group, context.page_limit)
        else:
            raise ReadyBundleError("v2 publication cohort lifecycle is invalid")
        result, custody_cache = publish_v2_stage(audio_store, current, stage, context, custody_cache)
        published.append(result)
        current = load_active_typed_cohort(audio_store)
        if current is not None and current.cohort_id != cohort.cohort_id:
            typed_fail_stop(audio_store, "v2 publication cohort changed during resume")
    return published, _final_v2_custody(context.ready_root, audio_store.state_db, custody_cache)


def _rebind_group_slices(
    slices: tuple[TypedSlice, ...], admissions: tuple[TypedAdmission, ...]
) -> tuple[TypedSlice, ...]:
    by_source = {item.snapshot.source_id: item for item in admissions}
    if len(by_source) != len(admissions):
        raise ReadyBundleError("typed publication source is duplicated")
    try:
        return tuple(replace(item, admission=by_source[item.admission.snapshot.source_id]) for item in slices)
    except KeyError as error:
        raise ReadyBundleError("typed publication slice lost its cohort member") from error


def _final_v2_custody(
    ready_root: Path, state_db: StateDB, custody_cache: ReadyCustodyCache | None
) -> ReadyCustodyCache | None:
    if custody_cache is None:
        return None
    return ready_custody.v2_ready_custody(ready_root, state_db, custody_cache)


def ensure_v2_stage(
    audio_store: InternalAudioStore,
    ready_root: Path,
    cohort: TypedCohort,
    group: V2PreparedGroup,
    page_limit: int,
) -> V2Stage:
    """Load an existing staging intent or create one with ambiguous-commit reconciliation."""
    if cohort.lifecycle == "staging":
        return load_v2_stage(audio_store, ready_root, cohort, page_limit)
    for attempt in range(2):
        try:
            return create_v2_stage(audio_store, ready_root, cohort, group, page_limit)
        except (InternalAudioStoreError, sqlite3.DatabaseError, TransientInternalAudioStorageError) as error:
            raise_if_sqlite_corrupt(error)
            durable = _load_active_for_reconciliation(audio_store)
            if durable is not None and durable.cohort_id == cohort.cohort_id and durable.lifecycle == "staging":
                return load_v2_stage(audio_store, ready_root, durable, page_limit)
            if durable is not None and _same_typed_cohort(durable, cohort) and attempt == 0:
                continue
            if durable is not None and _same_typed_cohort(durable, cohort):
                raise_if_sqlite_storage_fault(error)
                raise ReadyBundleError("v2 stage intent was rolled back") from error
            typed_fail_stop(audio_store, "ambiguous v2 stage intent has a third state")
    raise AssertionError("unreachable")


def typed_cohort_id(
    admissions: tuple[TypedAdmission, ...],
    threshold: int,
    frontier: int | None,
    config_digest: str,
    salvage: tuple[FrozenSalvageLeg, ...] = (),
) -> str:
    """Derive deterministic SHA-256 identity for a cohort's members and contract parameters."""
    identity = ":".join(
        f"{item.snapshot.source_id}:{item.snapshot.sequence_start}:{item.admitted_lifecycle}:"
        f"{item.admitted_count}:{item.admitted_sha256}"
        for item in admissions
    )
    material = f"{threshold}:{frontier}:{config_digest}:{identity}".encode()
    if salvage:
        material += (
            b":"
            + json.dumps(
                [salvage_leg_payload(item) for item in salvage], sort_keys=True, separators=(",", ":")
            ).encode()
        )
    return sha256(material).hexdigest()


def load_active_typed_cohort(audio_store: InternalAudioStore) -> TypedCohort | None:
    """Load and authenticate the single active publication cohort, if any exists."""
    try:
        with (
            closing(audio_store.state_db.open_connection(read_only=True)) as connection,
            audio_store.state_db.access(connection),
        ):
            rows = _sql_all(
                connection.execute(
                    "SELECT cohort_id,lifecycle,accepted_permit,drained_threshold,closure_frontier,cursor,config_digest "
                    "FROM publication_cohort WHERE lifecycle IN ('accepted','staging','complete') ORDER BY cohort_id"
                )
            )
            if len(rows) > 1:
                raise ReadyBundleError("multiple active typed publication cohorts exist")
            if not rows:
                return None
            row = rows[0]
            cohort_id = cast(str, row[0])
            lifecycle = cast(str, row[1])
            permit = row[2]
            threshold = row[3]
            frontier_raw = row[4]
            cursor = row[5]
            config_digest = row[6]
            if (
                permit != cohort_id
                or not is_nonnegative_int(threshold)
                or not is_nonnegative_int(cursor)
                or not isinstance(config_digest, str)
                or not is_sha256(config_digest)
            ):
                raise ReadyBundleError("typed publication cohort permit is invalid")
            frontier = None if frontier_raw is None else decode_uint64(cast(bytes, frontier_raw))
            member_rows = _sql_all(
                connection.execute(
                    "SELECT member_ordinal,source_id,slice_start,slice_count,admitted_lifecycle,"
                    "admitted_count,admitted_sha256,cursor FROM publication_cohort_member "
                    "WHERE cohort_id=? ORDER BY member_ordinal",
                    (cohort_id,),
                )
            )
            certifications = {
                cast(str, member[1]): _sql_one(
                    connection.execute(
                        "SELECT certified_prefix_count,coverage_digest,block_reason,quarantine_disposition,"
                        "terminal_time,retention_deadline FROM capture_source WHERE source_id=?",
                        (member[1],),
                    )
                )
                for member in member_rows
            }
            salvage_row = StateTransaction(connection).get(StateKind.SALVAGE_COHORT, cohort_id)
            if salvage_row is None:
                salvage: tuple[FrozenSalvageLeg, ...] = ()
            elif (
                set(salvage_row) == {"version", "legs"}
                and salvage_row["version"] == 1
                and isinstance(salvage_row["legs"], list)
            ):
                salvage = tuple(salvage_leg_from_payload(item) for item in cast(list[object], salvage_row["legs"]))
            else:
                raise ReadyBundleError("typed salvage cohort is invalid")
    except ReadyBundleError:
        raise
    except (OSError, StateDBError, sqlite3.DatabaseError, ValueError) as error:
        raise_if_sqlite_storage_fault(error)
        raise ReadyBundleError("typed publication cohort is unreadable") from error
    frozen = tuple(
        _persisted_admission(audio_store, expected, member, certifications)
        for expected, member in enumerate(member_rows)
    )
    _require_historical_cohort_custody(audio_store, frozen)
    if (not frozen and not salvage) or typed_cohort_id(
        frozen, threshold, frontier, config_digest, salvage
    ) != cohort_id:
        raise ReadyBundleError("typed publication cohort identity is invalid")
    return TypedCohort(
        cohort_id,
        lifecycle,
        threshold,
        frontier,
        cursor,
        config_digest,
        frozen,
        salvage,
    )


def _require_historical_cohort_custody(audio_store: InternalAudioStore, admissions: tuple[TypedAdmission, ...]) -> None:
    try:
        with (
            closing(audio_store.state_db.open_connection(read_only=True)) as connection,
            audio_store.state_db.access(connection),
        ):
            for admission in admissions:
                row = _sql_one(
                    connection.execute(
                        "SELECT prior_source_type,prior_lifecycle,prior_count,prior_sha256,"
                        "prior_certified_count,prior_coverage_digest,disposition "
                        "FROM capture_historical_custody WHERE source_id=?",
                        (admission.snapshot.source_id,),
                    )
                )
                if row is not None and not matches_historical_custody(admission, tuple(row), "admitted"):
                    raise ReadyBundleError("historical cohort custody differs from its admitted snapshot")
    except (OSError, StateDBError, sqlite3.DatabaseError) as error:
        raise_if_sqlite_storage_fault(error)
        raise ReadyBundleError("historical cohort custody is unreadable") from error


def _persisted_admission(
    audio_store: InternalAudioStore,
    expected_ordinal: int,
    member: tuple[object, ...],
    certifications: dict[str, tuple[object, ...] | None],
) -> TypedAdmission:
    member_ordinal, source_id, slice_start, slice_count, lifecycle, admitted_count, digest, progress = member
    if (
        type(member_ordinal) is not int
        or member_ordinal != expected_ordinal
        or slice_start != 0
        or type(slice_count) is not int
        or type(admitted_count) is not int
    ):
        raise ReadyBundleError("typed publication cohort membership is invalid")
    if (
        slice_count != admitted_count
        or type(progress) is not int
        or not 0 <= progress <= slice_count
        or lifecycle not in {"sealed_waiting", "blocked"}
    ):
        raise ReadyBundleError("typed publication cohort membership is invalid")
    if not isinstance(digest, str) or not is_sha256(digest) or not isinstance(source_id, str):
        raise ReadyBundleError("typed publication cohort membership is invalid")
    snapshot = audio_store.get_source(source_id)
    certification = certifications[source_id]
    if snapshot is None or certification is None:
        raise ReadyBundleError("typed publication cohort source evidence disappeared")
    admission = TypedAdmission(
        SqlitePublicationSource(audio_store, source_id),
        snapshot,
        cast(str, lifecycle),
        admitted_count,
        digest,
        progress,
        member_ordinal,
        cast(int | None, certification[0]),
        cast(str | None, certification[1]),
    )
    _require_persisted_admission(admission, certification)
    return admission


def _require_persisted_admission(admission: TypedAdmission, certification: tuple[object, ...]) -> None:
    snapshot = admission.snapshot
    if admission.admitted_lifecycle == "sealed_waiting":
        valid = (
            admission.admitted_count == snapshot.committed_count
            and admission.admitted_sha256 == snapshot.committed_sha256
        )
    else:
        valid = blocked_typed_certification(snapshot, certification) == (
            admission.admitted_count,
            admission.admitted_sha256,
        )
    if not valid or snapshot.lifecycle not in {admission.admitted_lifecycle, "covered", "retiring"}:
        raise ReadyBundleError("typed publication cohort source identity changed")


def create_typed_cohort(
    audio_store: InternalAudioStore,
    admissions: tuple[TypedAdmission, ...],
    threshold: int,
    frontier: int | None,
    config_and_salvage: tuple[str, tuple[FrozenSalvageLeg, ...]],
) -> TypedCohort:
    """Accept and durably persist a new typed publication cohort."""
    config_digest, salvage = config_and_salvage
    cohort_id = typed_cohort_id(admissions, threshold, frontier, config_digest, salvage)
    proposed = TypedCohort(
        cohort_id,
        "accepted",
        threshold,
        frontier,
        0,
        config_digest,
        tuple(replace(item, member_ordinal=index) for index, item in enumerate(admissions)),
        salvage,
    )
    for attempt in range(2):
        try:
            _accept_typed_cohort_once(audio_store, proposed, admissions)
            return proposed
        except (InternalAudioStoreError, sqlite3.DatabaseError, TransientInternalAudioStorageError) as error:
            raise_if_sqlite_corrupt(error)
            durable = _load_active_for_reconciliation(audio_store)
            if durable is not None and _same_typed_cohort(durable, proposed):
                return durable
            if durable is None and attempt == 0:
                continue
            if durable is None:
                raise_if_sqlite_storage_fault(error)
                raise ReadyBundleError("typed cohort acceptance was rolled back") from error
            typed_fail_stop(audio_store, "ambiguous typed cohort acceptance has a third state")
    raise AssertionError("unreachable")


def _accept_typed_cohort_once(
    audio_store: InternalAudioStore, proposed: TypedCohort, admissions: tuple[TypedAdmission, ...]
) -> None:
    cohort_id = proposed.cohort_id
    threshold = proposed.threshold
    frontier = proposed.frontier
    config_digest = proposed.config_digest
    with audio_store.publication_transaction() as (state, connection):
        sources = frozenset(item.snapshot.source_id for item in admissions)
        permit = find_physical_continuation(connection, sources)
        event: CohortEvent = QualifiedPhysicalContinuation() if permit is not None else QualifiedDrained()
        _require_cohort_decision(CohortPhase.UNQUALIFIED, event, CohortAction.ACCEPT, CohortPhase.ACCEPTED)
        active = _sql_all(
            connection.execute(
                "SELECT cohort_id FROM publication_cohort WHERE lifecycle IN ('accepted','staging','complete')"
            )
        )
        if active:
            raise ReadyBundleError("another typed publication cohort is active")
        for item in proposed.salvage:
            if physical_read_head(connection, item.head.source_id, item.head.generation) != item.head:
                raise ReadyBundleError("salvage READ changed before cohort acceptance")
        if proposed.salvage:
            state.put(
                StateKind.SALVAGE_COHORT,
                cohort_id,
                {"version": 1, "legs": [salvage_leg_payload(item) for item in proposed.salvage]},
            )
        for item in admissions:
            source_id = item.snapshot.source_id
            pending = _sql_one(
                connection.execute(
                    "SELECT 1 FROM capture_historical_custody WHERE source_id=? AND disposition='pending'", (source_id,)
                )
            )
            if pending is not None:
                if historical_decision(connection, source_id) != "legacy_custody":
                    raise ReadyBundleError("historical admission decision changed before acceptance")
                connection.execute(
                    "UPDATE capture_historical_custody SET disposition='admitted' WHERE source_id=? AND disposition='pending'",
                    (source_id,),
                )
        connection.execute(
            "INSERT INTO publication_cohort(cohort_id,lifecycle,accepted_permit,drained_threshold,"
            "config_digest,closure_frontier,cursor,accepted_time) "
            "VALUES (?, 'accepted', ?, ?, ?, ?, 0, strftime('%Y-%m-%dT%H:%M:%fZ','now'))",
            (
                cohort_id,
                cohort_id,
                threshold,
                config_digest,
                None if frontier is None else encode_uint64(frontier),
            ),
        )
        connection.executemany(
            "INSERT INTO publication_cohort_member(cohort_id,member_ordinal,source_id,slice_start,"
            "slice_count,admitted_lifecycle,admitted_count,admitted_sha256,cursor) "
            "VALUES (?, ?, ?, 0, ?, ?, ?, ?, 0)",
            (
                (
                    cohort_id,
                    index,
                    item.snapshot.source_id,
                    item.admitted_count,
                    item.admitted_lifecycle,
                    item.admitted_count,
                    item.admitted_sha256,
                )
                for index, item in enumerate(admissions)
            ),
        )
        state.mark_publication_changed()


def _load_active_for_reconciliation(audio_store: InternalAudioStore) -> TypedCohort | None:
    try:
        return load_active_typed_cohort(audio_store)
    except (ReadyBundleError, InternalAudioStoreError, TransientInternalAudioStorageError) as error:
        typed_fail_stop(audio_store, f"ambiguous typed cohort could not be inspected: {error}")


def _same_typed_cohort(left: TypedCohort, right: TypedCohort) -> bool:
    return _typed_cohort_identity(left) == _typed_cohort_identity(right)


def _typed_cohort_identity(cohort: TypedCohort) -> tuple[object, ...]:
    return (
        cohort.cohort_id,
        cohort.lifecycle,
        cohort.threshold,
        cohort.frontier,
        cohort.cursor,
        cohort.config_digest,
        cohort.salvage,
        tuple(
            (
                item.snapshot.source_id,
                item.admitted_lifecycle,
                item.admitted_count,
                item.admitted_sha256,
                item.cursor,
                item.member_ordinal,
            )
            for item in cohort.admissions
        ),
    )


def accepted_typed_slices(
    audio_store: InternalAudioStore,
    cohort: TypedCohort,
    page_limit: int,
    custody: TypedReadyCustody,
    prepared_slices: tuple[TypedSlice, ...] | None,
) -> tuple[TypedSlice, ...]:
    """Return pre-normalized slices or re-normalize an accepted cohort against ready custody."""
    if prepared_slices is not None:
        return prepared_slices
    try:
        return ready_admission.normalize_typed_admissions(cohort.admissions, page_limit, custody)
    except TypedAdmissionConflictError as error:
        typed_fail_stop(
            audio_store,
            f"accepted v2 cohort normalization conflicts for source {error.source_id}",
        )


def _advance_typed_ready_custody(
    audio_store: InternalAudioStore,
    cohort: TypedCohort,
    custody_cache: ReadyCustodyCache,
    ready_root: Path,
    page_limit: int,
) -> TypedCohort | None:
    progress, proofs = _typed_ready_progress(cohort, custody_cache.custody, page_limit)
    require_typed_admissions_current(audio_store, cohort.admissions)
    if all(item.new_cursor == item.old_cursor for item in progress):
        return cohort
    proposed = replace(
        cohort,
        admissions=tuple(
            replace(admission, cursor=item.new_cursor)
            for item, admission in zip(progress, cohort.admissions, strict=True)
        ),
    )
    commit = CustodyCommit(
        cohort,
        proposed,
        progress,
        typed_coverage_proposals(audio_store, cohort.admissions, progress),
        proofs,
        not cohort.salvage
        and all(
            item.new_cursor == admission.admitted_count
            for item, admission in zip(progress, cohort.admissions, strict=True)
        ),
    )
    if ready_custody.v2_ready_custody(ready_root, audio_store.state_db, custody_cache) is not custody_cache:
        raise ReadyBundleError("v2 ready custody changed before coverage commit")
    return _commit_typed_ready_custody(audio_store, commit)


def _typed_ready_progress(
    cohort: TypedCohort, custody: TypedReadyCustody, page_limit: int
) -> tuple[tuple[MemberProgress, ...], dict[str, dict[str, object]]]:
    progress: list[MemberProgress] = []
    proofs: dict[str, dict[str, object]] = {}
    for admission in cohort.admissions:
        try:
            new_cursor, admission_proofs = typed_ready_prefix(admission, custody, page_limit)
        except (ConflictingOverlapError, TypedCustodyConflictError) as error:
            raise TypedAdmissionConflictError(admission.snapshot.source_id, str(error)) from error
        if admission.member_ordinal is None:
            raise ReadyBundleError("typed cohort member is missing its ordinal")
        progress.append(MemberProgress(admission.member_ordinal, admission.cursor, new_cursor))
        proofs.update(admission_proofs)
    return tuple(progress), proofs


def _commit_typed_ready_custody(audio_store: InternalAudioStore, commit: CustodyCommit) -> TypedCohort | None:
    for attempt in range(2):
        try:
            _commit_typed_ready_custody_once(audio_store, commit)
            return None if commit.all_complete else commit.proposed
        except (
            InternalAudioStoreError,
            StateDBError,
            sqlite3.DatabaseError,
            TransientInternalAudioStorageError,
        ) as error:
            raise_if_sqlite_corrupt(error)
            state = _inspect_typed_ready_custody(audio_store, commit)
            if state == "proposed":
                return None if commit.all_complete else commit.proposed
            if state == "old" and attempt == 0:
                continue
            if state == "old":
                raise_if_sqlite_storage_fault(error)
                raise ReadyBundleError("typed ready custody commit was rolled back") from error
            typed_fail_stop(audio_store, "ambiguous typed ready custody commit has a third state")
    raise AssertionError("unreachable")


def _commit_typed_ready_custody_once(audio_store: InternalAudioStore, commit: CustodyCommit) -> None:
    with audio_store.publication_transaction() as (state, connection):
        _require_typed_custody_commit_ownership(state, connection, commit)
        _advance_typed_custody_members(connection, commit)
        apply_typed_coverage(connection, commit.coverage)
        _finish_typed_custody_cohort(connection, commit)
        state.mark_publication_changed()


def _require_typed_custody_commit_ownership(
    state: StateTransaction, connection: sqlite3.Connection, commit: CustodyCommit
) -> None:
    cohort = commit.cohort
    next_phase = CohortPhase.COMPLETE if commit.all_complete else CohortPhase.ACCEPTED
    _require_cohort_decision(
        CohortPhase.ACCEPTED,
        ExistingReadyCustody(
            proved_progress=any(item.new_cursor > item.old_cursor for item in commit.progress),
            cohort_complete=commit.all_complete,
        ),
        CohortAction.COMMIT,
        next_phase,
    )
    if any(state.get(StateKind.READY_PUBLICATION, key) != entry for key, entry in commit.proofs.items()):
        raise ReadyBundleError("typed ready custody changed before cursor commit")
    row = _sql_one(
        connection.execute("SELECT lifecycle,cursor FROM publication_cohort WHERE cohort_id=?", (cohort.cohort_id,))
    )
    if row is None or tuple(row) != ("accepted", cohort.cursor):
        raise ReadyBundleError("typed cohort changed before custody commit")


def _advance_typed_custody_members(connection: sqlite3.Connection, commit: CustodyCommit) -> None:
    cohort = commit.cohort
    for item in commit.progress:
        if item.new_cursor == item.old_cursor:
            continue
        if not advance_cohort_member_cursor(connection, cohort.cohort_id, item):
            raise ReadyBundleError("typed cohort member changed before custody commit")


def _finish_typed_custody_cohort(connection: sqlite3.Connection, commit: CustodyCommit) -> None:
    cohort = commit.cohort
    if commit.all_complete:
        _require_cohort_decision(
            CohortPhase.COMPLETE,
            CompleteRetire(),
            CohortAction.RETIRE,
            None,
        )
        deleted = connection.execute(
            "DELETE FROM publication_cohort WHERE cohort_id=? AND lifecycle='accepted' AND cursor=?",
            (cohort.cohort_id, cohort.cursor),
        )
        if deleted.rowcount != 1:
            raise ReadyBundleError("typed replay cohort completion changed")


def _inspect_typed_ready_custody(audio_store: InternalAudioStore, commit: CustodyCommit) -> str:
    durable = _load_active_for_reconciliation(audio_store)
    source_states = tuple(
        ready_admission.typed_source_coverage_state(audio_store, item.source_id) for item in commit.coverage
    )
    proposed_sources = all(state == item.proposed for state, item in zip(source_states, commit.coverage, strict=True))
    proposed_cohort = (
        durable is None if commit.all_complete else durable is not None and _same_typed_cohort(durable, commit.proposed)
    )
    if proposed_cohort and proposed_sources:
        return "proposed"
    old_sources = all(state == item.old for state, item in zip(source_states, commit.coverage, strict=True))
    if durable is not None and _same_typed_cohort(durable, commit.cohort) and old_sources:
        return "old"
    return "third"


def cover_typed_full_replays(
    audio_store: InternalAudioStore,
    admissions: tuple[TypedAdmission, ...],
    custody: TypedReadyCustody,
    page_limit: int,
) -> tuple[TypedAdmission, ...]:
    """Cover any admitted sources fully proven by existing ready custody, returning the rest."""
    remaining: list[TypedAdmission] = []
    for admission in admissions:
        try:
            proofs = typed_full_ready_proofs(admission, custody, page_limit)
        except ConflictingOverlapError, TypedCustodyConflictError:
            block_typed_custody_conflict(audio_store, admission)
            raise
        if proofs is None:
            remaining.append(admission)
            continue
        _commit_typed_replay_coverage(audio_store, admission, proofs)
    return tuple(remaining)


def _commit_typed_replay_coverage(
    audio_store: InternalAudioStore,
    admission: TypedAdmission,
    proofs: tuple[tuple[str, dict[str, object]], ...],
) -> None:
    try:
        with (
            closing(audio_store.state_db.open_connection(read_only=True)) as connection,
            audio_store.state_db.access(connection),
        ):
            proposal = typed_coverage_proposal(connection, admission)
    except (OSError, StateDBError, sqlite3.DatabaseError) as error:
        raise_if_sqlite_storage_fault(error)
        raise ReadyBundleError("typed replay coverage state is unreadable") from error
    for attempt in range(2):
        try:
            with audio_store.publication_transaction() as (state, connection):
                if any(state.get(StateKind.READY_PUBLICATION, bundle_id) != entry for bundle_id, entry in proofs):
                    raise ReadyBundleError("typed replay custody changed before coverage commit")
                source_id = admission.snapshot.source_id
                pending = _sql_one(
                    connection.execute(
                        "SELECT 1 FROM capture_historical_custody WHERE source_id=? AND disposition='pending'",
                        (source_id,),
                    )
                )
                if pending is not None:
                    if historical_decision(connection, source_id) != "legacy_custody":
                        raise ReadyBundleError("historical replay decision changed before coverage commit")
                    connection.execute(
                        "UPDATE capture_historical_custody SET disposition='admitted' "
                        "WHERE source_id=? AND disposition='pending'",
                        (source_id,),
                    )
                apply_typed_coverage(connection, (proposal,))
                state.mark_publication_changed()
            return
        except (InternalAudioStoreError, sqlite3.DatabaseError, TransientInternalAudioStorageError) as error:
            raise_if_sqlite_corrupt(error)
            current = ready_admission.typed_source_coverage_state(audio_store, proposal.source_id)
            if current == proposal.proposed:
                return
            if current == proposal.old and attempt == 0:
                continue
            if current == proposal.old:
                raise_if_sqlite_storage_fault(error)
                raise ReadyBundleError("typed replay coverage commit was rolled back") from error
            typed_fail_stop(audio_store, "ambiguous typed replay coverage commit has a third state")
    raise AssertionError("unreachable")


def block_typed_custody_conflict(audio_store: InternalAudioStore, admission: TypedAdmission) -> None:
    """Quarantine and block an admitted source whose bytes conflict with ready custody."""
    disposition = _typed_conflict_disposition(audio_store, admission)
    for attempt in range(2):
        try:
            _block_typed_custody_conflict_once(audio_store, disposition)
            return
        except (
            InternalAudioStoreError,
            StateDBError,
            sqlite3.DatabaseError,
            TransientInternalAudioStorageError,
        ) as error:
            raise_if_sqlite_corrupt(error)
            state = _inspect_typed_conflict_disposition(audio_store, disposition)
            if state == "proposed":
                return
            if state == "old" and attempt == 0:
                continue
            if state == "old":
                raise_if_sqlite_storage_fault(error)
                raise ReadyBundleError("typed conflict disposition was rolled back") from error
            typed_fail_stop(audio_store, "ambiguous typed conflict disposition has a third state")
    raise AssertionError("unreachable")


def _typed_conflict_disposition(
    audio_store: InternalAudioStore,
    admission: TypedAdmission,
) -> ConflictDisposition:
    try:
        with (
            closing(audio_store.state_db.open_connection(read_only=True)) as connection,
            audio_store.state_db.access(connection),
        ):
            row = _typed_conflict_source_row(connection, admission.snapshot.source_id)
    except (OSError, StateDBError, sqlite3.DatabaseError) as error:
        raise_if_sqlite_storage_fault(error)
        raise ReadyBundleError("typed conflict source state is unreadable") from error
    if row is None:
        raise ReadyBundleError("typed conflict source disappeared")
    old = tuple(row)
    source = admission.snapshot
    expected_closure = None if source.closure_frontier is None else encode_uint64(source.closure_frontier)
    if (
        old[0] != source.source_type
        or old[1] != admission.admitted_lifecycle
        or old[11] != source.committed_count
        or old[12] != source.committed_sha256
        or old[13] != expected_closure
    ):
        raise ReadyBundleError("typed conflict source changed before disposition")
    proposed = (
        "quarantine",
        "blocked",
        "ready_overlap_conflict",
        "unclassified",
        0,
        None,
        None,
        None,
        None,
        None,
        None,
        old[11],
        old[12],
        old[13],
    )
    return ConflictDisposition(admission, old, proposed)


def _typed_conflict_source_row(connection: sqlite3.Connection, source_id: str) -> tuple[object, ...] | None:
    row = _sql_one(
        connection.execute(
            "SELECT source_type,lifecycle,block_reason,quarantine_disposition,quarantine_opaque,terminal_reason,"
            "terminal_time,retention_deadline,certified_prefix_count,coverage_digest,retirement_cursor,"
            "committed_count,committed_sha256,closure_frontier FROM capture_source WHERE source_id=?",
            (source_id,),
        )
    )
    return None if row is None else tuple(row)


def _block_typed_custody_conflict_once(
    audio_store: InternalAudioStore,
    disposition: ConflictDisposition,
) -> None:
    source_id = disposition.admission.snapshot.source_id
    with audio_store.publication_transaction() as (state, connection):
        if _typed_conflict_source_row(connection, source_id) != disposition.old:
            raise ReadyBundleError("typed conflict source changed before disposition")
        _require_audio_decision(
            AudioPhase(cast(str, disposition.old[1])),
            AuthenticatedConflict(),
            AudioAction.BLOCK,
            AudioPhase.BLOCKED,
        )
        changed = connection.execute(
            "UPDATE capture_source SET source_type=?,lifecycle=?,block_reason=?,quarantine_disposition=?,"
            "quarantine_opaque=?,terminal_reason=?,terminal_time=?,retention_deadline=?,certified_prefix_count=?,"
            "coverage_digest=?,retirement_cursor=? WHERE source_id=? AND source_type IS ? AND lifecycle IS ? "
            "AND block_reason IS ? AND quarantine_disposition IS ? AND quarantine_opaque IS ? "
            "AND terminal_reason IS ? AND terminal_time IS ? AND retention_deadline IS ? "
            "AND certified_prefix_count IS ? AND coverage_digest IS ? AND retirement_cursor IS ? "
            "AND committed_count IS ? AND committed_sha256 IS ? AND closure_frontier IS ?",
            (*disposition.proposed[:11], source_id, *disposition.old),
        )
        if changed.rowcount != 1:
            raise ReadyBundleError("typed conflict source changed before disposition")
        state.mark_publication_changed()


def _inspect_typed_conflict_disposition(
    audio_store: InternalAudioStore,
    disposition: ConflictDisposition,
) -> str:
    try:
        with (
            closing(audio_store.state_db.open_connection(read_only=True)) as connection,
            audio_store.state_db.access(connection),
        ):
            source = _typed_conflict_source_row(connection, disposition.admission.snapshot.source_id)
    except (
        OSError,
        StateDBError,
        sqlite3.DatabaseError,
        TransientInternalAudioStorageError,
    ) as error:
        raise_if_sqlite_corrupt(error)
        typed_fail_stop(audio_store, f"typed conflict disposition could not be inspected: {error}")
    if source == disposition.proposed:
        return "proposed"
    if source == disposition.old:
        return "old"
    return "third"


def retire_one_covered_typed_source(
    audio_store: InternalAudioStore,
    page_limit: int,
    should_defer: Callable[[], bool] | None = None,
) -> bool:
    """Retire at most one covered raw page in a maintenance window."""
    if type(page_limit) is not int or not 0 < page_limit <= _TYPED_PAGE_MAX:
        raise ValueError("typed retirement page limit is invalid")
    if should_defer is not None and should_defer():
        return False
    published = v2_frontier(audio_store.state_db)
    published_end = 0 if published is None else published.sequence + 1
    try:
        with (
            closing(audio_store.state_db.open_connection(read_only=True)) as connection,
            audio_store.state_db.access(connection),
        ):
            connection.execute("BEGIN")
            candidates = connection.execute(
                "SELECT source_id,committed_count,committed_sha256,coverage_digest,retirement_cursor "
                "FROM capture_source WHERE lifecycle='retiring' AND NOT EXISTS "
                "(SELECT 1 FROM publication_cohort_member WHERE publication_cohort_member.source_id=capture_source.source_id) "
                "AND NOT EXISTS (SELECT 1 FROM capture_framing_incident WHERE incident_id=capture_source.source_id) "
                "AND NOT EXISTS (SELECT 1 FROM capture_observation WHERE source_id=capture_source.source_id) "
                "AND NOT EXISTS (SELECT 1 FROM capture_recovery_candidate WHERE source_id=capture_source.source_id) "
                "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody h "
                "WHERE h.source_id=capture_source.source_id AND h.disposition='pending') "
                "AND NOT EXISTS (SELECT 1 FROM capture_historical_custody h "
                "JOIN capture_source p ON p.source_id=h.source_id "
                "WHERE h.disposition='admitted' AND h.prior_lifecycle='blocked' AND p.sequence_limit>? "
                "AND capture_source.sequence_start<p.sequence_limit AND capture_source.sequence_limit>p.sequence_start) "
                "AND (retirement_cursor<committed_count OR (retirement_cursor=committed_count "
                "AND NOT EXISTS (SELECT 1 FROM capture_tail WHERE capture_tail.source_id=capture_source.source_id) "
                "AND NOT EXISTS (SELECT 1 FROM capture_conflict WHERE capture_conflict.source_id=capture_source.source_id) "
                "AND NOT EXISTS (SELECT 1 FROM capture_evidence WHERE capture_evidence.source_id=capture_source.source_id))) "
                "ORDER BY retirement_cursor=committed_count,source_id",
                (encode_uint64(published_end),),
            )
            try:
                row = cast(
                    tuple[object, ...] | None,
                    next(
                        (
                            item
                            for item in cast(Iterable[tuple[object, ...]], candidates)
                            if not ordered_source_held(connection, str(item[0]))
                        ),
                        None,
                    ),
                )
            finally:
                candidates.close()
                connection.rollback()
    except (OSError, StateDBError, sqlite3.DatabaseError) as error:
        raise_if_sqlite_storage_fault(error)
        raise ReadyBundleError("typed retirement state is unreadable") from error
    if row is None or (should_defer is not None and should_defer()):
        return False
    source_id, committed_count, committed_digest, coverage_digest, old_cursor = row
    if not isinstance(source_id, str) or type(committed_count) is not int or not isinstance(committed_digest, str):
        typed_fail_stop(audio_store, "typed retirement coverage proof is invalid")
    if coverage_digest != committed_digest or type(old_cursor) is not int or not 0 <= old_cursor <= committed_count:
        typed_fail_stop(audio_store, "typed retirement coverage proof is invalid")
    step = RetirementStep(
        source_id,
        committed_count,
        committed_digest,
        old_cursor,
        page_limit,
    )
    return advance_typed_retirement(audio_store, step)


def advance_typed_retirement(audio_store: InternalAudioStore, step: RetirementStep) -> bool:
    """Execute one bounded retirement page deletion or final source removal with retry reconciliation."""
    old_cursor = step.old_cursor
    committed_count = step.committed_count
    for attempt in range(2):
        proposed = None if old_cursor == committed_count else min(committed_count, old_cursor + step.page_limit)
        try:
            result = _retire_typed_source_once(audio_store, step)
            actual = result.cursor
            if not result.progressed:
                if actual != old_cursor:
                    typed_fail_stop(audio_store, "typed retirement reported invalid stalled progress")
                return False
            if actual != proposed:
                typed_fail_stop(audio_store, "typed retirement advanced an unexpected cursor")
            return True
        except (InternalAudioStoreError, sqlite3.DatabaseError, TransientInternalAudioStorageError) as error:
            raise_if_sqlite_corrupt(error)
            state = _inspect_typed_retirement(audio_store, step, proposed)
            if state == "proposed":
                return True
            if state == "old" and attempt == 0:
                continue
            if state == "old":
                raise_if_sqlite_storage_fault(error)
                raise ReadyBundleError("typed retirement step was rolled back") from error
            typed_fail_stop(audio_store, "ambiguous typed retirement has a third state")
    raise AssertionError("unreachable typed retirement retry state")


def _retire_typed_source_once(audio_store: InternalAudioStore, step: RetirementStep) -> RetirementResult:
    with audio_store.publication_transaction() as (state, connection):
        _require_typed_retirement_snapshot(connection, step)
        if ordered_source_held(connection, step.source_id):
            return RetirementResult(step.old_cursor, False)
        payload = state.get(StateKind.PUBLICATION_V2_FRONTIER, "current")
        published_end = 0 if payload is None else v2_frontier_from_payload(payload).sequence + 1
        historical_hold = _sql_one(
            connection.execute(
                "SELECT 1 FROM capture_historical_custody h JOIN capture_source s ON s.source_id=h.source_id "
                "WHERE h.source_id=? AND h.prior_lifecycle='blocked' AND s.sequence_limit>?",
                (step.source_id, encode_uint64(published_end)),
            )
        )
        if historical_hold is not None:
            return RetirementResult(step.old_cursor, False)
        connection.execute(
            "DELETE FROM state WHERE kind='historical_resolution' AND id=? AND EXISTS "
            "(SELECT 1 FROM capture_historical_custody WHERE source_id=? AND disposition='admitted')",
            (step.source_id, step.source_id),
        )
        connection.execute(
            "DELETE FROM capture_historical_custody WHERE source_id=? AND disposition='admitted'",
            (step.source_id,),
        )
        evidence = _sql_one(
            connection.execute(
                "SELECT EXISTS(SELECT 1 FROM capture_framing_incident WHERE incident_id=?) OR "
                "EXISTS(SELECT 1 FROM capture_observation WHERE source_id=?) OR "
                "EXISTS(SELECT 1 FROM capture_recovery_candidate WHERE source_id=?)",
                (step.source_id,) * 3,
            )
        )
        if evidence is None or evidence[0] != 0:
            return RetirementResult(step.old_cursor, False)
        prefix_result = _retire_typed_record_prefix(state, connection, step)
        if prefix_result is not None:
            return prefix_result
        return _finish_typed_retirement(connection, step)


def _require_typed_retirement_snapshot(connection: sqlite3.Connection, step: RetirementStep) -> None:
    source = _sql_one(
        connection.execute(
            "SELECT lifecycle,committed_count,committed_sha256,coverage_digest,retirement_cursor "
            "FROM capture_source WHERE source_id=?",
            (step.source_id,),
        )
    )
    if source is None or tuple(source) != (
        "retiring",
        step.committed_count,
        step.coverage_digest,
        step.coverage_digest,
        step.old_cursor,
    ):
        raise ReadyBundleError("typed retirement source changed")


def _retire_typed_record_prefix(
    state: StateTransaction, connection: sqlite3.Connection, step: RetirementStep
) -> RetirementResult | None:
    ordinals = tuple(
        cast(int, row[0])
        for row in _sql_all(
            connection.execute(
                "SELECT ordinal FROM capture_record WHERE source_id=? AND ordinal>=? ORDER BY ordinal LIMIT ?",
                (step.source_id, step.old_cursor, step.page_limit),
            )
        )
    )
    retired_residue = _sql_one(
        connection.execute(
            "SELECT count(*) FROM capture_record WHERE source_id=? AND ordinal<?",
            (step.source_id, step.old_cursor),
        )
    )
    if retired_residue is None or retired_residue[0] != 0:
        raise ReadyBundleError("typed retirement cursor does not match retained rows")
    if not ordinals:
        if step.old_cursor != step.committed_count:
            raise ReadyBundleError("typed retirement rows ended before coverage")
        return None
    _require_audio_decision(
        AudioPhase.RETIRING,
        RetirementStepEvent(),
        AudioAction.RETIRE,
        AudioPhase.RETIRING,
    )
    if ordinals != tuple(range(step.old_cursor, step.old_cursor + len(ordinals))):
        raise ReadyBundleError("typed retirement rows are not contiguous")
    proposed = step.old_cursor + len(ordinals)
    if proposed != min(step.committed_count, step.old_cursor + step.page_limit):
        raise ReadyBundleError("typed retirement page does not match its bounded prefix")
    mark_retirement_compaction_pending(state)
    deleted_records = connection.execute(
        "DELETE FROM capture_record WHERE source_id=? AND ordinal>=? AND ordinal<?",
        (step.source_id, step.old_cursor, proposed),
    )
    if deleted_records.rowcount != len(ordinals):
        raise ReadyBundleError("typed retirement rows changed before removal")
    changed = connection.execute(
        "UPDATE capture_source SET retirement_cursor=? "
        "WHERE source_id=? AND lifecycle='retiring' AND retirement_cursor=?",
        (proposed, step.source_id, step.old_cursor),
    )
    if changed.rowcount != 1:
        raise ReadyBundleError("typed retirement cursor changed")
    return RetirementResult(proposed, True)


def _finish_typed_retirement(connection: sqlite3.Connection, step: RetirementStep) -> RetirementResult:
    residue = _sql_one(
        connection.execute(
            "SELECT "
            "(SELECT count(*) FROM capture_tail WHERE source_id=?),"
            "(SELECT count(*) FROM capture_conflict WHERE source_id=?),"
            "(SELECT count(*) FROM capture_evidence WHERE source_id=?),"
            "(SELECT count(*) FROM publication_cohort_member WHERE source_id=?),"
            "(SELECT count(*) FROM capture_framing_incident WHERE incident_id=?),"
            "(SELECT count(*) FROM capture_observation WHERE source_id=?),"
            "(SELECT count(*) FROM capture_recovery_candidate WHERE source_id=?)",
            (step.source_id,) * 7,
        )
    )
    if residue is None or tuple(residue) != (0,) * 7:
        return RetirementResult(step.old_cursor, False)
    _require_audio_decision(
        AudioPhase.RETIRING,
        RetirementStepEvent(final=True),
        AudioAction.RETIRE,
        None,
    )
    deleted = connection.execute(
        "DELETE FROM capture_source WHERE source_id=? AND lifecycle='retiring' "
        "AND retirement_cursor=? AND coverage_digest=?",
        (step.source_id, step.old_cursor, step.coverage_digest),
    )
    if deleted.rowcount != 1:
        raise ReadyBundleError("typed retirement source changed before removal")
    connection.execute(
        "DELETE FROM state WHERE kind=? AND id LIKE ?",
        (StateKind.CAPTURE_READ_ORDER.value, f"{step.source_id}:%"),
    )
    delete_packet_summary(connection, step.source_id)
    return RetirementResult(None, True)


def _inspect_typed_retirement(audio_store: InternalAudioStore, step: RetirementStep, proposed: int | None) -> str:
    try:
        with (
            closing(audio_store.state_db.open_connection(read_only=True)) as connection,
            audio_store.state_db.access(connection),
        ):
            row = _sql_one(
                connection.execute(
                    "SELECT lifecycle,committed_count,committed_sha256,coverage_digest,retirement_cursor "
                    "FROM capture_source WHERE source_id=?",
                    (step.source_id,),
                )
            )
            marker = _sql_one(
                connection.execute(
                    "SELECT payload FROM state WHERE kind=? AND id=?", (StateKind.COMPACTION.value, "current")
                )
            )
            marker_payload: object = json.loads(cast(str, marker[0])) if marker is not None else None
    except (OSError, ValueError, StateDBError, sqlite3.DatabaseError, TransientInternalAudioStorageError) as error:
        raise_if_sqlite_corrupt(error)
        typed_fail_stop(audio_store, f"ambiguous typed retirement could not be inspected: {error}")
    if proposed is None and row is None:
        return "proposed"
    if row is not None and tuple(row[:4]) == (
        "retiring",
        step.committed_count,
        step.coverage_digest,
        step.coverage_digest,
    ):
        if row[4] == proposed:
            return "proposed" if _is_dict(marker_payload) and marker_payload.get("pending") is True else "third"
        if row[4] == step.old_cursor:
            return "old"
    return "third"

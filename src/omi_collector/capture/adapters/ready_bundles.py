"""Finalize raw draft bundles into immutable, flat ready bundles."""

from __future__ import annotations

from contextlib import closing
from dataclasses import replace
from math import ceil
from pathlib import Path

from . import ready_admission, ready_cohort, ready_custody, ready_storage
from .internal_audio_store import InternalAudioStore
from .ready_ack_retirement import (
    acknowledged_public_audio_v2 as acknowledged_public_audio_v2,
)
from .ready_ack_retirement import (
    acknowledged_public_audio_v2_needs_retirement as acknowledged_public_audio_v2_needs_retirement,
)
from .ready_ack_retirement import (
    resume_retired_public_audio_v2 as resume_retired_public_audio_v2,
)
from .ready_ack_retirement import (
    retire_acknowledged_public_audio_v2 as retire_acknowledged_public_audio_v2,
)
from .ready_admission import (
    ConflictingOverlapError as ConflictingOverlapError,
)
from .ready_admission import (
    PublicAudioV2Options as PublicAudioV2Options,
)
from .ready_admission import (
    ReadyOutcome as ReadyOutcome,
)
from .ready_admission import (
    ReadyOutcomeState as ReadyOutcomeState,
)
from .ready_admission import (
    ReadyPublicationStats as ReadyPublicationStats,
)
from .ready_admission import (
    SqlitePublicationSource as SqlitePublicationSource,
)
from .ready_admission import (
    TypedAdmission,
    TypedAdmissionConflictError,
    TypedSlice,
    cached_normalized_wait,
    disjoint_packet_summary,
    normalized_wait_key,
    ordered_flush_admissions,
    persist_normalized_wait,
    persist_typed_packet_summaries,
    physical_cohort_permit,
    physical_requested_frontier,
    rebind_typed_slices,
    require_slices_after_v2_frontier,
    require_typed_admissions_current,
    require_typed_summary_certification_current,
    typed_source_admissions,
    typed_stats,
    v2_frontier,
    validate_typed_request,
)
from .ready_admission import (
    TypedPublicationSource as TypedPublicationSource,
)
from .ready_admission import (
    historical_admission_frontier as historical_admission_frontier,
)
from .ready_cohort import (
    block_typed_custody_conflict,
    cover_typed_full_replays,
    create_typed_cohort,
    load_active_typed_cohort,
)
from .ready_cohort import (
    retire_one_covered_typed_source as retire_one_covered_typed_source,
)
from .ready_custody import (
    ReadyBundleResult as ReadyBundleResult,
)
from .ready_custody import (
    ReadyCustodyCache as ReadyCustodyCache,
)
from .ready_custody import (
    ReadyDurabilityFatalError as ReadyDurabilityFatalError,
)
from .ready_custody import (
    SourceRevision as SourceRevision,
)
from .ready_custody import (
    source_revision as source_revision,
)
from .ready_ledger import (
    ReadyBundleError as ReadyBundleError,
)
from .ready_ledger import (
    publication_contract_state as publication_contract_state,
)
from .ready_ledger import (
    v2_config_sha256,
)
from .ready_storage import (
    ReadySpaceError as ReadySpaceError,
)
from .ready_v2_stage import TypedCohort, V2ResumeContext
from .salvage_admission import admissions_before_salvage_permit, pending_salvage_legs, resolve_numbered_replays
from .salvage_projection import FrozenSalvageLeg


def finalize_public_audio_v2(
    audio_store: InternalAudioStore,
    sources: tuple[TypedPublicationSource, ...] | list[TypedPublicationSource],
    ready_root: Path,
    options: PublicAudioV2Options,
) -> ReadyOutcome:
    """Publish or resume one v2 cohort under the durable v2 contract."""
    with audio_store.publication_reader():
        return _finalize_public_audio_v2(audio_store, sources, ready_root, options)


def _finalize_public_audio_v2(
    audio_store: InternalAudioStore,
    sources: tuple[TypedPublicationSource, ...] | list[TypedPublicationSource],
    ready_root: Path,
    options: PublicAudioV2Options,
) -> ReadyOutcome:
    validate_typed_request(options.frontier, options.drained, options.page_limit)
    publication_contract_state(audio_store.state_db)
    ready_storage.prepare_directory(ready_root)
    ready_storage.require_shared_ready_directory(ready_root)
    threshold = ceil(options.config.target_audio_seconds * 50)
    cohort = load_active_typed_cohort(audio_store)
    stats: ReadyPublicationStats | None = None
    prepared_slices: tuple[TypedSlice, ...] | None = None
    custody_cache = options.custody_cache
    if cohort is None:
        admitted = _admit_new_cohort(audio_store, sources, ready_root, options, threshold)
        if isinstance(admitted, ReadyOutcome):
            return admitted
        cohort, prepared_slices, stats, custody_cache = admitted
    published, custody_cache = ready_cohort.resume_v2_cohort(
        audio_store,
        cohort,
        V2ResumeContext(
            ready_root,
            options.clock_state,
            options.page_limit,
            custody_cache,
            prepared_slices,
        ),
    )
    return ReadyOutcome(
        ReadyOutcomeState.PUBLISHED if published else ReadyOutcomeState.WAITING,
        tuple(published),
        None if published else "already_published",
        bool(cohort.admissions) and not published,
        stats=stats,
        custody_cache=custody_cache,
    )


def _admit_new_cohort(
    audio_store: InternalAudioStore,
    sources: tuple[TypedPublicationSource, ...] | list[TypedPublicationSource],
    ready_root: Path,
    options: PublicAudioV2Options,
    threshold: int,
) -> tuple[TypedCohort, tuple[TypedSlice, ...], ReadyPublicationStats, ReadyCustodyCache] | ReadyOutcome:
    permit = physical_cohort_permit(audio_store.state_db, sources)
    admission_frontier = historical_admission_frontier(
        audio_store.state_db,
        physical_requested_frontier(audio_store.state_db, permit.repeat_end)
        if permit is not None
        else options.frontier,
        frozenset(source.source.source_id for source in sources),
    )
    custody_cache = ready_custody.v2_ready_custody(ready_root, audio_store.state_db, options.custody_cache)
    admissions = typed_source_admissions(audio_store, sources, admission_frontier)
    previous = v2_frontier(audio_store.state_db)
    with (
        closing(audio_store.state_db.open_connection(read_only=True)) as connection,
        audio_store.state_db.access(connection),
    ):
        connection.execute("BEGIN")
        salvage = pending_salvage_legs(connection, None if previous is None else previous.sequence)
        if salvage and not options.drained:
            admissions = admissions_before_salvage_permit(connection, admissions, salvage)
    if permit is not None:
        admissions = tuple(item for item in admissions if item.snapshot.source_id == permit.repeat_id)
        threshold = 1
    elif options.drained:
        admissions, threshold = ordered_flush_admissions(audio_store.state_db, admissions, threshold)
    require_typed_admissions_current(audio_store, admissions)
    if not options.drained and permit is None and not salvage:
        return ReadyOutcome(
            ReadyOutcomeState.WAITING,
            reason="waiting_for_drain",
            remaining_at_frontier=bool(admissions),
            custody_cache=custody_cache,
        )
    return _prepare_cohort_admission(
        audio_store,
        admissions,
        custody_cache,
        (admission_frontier, options.page_limit, threshold),
        salvage,
    )


def _prepare_cohort_admission(
    audio_store: InternalAudioStore,
    admissions: tuple[TypedAdmission, ...],
    custody_cache: ReadyCustodyCache,
    target: tuple[int | None, int, int],
    salvage: tuple[FrozenSalvageLeg, ...] = (),
) -> tuple[TypedCohort, tuple[TypedSlice, ...], ReadyPublicationStats, ReadyCustodyCache] | ReadyOutcome:
    admission_frontier, page_limit, threshold = target
    frontier = v2_frontier(audio_store.state_db)
    cache_key = normalized_wait_key(admissions, custody_cache.custody, threshold, frontier)
    cached = None if salvage else cached_normalized_wait(audio_store, admissions, cache_key, threshold, custody_cache)
    if cached is not None:
        return cached
    admissions = cover_typed_full_replays(audio_store, admissions, custody_cache.custody, page_limit)
    require_typed_admissions_current(audio_store, admissions)
    summary = (
        disjoint_packet_summary(audio_store, admissions, custody_cache.custody, page_limit, threshold)
        if not salvage
        and (frontier is None or all(item.snapshot.sequence_start > frontier.sequence for item in admissions))
        else None
    )
    if summary is not None and summary[0] < threshold:
        persist_typed_packet_summaries(audio_store, summary[1])
        require_typed_admissions_current(audio_store, admissions)
        require_typed_summary_certification_current(audio_store, admissions)
        return ReadyOutcome(
            ReadyOutcomeState.WAITING,
            reason="waiting_for_threshold",
            remaining_at_frontier=bool(admissions),
            stats=summary[2],
            custody_cache=custody_cache,
        )
    try:
        slices = ready_admission.normalize_typed_admissions(
            admissions, page_limit, custody_cache.custody, () if summary is None else summary[1], frontier
        )
    except TypedAdmissionConflictError as error:
        admission = next(item for item in admissions if item.snapshot.source_id == error.source_id)
        block_typed_custody_conflict(audio_store, admission)
        raise
    require_typed_admissions_current(audio_store, admissions)
    require_slices_after_v2_frontier(slices, frontier)
    if salvage:
        with (
            closing(audio_store.state_db.open_connection(read_only=True)) as connection,
            audio_store.state_db.access(connection),
        ):
            connection.execute("BEGIN")
            salvage = resolve_numbered_replays(connection, salvage, slices)
    stats = typed_stats(admissions, slices, threshold)
    if salvage:
        stats = replace(
            stats,
            audio_packets=stats.audio_packets + sum(item.packet_count for item in salvage if item.replay_of is None),
        )
    if (not slices and not salvage) or stats.audio_packets < threshold:
        require_typed_summary_certification_current(audio_store, admissions)
        persist_normalized_wait(audio_store, cache_key, bool(admissions) or bool(salvage), stats)
        return ReadyOutcome(
            ReadyOutcomeState.WAITING,
            reason="waiting_for_threshold",
            remaining_at_frontier=bool(admissions) or bool(salvage),
            stats=stats,
            custody_cache=custody_cache,
        )
    cohort = create_typed_cohort(audio_store, admissions, threshold, admission_frontier, (v2_config_sha256(), salvage))
    return cohort, rebind_typed_slices(slices, cohort.admissions), stats, custody_cache

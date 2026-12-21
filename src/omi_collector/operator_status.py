"""Read-only operator summary from bounded collector evidence."""

from __future__ import annotations

import os
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import cast

from omi_collector.capture.adapters.ble_scan_health_store import read_ble_scan_incident_summary
from omi_collector.capture.adapters.collector_state_db import (
    StateDB,
    StateDBError,
    StateKind,
)
from omi_collector.capture.adapters.confirmed_loss import (
    ConfirmedLossError,
    ConfirmedLossFact,
    read_confirmed_losses,
)
from omi_collector.capture.adapters.firmware_observations import FirmwareObservation, read_firmware_observations
from omi_collector.capture.adapters.operational_status import (
    OperationalIdentity,
    OperationalStatusError,
    read_operational_status,
)
from omi_collector.capture.adapters.operator_status_queries import (
    FramingConflictRow,
    FramingObservationRow,
    FramingSourceRow,
    read_audio_custody_counts,
    read_unresolved_framing_conflicts,
    read_unresolved_framing_observations,
    read_unresolved_framing_sources,
)
from omi_collector.capture.adapters.quality_metrics import (
    QualityMetricsError,
    read_quality_events,
    validate_quality_event,
)
from omi_collector.capture.adapters.runtime_status_projection import read_runtime_status
from omi_collector.capture.application.operational_telemetry import system_host_boot_id
from omi_collector.capture.domain.ring_protocol import RECORD_SIZE
from omi_collector.json_type_guards import is_dict as _is_dict
from omi_collector.spool_metrics import collect_spool_window_metrics
from omi_collector.storage_layout import StorageLayout

_OPERATIONAL_ATTENTION = {
    "quality": "quality_metrics_unavailable",
    "publication": "ready_publication_blocked",
    "clock": "clock_correction_blocked",
}


class OperatorStatusError(ValueError):
    """Bounded observability evidence is malformed or unsafe."""


@dataclass(frozen=True, slots=True)
class _QualityWindow:
    advertisements: int = 0
    transfer_sessions: int = 0
    completed_transfers: int = 0
    retryable_transfers: int = 0
    written_raw_bytes: int = 0
    active_read_elapsed_ms: int = 0
    loss_events: int = 0
    missing_records: int = 0
    missing_raw_bytes: int = 0
    clock_corrections: int = 0
    last_clock_correction_at: str | None = None
    last_clock_correction_drift_seconds: float | None = None
    last_advertisement_at: str | None = None
    last_advertisement_rssi_dbm: int | None = None
    last_transfer_at: str | None = None
    last_successful_transfer_at: str | None = None
    last_transfer_outcome: str | None = None
    last_transfer_termination_class: str | None = None
    transfer_outcomes: dict[str, int] = field(default_factory=dict)
    transfer_termination_classes: dict[str, int] = field(default_factory=dict)

    def as_dict(self) -> dict[str, object]:
        throughput = (
            self.written_raw_bytes * 1000 / self.active_read_elapsed_ms if self.active_read_elapsed_ms else None
        )
        return {
            "advertisements": self.advertisements,
            "completed_transfers": self.completed_transfers,
            "confirmed_loss_events": self.loss_events,
            "confirmed_lost_raw_bytes": self.missing_raw_bytes,
            "confirmed_lost_records": self.missing_records,
            "clock_corrections": self.clock_corrections,
            "last_advertisement_at": self.last_advertisement_at,
            "last_advertisement_rssi_dbm": self.last_advertisement_rssi_dbm,
            "last_clock_correction_at": self.last_clock_correction_at,
            "last_clock_correction_drift_seconds": self.last_clock_correction_drift_seconds,
            "last_successful_transfer_at": self.last_successful_transfer_at,
            "last_transfer_at": self.last_transfer_at,
            "last_transfer_outcome": self.last_transfer_outcome,
            "last_transfer_termination_class": self.last_transfer_termination_class,
            "pooled_written_bytes_per_second": throughput,
            "retryable_transfers": self.retryable_transfers,
            "transfer_outcomes": self.transfer_outcomes,
            "transfer_sessions": self.transfer_sessions,
            "transfer_termination_classes": self.transfer_termination_classes,
            "written_raw_bytes": self.written_raw_bytes,
        }


@dataclass(slots=True)
class _QualityAccumulator:
    advertisements: int = 0
    transfer_sessions: int = 0
    completed_transfers: int = 0
    retryable_transfers: int = 0
    written_raw_bytes: int = 0
    active_read_elapsed_ms: int = 0
    loss_events: int = 0
    missing_records: int = 0
    missing_raw_bytes: int = 0
    clock_corrections: int = 0
    last_clock_correction: tuple[datetime, float] | None = None
    last_advertisement: tuple[datetime, int] | None = None
    last_transfer: datetime | None = None
    last_success: datetime | None = None
    last_transfer_outcome: str | None = None
    last_transfer_termination_class: str | None = None
    transfer_outcomes: dict[str, int] = field(default_factory=dict)
    transfer_termination_classes: dict[str, int] = field(default_factory=dict)

    def build(self) -> _QualityWindow:
        return _QualityWindow(
            advertisements=self.advertisements,
            transfer_sessions=self.transfer_sessions,
            completed_transfers=self.completed_transfers,
            retryable_transfers=self.retryable_transfers,
            written_raw_bytes=self.written_raw_bytes,
            active_read_elapsed_ms=self.active_read_elapsed_ms,
            loss_events=self.loss_events,
            missing_records=self.missing_records,
            missing_raw_bytes=self.missing_raw_bytes,
            clock_corrections=self.clock_corrections,
            last_clock_correction_at=_iso(self.last_clock_correction[0]) if self.last_clock_correction else None,
            last_clock_correction_drift_seconds=self.last_clock_correction[1] if self.last_clock_correction else None,
            last_advertisement_at=_iso(self.last_advertisement[0]) if self.last_advertisement else None,
            last_advertisement_rssi_dbm=self.last_advertisement[1] if self.last_advertisement else None,
            last_transfer_at=_iso(self.last_transfer),
            last_successful_transfer_at=_iso(self.last_success),
            last_transfer_outcome=self.last_transfer_outcome,
            last_transfer_termination_class=self.last_transfer_termination_class,
            transfer_outcomes=dict(self.transfer_outcomes),
            transfer_termination_classes=dict(self.transfer_termination_classes),
        )


@dataclass(frozen=True, slots=True)
class _QualityEvent:
    event: str
    timestamp: datetime
    advertisement_rssi_dbm: int | None = None
    outcome: str | None = None
    termination_class: str | None = None
    written_raw_bytes: int = 0
    active_read_elapsed_ms: int = 0
    missing_record_count: int = 0
    missing_raw_bytes: int = 0
    reason: str | None = None
    loss_id: str | None = None
    drift_seconds: float | None = None


def collect_operator_status(
    layout: StorageLayout,
    *,
    hours: int,
    now: datetime | None = None,
    identity: OperationalIdentity | None = None,
) -> dict[str, object]:
    """Summarize current device state, publication evidence, and recent quality events."""
    if isinstance(hours, bool) or not isinstance(hours, int) or hours <= 0:
        raise OperatorStatusError("hours must be positive")
    end = now or datetime.now(UTC)
    if end.tzinfo is None:
        raise OperatorStatusError("status clock must be timezone-aware")
    from omi_collector.state_migration import StateMigrationError, open_status_state

    try:
        db = open_status_state(layout)
        observations = read_firmware_observations(db)
        spool = collect_spool_window_metrics(
            layout.publication.root,
            state_db=db,
        )
        confirmed_losses = read_confirmed_losses(
            db,
            allow_missing=db.get(StateKind.OPERATIONAL_STATUS, "current") is None,
        )
        quality = _quality_window(
            db,
            end.astimezone(UTC) - timedelta(hours=hours),
            end.astimezone(UTC),
            confirmed_losses=confirmed_losses,
        )
        current_identity = identity or OperationalIdentity(system_host_boot_id(), os.environ.get("INVOCATION_ID"))
        operational_status = read_operational_status(db, current_identity)
        runtime, custody_holds, audio_integrity, ble_scan_incident, generated = _read_dated_runtime_status(
            db, end, operational_status, current_identity
        )
    except (
        ConfirmedLossError,
        QualityMetricsError,
        StateDBError,
        ValueError,
        OperationalStatusError,
        StateMigrationError,
    ) as error:
        raise OperatorStatusError(str(error)) from error
    device = _device_status(observations[0]) if observations else None
    window_status = _window_status(quality, operational_status=operational_status)
    if runtime["attention_reasons"]:
        window_status = "attention"
    if ble_scan_incident["active"]:
        window_status = "attention"
    if (
        audio_integrity["unresolved_source_count"]
        or audio_integrity["unresolved_observation_count"]
        or audio_integrity["unresolved_conflict_count"]
    ):
        window_status = "attention"
    return {
        "audio_integrity": audio_integrity,
        "device": device,
        "generated_at": generated.isoformat(timespec="milliseconds"),
        "publication": spool.as_dict(),
        "quality_window": quality.as_dict(),
        "custody_holds": custody_holds,
        "ble_scan_incident": ble_scan_incident,
        "runtime": runtime,
        "schema_version": 4,
        "status": window_status,
        "window_hours": hours,
    }


def _audio_integrity_summary(db: StateDB) -> dict[str, object]:
    """Project only unresolved framing metadata, never its audio bytes."""
    observations: dict[tuple[str, int], dict[str, object]] = {}
    sources = _group_framing_sources(read_unresolved_framing_sources(db))
    for row in read_unresolved_framing_observations(db):
        _accumulate_framing_row(observations, row)
    conflict_summary = _finish_conflict_summary(read_unresolved_framing_conflicts(db))
    observation_summary = _finish_framing_summary(observations)
    source_summary = [_project_framing_source(source) for source in sources]
    retained_bytes = sum(cast(int, source["retained_raw_bytes"]) for source in source_summary)
    retained_bytes += sum(cast(int, item["retained_raw_bytes"]) for item in observation_summary)
    retained_bytes += sum(cast(int, item["retained_raw_bytes"]) for item in conflict_summary)
    return {
        "confirmed_malformed_observations": sum(
            cast(bool, item["confirmed_damage"]) and item["fault_offset_read_relative"] is not None
            for item in observation_summary
        ),
        "unresolved_conflict_count": len(conflict_summary),
        "unresolved_retained_storage_bytes": retained_bytes,
        "unresolved_observation_count": len(observation_summary),
        "unresolved_source_count": len(source_summary),
        "unresolved_sources": source_summary,
        "unresolved_observations": observation_summary,
        "unresolved_conflicts": conflict_summary,
    }


def _group_framing_sources(rows: tuple[FramingSourceRow, ...]) -> tuple[tuple[FramingSourceRow, ...], ...]:
    by_source: dict[str, list[FramingSourceRow]] = {}
    for row in rows:
        by_source.setdefault(row.source_id, []).append(row)
    return tuple(tuple(by_source[source_id]) for source_id in sorted(by_source))


def _project_framing_source(rows: tuple[FramingSourceRow, ...]) -> dict[str, object]:
    source = rows[0]
    if any(
        row.sequence_start != source.sequence_start
        or row.committed_count != source.committed_count
        or row.verified_count != source.verified_count
        or (row.tail_generation, row.tail_offset, row.tail_size)
        != (source.tail_generation, source.tail_offset, source.tail_size)
        for row in rows[1:]
    ):
        raise OperatorStatusError("framing source custody rows disagree")
    canonical_starts = [source.verified_count]
    for row in rows:
        if row.verified_conflict:
            conflict_start = max(source.sequence_start, row.confirmed_frontier) - source.sequence_start
            canonical_starts.append(conflict_start)
    canonical_start = min(canonical_starts)
    if canonical_start > source.committed_count:
        raise OperatorStatusError("framing canonical suffix is invalid")
    canonical_end = source.committed_count
    canonical_bytes = (canonical_end - canonical_start) * RECORD_SIZE
    retained_bytes = canonical_bytes
    canonical_range = (
        {"start": canonical_start * RECORD_SIZE, "end": canonical_end * RECORD_SIZE}
        if canonical_start < canonical_end
        else None
    )
    tail: dict[str, object] | None = None
    if source.tail_offset is not None and source.tail_size is not None and source.tail_generation is not None:
        tail = {
            "local_reference": {"source_id": source.source_id, "leg_generation": source.tail_generation},
            "source_relative_byte_range": {
                "start": source.tail_offset,
                "end": source.tail_offset + source.tail_size,
            },
            "retained_raw_bytes": source.tail_size,
        }
        retained_bytes += source.tail_size
    return {
        "local_reference": {"source_id": source.source_id},
        "incident_ids": sorted({row.incident_id for row in rows}),
        "canonical_unverified_records": canonical_end - canonical_start,
        "canonical_unverified_byte_range": canonical_range,
        "retained_raw_bytes": retained_bytes,
        "tail": tail,
    }


def _accumulate_framing_row(observations: dict[tuple[str, int], dict[str, object]], row: FramingObservationRow) -> None:
    key = (row.source_id, row.leg_generation)
    observation: dict[str, object] | None = observations.get(key)
    read_begin = {"start_sequence": row.read_start, "packet_count": row.read_count}
    if observation is None:
        observation = {
            "incident_id": row.incident_id,
            "confirmed_damage": row.confirmed_damage,
            "local_reference": {"source_id": row.source_id, "leg_generation": row.leg_generation},
            "read_begin": read_begin,
            "fault_offset_read_relative": row.fault_offset,
            "prefix_record_count": row.prefix_record_count,
            "read_relative_byte_ranges": [],
            "_tail_range": row.tail_range,
            "_source_start": row.source_start,
            "_read_start": row.read_start,
        }
        observations[key] = observation
    elif (
        observation["incident_id"] != row.incident_id
        or observation["confirmed_damage"] is not row.confirmed_damage
        or observation["read_begin"] != read_begin
        or any(
            observation[key] != value
            for key, value in (
                ("fault_offset_read_relative", row.fault_offset),
                ("prefix_record_count", row.prefix_record_count),
                ("_tail_range", row.tail_range),
                ("_source_start", row.source_start),
            )
        )
    ):
        raise OperatorStatusError("framing observation rows disagree")
    if row.chunk_range is not None:
        _append_read_range(observation, *row.chunk_range)


def _finish_framing_summary(observations: dict[tuple[str, int], dict[str, object]]) -> list[dict[str, object]]:
    summary: list[dict[str, object]] = []
    for observation in observations.values():
        tail_range = cast(tuple[int, int] | None, observation.pop("_tail_range"))
        source_start = cast(int, observation.pop("_source_start"))
        read_start = cast(int, observation.pop("_read_start"))
        if tail_range is not None:
            ranges = cast(list[dict[str, int]], observation["read_relative_byte_ranges"])
            _append_range_json(ranges, tail_range[0], tail_range[1])
        prefix_count = cast(int, observation["prefix_record_count"])
        prefix_start = (read_start - source_start) * RECORD_SIZE
        observation["prefix_source_relative_byte_range"] = (
            {"start": prefix_start, "end": prefix_start + prefix_count * RECORD_SIZE} if prefix_count else None
        )
        observation["retained_raw_bytes"] = sum(
            byte_range["end"] - byte_range["start"]
            for byte_range in cast(list[dict[str, int]], observation["read_relative_byte_ranges"])
        )
        summary.append(observation)
    summary.sort(
        key=lambda item: (
            cast(dict[str, object], item["local_reference"])["source_id"],
            cast(dict[str, object], item["local_reference"])["leg_generation"],
        )
    )
    return summary


def _append_read_range(observation: dict[str, object], start: int, end: int) -> None:
    ranges = cast(list[dict[str, int]], observation["read_relative_byte_ranges"])
    _append_range_json(ranges, start, end)


def _append_range_json(ranges: list[dict[str, int]], start: int, end: int) -> None:
    if ranges and start < ranges[-1]["end"]:
        raise OperatorStatusError("framing observation byte ranges overlap")
    if ranges and start == ranges[-1]["end"]:
        ranges[-1]["end"] = end
    else:
        ranges.append({"start": start, "end": end})


def _finish_conflict_summary(rows: tuple[FramingConflictRow, ...]) -> list[dict[str, object]]:
    return [
        {
            "local_reference": {"source_id": row.source_id, "leg_generation": row.leg_generation},
            "chunk_ordinal": row.chunk_ordinal,
            "source_relative_byte_ranges": [{"start": row.byte_offset, "end": row.byte_offset + row.size}],
            "retained_raw_bytes": row.size,
            "reason": row.reason,
        }
        for row in rows
    ]


def _read_dated_runtime_status(
    db: StateDB, now: datetime, operational_status: dict[str, str], identity: OperationalIdentity
) -> tuple[dict[str, object], int, dict[str, object], dict[str, object], datetime]:
    projection = read_runtime_status(db) or {}
    custody = read_audio_custody_counts(db)
    audio_integrity = _audio_integrity_summary(db)
    ble_scan_incident = read_ble_scan_incident_summary(db)
    generated = now.astimezone(UTC)
    runtime = _project_runtime_status(projection, generated, operational_status, identity)
    runtime["saved_unfinished_records"] = custody.saved_records
    return runtime, custody.holds, audio_integrity, ble_scan_incident, generated


def _resolve_runtime_state(current: dict[str, object], identity: OperationalIdentity) -> tuple[object, bool]:
    """Return the effective runtime state and whether a transfer belongs to this invocation."""
    state = current.get("status", "unknown")
    active = (
        state == "progress"
        and identity.invocation_id is not None
        and current.get("invocation_id") == identity.invocation_id
    )
    if state == "progress" and not active:
        state = "unknown"
    return ("transferring" if active else state), active


def _project_link_view(
    projection: dict[str, object], now: datetime, identity: OperationalIdentity
) -> tuple[dict[str, object] | None, dict[object, object] | None, dict[str, object]]:
    """Project link observation details scoped to the active invocation."""
    raw_link = projection.get("ble_link_status")
    link = raw_link if _is_dict(raw_link) else {}
    if identity.invocation_id is not None and link.get("invocation_id") != identity.invocation_id:
        link = {}
    raw_history = link.get("last_observed_phy")
    history = dict(raw_history) if _is_dict(raw_history) else None
    observed_at = history.get("observed_at") if history is not None else None
    if history is not None and isinstance(observed_at, str):
        history["age_seconds"] = max(0, int((now - datetime.fromisoformat(observed_at)).total_seconds()))
    link_state = link.get("state")
    if identity.invocation_id is None or not isinstance(link_state, str):
        link_state = "unknown"
    observation_state: dict[str, object] = {
        "state": {"connected": "pending", "disconnected": "not_connected"}.get(link_state, link_state),
        "observed_at": link.get("state_at") if identity.invocation_id is not None else None,
        "reason": link.get("reason") if identity.invocation_id is not None else None,
    }
    if identity.invocation_id is not None and link.get("disconnect_reason_name") is not None:
        observation_state["disconnect_reason_name"] = link["disconnect_reason_name"]
    return _last_link_observation(link, now), history, observation_state


def _project_runtime_status(
    projection: dict[str, object], now: datetime, operational_status: dict[str, str], identity: OperationalIdentity
) -> dict[str, object]:
    """Derive the operator view from one already-read runtime snapshot."""
    latest = _dated_projection(projection, "progress", "updated_at")
    observation = _dated_projection(projection, "observation", "observation_at")
    battery_observation = _dated_projection(projection, "battery_observation", "battery_observed_at")
    error = _dated_projection(projection, "last_error", "last_error_at")
    current = latest[1] if latest else {}
    observed = observation[1] if observation else {}
    battery = battery_observation[1] if battery_observation else {}
    rssi_at = projection.get("connection_rssi_observed_at")
    state, active = _resolve_runtime_state(current, identity)
    last_link, history, link_state = _project_link_view(projection, now, identity)
    return {
        "attention_reasons": sorted(
            _OPERATIONAL_ATTENTION[name] for name, status in operational_status.items() if status == "blocked"
        ),
        "battery_percent": battery.get("battery_percent"),
        "battery_observed_at": _iso(battery_observation[0]) if battery_observation else None,
        "connection_rssi_dbm": projection.get("connection_rssi_dbm"),
        "connection_rssi_observed_at": _iso(datetime.fromisoformat(rssi_at)) if isinstance(rssi_at, str) else None,
        "firmware": observed.get("firmware"),
        "last_error": _runtime_error(error),
        "last_link_observation": last_link,
        "last_observed_phy": history,
        "link_observation_state": link_state,
        "operational_status": operational_status,
        "state": state,
        "updated_at": _iso(latest[0]) if latest else None,
        "updated_age_seconds": max(0, int((now - latest[0]).total_seconds())) if latest else None,
        "transfer": project_active_transfer(current) if active else None,
    }


def _last_link_observation(link: dict[object, object], now: datetime) -> dict[str, object] | None:
    timestamp = link.get("state_at")
    if not isinstance(timestamp, str):
        return None
    return {
        "state": link.get("state"),
        "reason": link.get("reason"),
        "disconnect_reason_name": link.get("disconnect_reason_name"),
        "observed_at": timestamp,
        "age_seconds": max(0, int((now - datetime.fromisoformat(timestamp)).total_seconds())),
    }


def _dated_projection(
    projection: dict[str, object], value_key: str, time_key: str
) -> tuple[datetime, dict[str, object]] | None:
    value = projection.get(value_key)
    timestamp = projection.get(time_key)
    if not _is_dict(value) or not isinstance(timestamp, str):
        return None
    return datetime.fromisoformat(timestamp), cast(dict[str, object], value)


def _runtime_error(error: tuple[datetime, dict[str, object]] | None) -> dict[str, object] | None:
    if error is None:
        return None
    timestamp, progress = error
    return {
        "error_message": progress.get("error_message"),
        "error_type": progress.get("error_type"),
        "lock_context": progress.get("lock_context"),
        "occurred_at": _iso(timestamp),
        "phase": progress.get("phase"),
    }


def project_active_transfer(progress: dict[str, object]) -> dict[str, object]:
    completed = progress.get("records_completed")
    total = progress.get("records_total")
    fraction = completed / total if isinstance(completed, int) and isinstance(total, int) and total > 0 else None
    keys = (
        "bytes_per_second",
        "eta_seconds",
        "payload_bytes",
        "records_completed",
        "records_per_second",
        "records_total",
        "remaining_bytes",
        "remaining_packets",
        "total_bytes",
    )
    return {"fraction_complete": fraction, **{key: progress.get(key) for key in keys}}


def _device_status(observation: FirmwareObservation) -> dict[str, object]:
    read_sequence = observation.read_sequence
    write_sequence = observation.write_sequence
    return {
        "capacity_packets": observation.capacity_packets,
        "dropped_packets": observation.dropped_packets,
        "read_sequence": read_sequence,
        "unread_bytes": (write_sequence - read_sequence) * observation.packet_size,
        "unread_packets": write_sequence - read_sequence,
        "write_sequence": write_sequence,
    }


def _window_status(quality: _QualityWindow, *, operational_status: dict[str, str]) -> str:
    if quality.last_transfer_termination_class in {"cancelled", "fatal_error", "teardown_interrupted"}:
        return "attention"
    if "blocked" in operational_status.values():
        return "attention"
    return (
        "ok"
        if quality.completed_transfers and all(state == "clear" for state in operational_status.values())
        else "unknown"
    )


def _quality_window(
    db: StateDB,
    start: datetime,
    end: datetime,
    *,
    confirmed_losses: tuple[ConfirmedLossFact, ...] = (),
) -> _QualityWindow:
    accumulator = _QualityAccumulator()
    facts_by_id = {fact.loss_id: fact for fact in confirmed_losses}
    _accumulate_confirmed_loss_facts(accumulator, confirmed_losses, start, end)
    for row in read_quality_events(db, start, end):
        event = _decode_quality_event(row)
        if event.loss_id is not None:
            _validate_loss_projection(event, facts_by_id)
            continue
        _accumulate_quality_event(accumulator, event, start, end)
    return accumulator.build()


def _accumulate_confirmed_loss_facts(
    accumulator: _QualityAccumulator,
    facts: tuple[ConfirmedLossFact, ...],
    start: datetime,
    end: datetime,
) -> None:
    relevant = [fact for fact in facts if start <= datetime.fromisoformat(fact.occurred_at).astimezone(UTC) <= end]
    intervals_by_attempt: dict[str, list[tuple[int, int]]] = {}
    for fact in relevant:
        intervals_by_attempt.setdefault(fact.attempt_id, []).append((fact.start_sequence, fact.end_sequence))
    for intervals in intervals_by_attempt.values():
        event_count, union_size = _union_interval_stats(intervals)
        accumulator.loss_events += event_count
        accumulator.missing_records += union_size
        accumulator.missing_raw_bytes += union_size * RECORD_SIZE


def _union_interval_stats(intervals: Iterable[tuple[int, int]]) -> tuple[int, int]:
    ordered = sorted(intervals)
    if not ordered:
        return 0, 0
    components = 1
    total = 0
    current_start, current_end = ordered[0]
    for start, end in ordered[1:]:
        if start > current_end:
            total += current_end - current_start
            current_start, current_end = start, end
            components += 1
        else:
            current_end = max(current_end, end)
    return components, total + current_end - current_start


def _validate_loss_projection(event: _QualityEvent, facts_by_id: dict[str, ConfirmedLossFact]) -> None:
    fact = facts_by_id.get(event.loss_id or "")
    if fact is None:
        raise OperatorStatusError("keyed sequence loss is missing from confirmed-loss ledger")
    if (
        fact.missing_record_count != event.missing_record_count
        or fact.missing_raw_bytes != event.missing_raw_bytes
        or fact.reason != event.reason
    ):
        raise OperatorStatusError("keyed sequence loss does not match confirmed-loss ledger")


def _accumulate_quality_event(
    accumulator: _QualityAccumulator, event: _QualityEvent, start: datetime, end: datetime
) -> None:
    if not start <= event.timestamp <= end:
        return
    if event.event == "advertisement_observation":
        _accumulate_advertisement(accumulator, event)
    elif event.event == "transfer_session":
        _accumulate_transfer(accumulator, event)
    elif event.event == "sequence_loss":
        _accumulate_loss(accumulator, event)
    else:
        _accumulate_clock_correction(accumulator, event)


def _accumulate_advertisement(accumulator: _QualityAccumulator, event: _QualityEvent) -> None:
    rssi = event.advertisement_rssi_dbm
    if rssi is None:
        raise OperatorStatusError("advertisement event has invalid advertisement_rssi_dbm")
    accumulator.advertisements += 1
    if accumulator.last_advertisement is None or event.timestamp > accumulator.last_advertisement[0]:
        accumulator.last_advertisement = (event.timestamp, rssi)


def _accumulate_transfer(accumulator: _QualityAccumulator, event: _QualityEvent) -> None:
    termination_class = event.termination_class
    outcome = event.outcome
    if termination_class is None or outcome is None:
        raise OperatorStatusError("transfer event is incomplete")
    accumulator.transfer_sessions += 1
    accumulator.written_raw_bytes += event.written_raw_bytes
    accumulator.active_read_elapsed_ms += event.active_read_elapsed_ms
    accumulator.transfer_outcomes[outcome] = accumulator.transfer_outcomes.get(outcome, 0) + 1
    accumulator.transfer_termination_classes[termination_class] = (
        accumulator.transfer_termination_classes.get(termination_class, 0) + 1
    )
    if accumulator.last_transfer is None or event.timestamp > accumulator.last_transfer:
        accumulator.last_transfer = event.timestamp
        accumulator.last_transfer_outcome = outcome
        accumulator.last_transfer_termination_class = termination_class
    if termination_class == "completed":
        accumulator.completed_transfers += 1
        accumulator.last_success = (
            max(event.timestamp, accumulator.last_success) if accumulator.last_success else event.timestamp
        )
    elif termination_class == "retryable_error":
        accumulator.retryable_transfers += 1


def _accumulate_loss(accumulator: _QualityAccumulator, event: _QualityEvent) -> None:
    accumulator.loss_events += 1
    accumulator.missing_records += event.missing_record_count
    accumulator.missing_raw_bytes += event.missing_raw_bytes


def _accumulate_clock_correction(accumulator: _QualityAccumulator, event: _QualityEvent) -> None:
    drift = event.drift_seconds
    if drift is None:
        raise OperatorStatusError("clock correction event is incomplete")
    accumulator.clock_corrections += 1
    if accumulator.last_clock_correction is None or event.timestamp > accumulator.last_clock_correction[0]:
        accumulator.last_clock_correction = (event.timestamp, drift)


def _decode_quality_event(row: dict[str, object]) -> _QualityEvent:
    timestamp = validate_quality_event(row)
    event = cast(str, row["event"])
    if event == "advertisement_observation":
        return _decode_advertisement(row, timestamp)
    if event == "transfer_session":
        return _decode_transfer(row, timestamp)
    if event == "sequence_loss":
        return _decode_loss(row, timestamp)
    if event == "clock_correction":
        return _decode_clock_correction(row, timestamp)
    raise AssertionError("validated quality event has an unsupported type")


def _decode_advertisement(row: dict[str, object], timestamp: datetime) -> _QualityEvent:
    return _QualityEvent(
        "advertisement_observation",
        timestamp,
        advertisement_rssi_dbm=cast(int, row["advertisement_rssi_dbm"]),
    )


def _decode_transfer(row: dict[str, object], timestamp: datetime) -> _QualityEvent:
    return _QualityEvent(
        "transfer_session",
        timestamp,
        outcome=cast(str, row["outcome"]),
        termination_class=cast(str, row["termination_class"]),
        written_raw_bytes=cast(int, row["written_raw_bytes"]),
        active_read_elapsed_ms=cast(int, row["active_read_elapsed_ms"]),
    )


def _decode_loss(row: dict[str, object], timestamp: datetime) -> _QualityEvent:
    return _QualityEvent(
        "sequence_loss",
        timestamp,
        missing_record_count=cast(int, row["missing_record_count"]),
        missing_raw_bytes=cast(int, row["missing_raw_bytes"]),
        reason=cast(str, row["reason"]),
        loss_id=cast(str | None, row.get("loss_id")),
    )


def _decode_clock_correction(row: dict[str, object], timestamp: datetime) -> _QualityEvent:
    drift = cast(int | float, row["drift_seconds"])
    return _QualityEvent("clock_correction", timestamp, drift_seconds=float(drift))


def _iso(value: datetime | None) -> str | None:
    return value.astimezone(UTC).isoformat(timespec="milliseconds") if value else None

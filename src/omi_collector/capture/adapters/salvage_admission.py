"""Select settled physical READs covered by a durable empty-ring observation."""

from __future__ import annotations

import sqlite3
from dataclasses import replace
from typing import cast

from ..domain.physical_recovery import RECORD_SIZE
from .collector_state_db import StateDBError, StateKind, StateTransaction
from .internal_audio_store import encode_uint64
from .physical_receipts import PhysicalHead, physical_read_head
from .ready_admission import TypedAdmission, TypedSlice
from .ready_ledger import salvage_receipt_bound, valid_ledger_entry
from .salvage_projection import (
    FrozenSalvageLeg,
    freeze_salvage_leg,
    proven_complete_replay,
    proven_observed_replay,
    salvage_leg_from_payload,
)
from .salvage_retention import terminal_authorization_valid


def pending_salvage_legs(
    connection: sqlite3.Connection, published_frontier: int | None
) -> tuple[FrozenSalvageLeg, ...]:
    """Freeze eligible future READs without assigning their bytes device sequences."""
    if not connection.in_transaction:
        raise StateDBError("salvage admission requires a stable snapshot")
    state = StateTransaction(connection)
    permit = state.get(StateKind.SALVAGE_DRAIN_PERMIT, "current")
    if permit is None:
        return ()
    observed_head, order_limit = _salvage_permit(permit)
    published_start = _published_salvage_start(connection, state)
    if published_start is not None:
        published_frontier = (
            max(published_frontier, published_start) if published_frontier is not None else published_start
        )
    rows = cast(
        list[tuple[str, int]],
        connection.execute(
            "SELECT s.source_id,l.leg_generation FROM capture_source s JOIN capture_read_leg l ON l.source_id=s.source_id "
            "WHERE s.source_type='quarantine' AND s.lifecycle='blocked' AND s.block_reason='framing_unresolved' "
            "AND l.verified_count IS NULL "
            "AND NOT EXISTS(SELECT 1 FROM capture_historical_custody h WHERE h.source_id=s.source_id) "
            "AND (EXISTS(SELECT 1 FROM capture_framing_incident i WHERE i.incident_id=s.source_id "
            "AND i.status='settled' AND i.verified_conflict=0) OR "
            "EXISTS(SELECT 1 FROM capture_recovery_candidate c JOIN capture_framing_incident i "
            "ON i.incident_id=c.incident_id WHERE c.source_id=s.source_id AND c.leg_generation=l.leg_generation "
            "AND i.status='settled' AND i.verified_conflict=0)) "
            "AND NOT EXISTS(SELECT 1 FROM capture_recovery_candidate c JOIN capture_framing_incident i "
            "ON i.incident_id=c.incident_id WHERE c.source_id=s.source_id AND c.leg_generation=l.leg_generation "
            "AND (i.status!='settled' OR i.verified_conflict!=0))"
        ).fetchall(),
    )
    candidates = [
        head
        for source_id, generation in rows
        if (
            head := _pending_head(
                connection, state, source_id, generation, (observed_head, order_limit, published_frontier)
            )
        )
        is not None
    ]
    candidates.sort(key=lambda item: item.order)
    if len({head.order for head in candidates}) != len(candidates):
        raise StateDBError("salvage READ order is ambiguous")
    result: list[FrozenSalvageLeg] = []
    for head in candidates:
        frozen = freeze_salvage_leg(connection, head)
        frozen = replace(frozen, loss_after=_loss_after(connection, head.source_id, head.read_start, head.size))
        result.append(frozen)
    return tuple(result)


def _published_salvage_start(connection: sqlite3.Connection, state: StateTransaction) -> int | None:
    """Hold late READs behind a physical start already bound to durable publication."""
    rows = cast(
        list[tuple[str]],
        connection.execute(
            "SELECT id FROM state WHERE kind=?", (StateKind.SALVAGE_PUBLICATION_RECEIPT.value,)
        ).fetchall(),
    )
    starts: list[int] = []
    for (key,) in rows:
        receipt = state.get(StateKind.SALVAGE_PUBLICATION_RECEIPT, key)
        if receipt is None or set(receipt) != {"version", "artifact_id", "descriptor_sha256", "disposition", "leg"}:
            raise StateDBError("salvage publication receipt is invalid")
        leg = salvage_leg_from_payload(receipt["leg"])
        if (
            type(receipt["version"]) is not int
            or receipt["version"] != 1
            or receipt["disposition"] != ("exact_replay" if leg.replay_of is not None else "emitted")
        ):
            raise StateDBError("salvage publication receipt is invalid")
        artifact = receipt.get("artifact_id")
        ledger = state.get(StateKind.READY_PUBLICATION, artifact) if isinstance(artifact, str) else None
        if (
            key != f"{leg.head.source_id}:{leg.head.generation}"
            or not valid_ledger_entry(artifact, ledger)
            or ledger is None
            or not salvage_receipt_bound(ledger, key, receipt)
        ):
            raise StateDBError("salvage publication receipt is invalid")
        if receipt.get("disposition") == "emitted":
            starts.append(leg.head.read_start)
    return max(starts, default=None)


def _salvage_permit(permit: dict[str, object]) -> tuple[int, int]:
    fields = {"version", "observed_head", "read_order_limit"}
    if set(permit) != fields or type(permit["version"]) is not int or permit["version"] != 1:
        raise StateDBError("salvage drain permit is invalid")
    values = (permit["observed_head"], permit["read_order_limit"])
    if any(type(value) is not int or cast(int, value) < 0 for value in values):
        raise StateDBError("salvage drain permit is invalid")
    return cast(tuple[int, int], values)


def _pending_head(
    connection: sqlite3.Connection,
    state: StateTransaction,
    source_id: str,
    generation: int,
    limits: tuple[int, int, int | None],
) -> PhysicalHead | None:
    marker = state.get(StateKind.SALVAGE_SOURCE_TERMINAL, source_id)
    progress = state.get(StateKind.SALVAGE_SOURCE_TERMINAL, f"progress:{source_id}")
    if marker is not None or progress is not None:
        if not terminal_authorization_valid(connection, source_id):
            raise StateDBError("salvage terminal authorization is invalid")
        return None
    if state.get(StateKind.CAPTURE_PHYSICAL_RECEIPT, f"head:{source_id}:{generation}") is None:
        return None
    head = physical_read_head(connection, source_id, generation)
    observed_head, order_limit, frontier = limits
    if not head.size or head.order >= order_limit or (frontier is not None and head.read_start <= frontier):
        return None
    if head.read_start > observed_head:
        raise StateDBError("salvage READ starts beyond the observed empty ring")
    # Receipt bindings were validated for the whole snapshot before selection.
    if state.get(StateKind.SALVAGE_PUBLICATION_RECEIPT, f"{source_id}:{generation}") is not None:
        return None
    return head


def _loss_after(connection: sqlite3.Connection, incident_id: str, start: int, size: int) -> bool:
    incident = cast(
        tuple[bytes, bytes] | None,
        connection.execute(
            "SELECT confirmed_frontier,settled_head FROM capture_framing_incident "
            "WHERE incident_id=? AND status='settled' AND verified_conflict=0 "
            "AND settlement_reason='device_head_passed_unresolved_frontier'",
            (incident_id,),
        ).fetchone(),
    )
    if incident is None:
        return False
    confirmed, settled = (int.from_bytes(value, "big") for value in incident)
    maximum_received = start + (size + RECORD_SIZE - 1) // RECORD_SIZE
    return confirmed == start and settled > maximum_received


def resolve_numbered_replays(
    connection: sqlite3.Connection, salvage: tuple[FrozenSalvageLeg, ...], slices: tuple[TypedSlice, ...]
) -> tuple[FrozenSalvageLeg, ...]:
    """Suppress a physical READ only when a later selected DONE proves every byte repeats."""
    result: list[FrozenSalvageLeg] = []
    for item in salvage:
        selected = item
        for source_id in {value.admission.snapshot.source_id for value in slices}:
            read_parameters = (source_id, item.head.read_start.to_bytes(8, "big"))
            rows = cast(
                list[tuple[int]],
                connection.execute(
                    "SELECT leg_generation FROM capture_read_leg WHERE source_id=? AND verified_count IS NOT NULL "
                    "AND read_start=? ORDER BY leg_generation",
                    read_parameters,
                ).fetchall(),
            )
            for (generation,) in rows:
                marker_parameters = (StateKind.CAPTURE_PHYSICAL_RECEIPT.value, f"head:{source_id}:{generation}")
                marker = cast(
                    object,
                    connection.execute(
                        "SELECT 1 FROM state WHERE kind=? AND id=?",
                        marker_parameters,
                    ).fetchone(),
                )
                if marker is None:
                    continue
                target = physical_read_head(connection, source_id, generation)
                end = target.read_start + (item.head.size + RECORD_SIZE - 1) // RECORD_SIZE
                covered = any(
                    value.admission.snapshot.source_id == source_id
                    and value.start_sequence <= target.read_start
                    and value.next_sequence >= end
                    for value in slices
                )
                if covered and proven_complete_replay(connection, item, target):
                    if item.loss_after:
                        incident_parameters = (item.head.source_id,)
                        row = cast(
                            tuple[bytes] | None,
                            connection.execute(
                                "SELECT settled_head FROM capture_framing_incident WHERE incident_id=?",
                                incident_parameters,
                            ).fetchone(),
                        )
                        if row is None or int.from_bytes(row[0], "big") > target.read_start + target.read_count:
                            raise StateDBError("partial replay does not resolve the observed loss")
                    selected = replace(item, replay_of=target, loss_after=False)
                    break
            if selected.replay_of is not None:
                break
        result.append(selected)
    return _resolve_observed_replays(connection, tuple(result))


def _resolve_observed_replays(
    connection: sqlite3.Connection, salvage: tuple[FrozenSalvageLeg, ...]
) -> tuple[FrozenSalvageLeg, ...]:
    result: list[FrozenSalvageLeg] = []
    for item in salvage:
        if result and item.replay_of is None and item.head.order == result[-1].head.order + 1:
            prior_head = result[-1].replay_of or result[-1].head
            prior_index = next((index for index, prior in enumerate(result) if prior.head == prior_head), None)
            if prior_index is not None and proven_observed_replay(connection, item, prior_head):
                prior = result[prior_index]
                result[prior_index] = replace(prior, loss_after=prior.loss_after or item.loss_after)
                item = replace(item, replay_of=prior_head, loss_after=False)
            elif (
                prior_index is not None
                and result[-1].replay_of is None
                and proven_observed_replay(connection, result[-1], item.head)
            ):
                prior = result[-1]
                result[-1] = replace(prior, replay_of=item.head, loss_after=False)
                item = replace(
                    item,
                    loss_after=item.loss_after
                    or _loss_after(connection, prior.head.source_id, item.head.read_start, item.head.size),
                )
        result.append(item)
    return tuple(result)


def admissions_before_salvage_permit(
    connection: sqlite3.Connection, admissions: tuple[TypedAdmission, ...], salvage: tuple[FrozenSalvageLeg, ...]
) -> tuple[TypedAdmission, ...]:
    """Keep verified audio proved to precede the empty-ring observation."""
    state = StateTransaction(connection)
    permit = state.get(StateKind.SALVAGE_DRAIN_PERMIT, "current")
    if permit is None or type(permit.get("read_order_limit")) is not int:
        raise StateDBError("salvage drain permit is invalid")
    limit = cast(int, permit["read_order_limit"])
    first_salvage = min(item.head.read_start for item in salvage)
    result: list[TypedAdmission] = []
    for admission in admissions:
        snapshot = admission.snapshot
        end = snapshot.sequence_start + admission.admitted_count
        rows = cast(
            list[tuple[int]],
            connection.execute(
                "SELECT leg_generation FROM capture_read_leg WHERE source_id=? AND verified_count>=? AND done_next>=? "
                "ORDER BY leg_generation",
                (snapshot.source_id, admission.admitted_count, encode_uint64(end)),
            ).fetchall(),
        )
        for (generation,) in rows:
            order = state.get(StateKind.CAPTURE_READ_ORDER, f"{snapshot.source_id}:{generation}")
            if order is None and end <= first_salvage:
                result.append(admission)
                break
            if order is not None and type(order.get("value")) is int and cast(int, order["value"]) < limit:
                result.append(admission)
                break
    return tuple(result)

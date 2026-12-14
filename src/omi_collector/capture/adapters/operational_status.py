"""Atomic, invocation-scoped operational status snapshot."""

from __future__ import annotations

import asyncio
import json
import os
import re
import stat
from collections.abc import Callable, Coroutine, Mapping
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from threading import Lock
from typing import Never, cast

from ..application.storage_fault import FatalInternalAudioStorageError, TransientInternalAudioStorageError
from ..domain.operational_status_machine import (
    OperationalDimension,
    OperationalSignal,
    OperationalState,
    PublicationOutcome,
    transition,
)
from .clock_state_store import ClockStateStore
from .collector_state_db import StateDB, StateDBError, StateKind

_MAX_SNAPSHOT_BYTES = 8_192
_BOOT_ID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\Z")
_INVOCATION_ID = re.compile(r"[0-9a-f]{32}\Z")
_DIMENSIONS = tuple(OperationalDimension)
_PUBLICATION_SIGNALS = {
    PublicationOutcome.BLOCKED: OperationalSignal.BLOCK,
    PublicationOutcome.PUBLISHED: OperationalSignal.CLEAR,
    PublicationOutcome.TRANSIENT: OperationalSignal.UNKNOWN,
    PublicationOutcome.WAITING: OperationalSignal.CLEAR,
}


class OperationalStatusError(RuntimeError):
    """The service could not safely read or persist operational status."""


type _StatusFailure = OperationalStatusError | FatalInternalAudioStorageError | TransientInternalAudioStorageError


@dataclass(frozen=True, slots=True)
class OperationalIdentity:
    boot_id: str
    invocation_id: str | None

    def __post_init__(self) -> None:
        if _BOOT_ID.fullmatch(self.boot_id) is None:
            raise OperationalStatusError("operational status boot identity is invalid")
        if self.invocation_id is not None and _INVOCATION_ID.fullmatch(self.invocation_id) is None:
            raise OperationalStatusError("operational status invocation identity is invalid")


class OperationalStatusStore:
    """Thread-safe service writer for one bounded, atomic status snapshot."""

    def __init__(self, db: StateDB, identity: OperationalIdentity) -> None:
        self.db = db
        self.identity = identity
        self._lock = Lock()
        self._proposal_lock = Lock()
        self._closed = False
        self._states: dict[OperationalDimension, OperationalState] = dict.fromkeys(
            _DIMENSIONS, OperationalState.UNKNOWN
        )
        self._failure: _StatusFailure | None = None
        self._waiters: list[tuple[asyncio.AbstractEventLoop, asyncio.Future[_StatusFailure]]] = []

    def initialize(self) -> None:
        """Load only a safe prior snapshot, then publish this invocation's state."""
        with self._proposal_lock:
            with self._lock:
                if self._closed:
                    raise OperationalStatusError("operational status writer is closed")
            try:
                previous = _read_snapshot(self.db)
            except StateDBError as error:
                raise OperationalStatusError("operational status database read failed") from error
            if previous is not None:
                prior_identity, prior_states = previous
                if prior_identity == self.identity:
                    with self._lock:
                        self._states = prior_states
                    return
                proposed = {
                    name: state if state is OperationalState.BLOCKED else OperationalState.UNKNOWN
                    for name, state in prior_states.items()
                }
            else:
                proposed = dict.fromkeys(_DIMENSIONS, OperationalState.UNKNOWN)
            self._persist(proposed)
            with self._lock:
                self._states = proposed

    def update(self, dimension: OperationalDimension, signal: OperationalSignal) -> None:
        with self._proposal_lock:
            with self._lock:
                if self._closed or self._failure is not None:
                    return
                proposed = self._states.copy()
            previous = proposed[dimension]
            try:
                state = transition(previous, signal)
                if state is previous:
                    return
                proposed[dimension] = state
                self._persist(proposed)
                with self._lock:
                    self._states = proposed
            except (
                OperationalStatusError,
                FatalInternalAudioStorageError,
                TransientInternalAudioStorageError,
            ) as error:
                self._latch_failure(error)
                return

    def record_publication_outcome(self, outcome: PublicationOutcome) -> None:
        if _PUBLICATION_SIGNALS.keys() != set(PublicationOutcome):
            raise AssertionError("publication outcome table is incomplete")
        self.update(OperationalDimension.QUALITY, OperationalSignal.UNCHANGED)
        self.update(OperationalDimension.CLOCK, OperationalSignal.UNCHANGED)
        signal = _PUBLICATION_SIGNALS[outcome]
        if outcome is PublicationOutcome.TRANSIENT:
            signal = (
                OperationalSignal.BLOCK
                if self.as_dict()[OperationalDimension.PUBLICATION.value] == OperationalState.BLOCKED.value
                else signal
            )
        self.update(OperationalDimension.PUBLICATION, signal)

    def close(self) -> None:
        with self._lock:
            self._closed = True

    def __enter__(self) -> OperationalStatusStore:
        return self

    def __exit__(self, *_args: object) -> None:
        self.close()

    @property
    def failure(self) -> _StatusFailure | None:
        with self._lock:
            return self._failure

    async def wait_failure(self) -> _StatusFailure:
        loop = asyncio.get_running_loop()
        future: asyncio.Future[_StatusFailure] = loop.create_future()
        with self._lock:
            if self._failure is not None:
                future.set_result(self._failure)
            else:
                self._waiters.append((loop, future))
        try:
            return await future
        finally:
            with self._lock:
                self._waiters = [
                    (waiting_loop, waiter) for waiting_loop, waiter in self._waiters if waiter is not future
                ]

    def as_dict(self) -> dict[str, str]:
        with self._lock:
            return {name.value: state.value for name, state in self._states.items()}

    def _latch_failure(self, error: _StatusFailure) -> None:
        with self._lock:
            if self._failure is not None:
                return
            self._failure = error
            waiters, self._waiters = self._waiters, []
        for loop, future in waiters:
            loop.call_soon_threadsafe(_set_failure, future, error)

    def _persist(self, states: dict[OperationalDimension, OperationalState]) -> None:
        document: dict[str, object] = {
            "boot_id": self.identity.boot_id,
            "invocation_id": self.identity.invocation_id,
            "schema_version": 1,
            "states": {name.value: state.value for name, state in states.items()},
        }
        if len(json.dumps(document, sort_keys=True, separators=(",", ":")).encode()) > _MAX_SNAPSHOT_BYTES:
            raise OperationalStatusError("operational status snapshot is oversized")
        try:
            self.db.put(StateKind.OPERATIONAL_STATUS, "current", document)
        except StateDBError as error:
            raise OperationalStatusError("operational status database write failed") from error


def read_operational_status(db: StateDB, identity: OperationalIdentity) -> dict[str, str]:
    """Read a bounded snapshot, degrading stale clear evidence to unknown."""
    try:
        previous = _read_snapshot(db)
    except StateDBError as error:
        raise OperationalStatusError("operational status database read failed") from error
    if previous is None:
        return {name.value: OperationalState.UNKNOWN.value for name in _DIMENSIONS}
    prior_identity, states = previous
    if prior_identity == identity:
        return {name.value: state.value for name, state in states.items()}
    return {
        name.value: (state if state is OperationalState.BLOCKED else OperationalState.UNKNOWN).value
        for name, state in states.items()
    }


def _read_snapshot(
    db: StateDB,
) -> tuple[OperationalIdentity, dict[OperationalDimension, OperationalState]] | None:
    document = db.get(StateKind.OPERATIONAL_STATUS, "current")
    if document is None:
        return None
    try:
        if len(json.dumps(document, sort_keys=True, separators=(",", ":")).encode()) > _MAX_SNAPSHOT_BYTES:
            raise ValueError("snapshot is oversized")
        _validate_snapshot_document(document)
        identity = _decode_snapshot_identity(document)
        states = _decode_snapshot_states(document["states"])
    except (KeyError, TypeError, ValueError) as error:
        raise OperationalStatusError("operational status snapshot is malformed") from error
    return identity, states


def _validate_snapshot_document(decoded: object) -> None:
    if not isinstance(decoded, dict):
        raise ValueError("snapshot must be an object")
    document = cast(dict[str, object], decoded)
    _validate_snapshot_shape(document)
    _validate_snapshot_identity(document)
    _validate_snapshot_state_keys(document)


def parse_legacy_operational_status(
    path: Path,
) -> tuple[OperationalIdentity, dict[OperationalDimension, OperationalState]] | None:
    """Strictly decode the old status snapshot for the offline state importer."""
    try:
        descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
        try:
            info = os.fstat(descriptor)
            if not stat.S_ISREG(info.st_mode) or info.st_size > _MAX_SNAPSHOT_BYTES:
                raise ValueError("legacy status snapshot is unsafe or oversized")
            with os.fdopen(descriptor, "rb", closefd=False) as stream:
                payload = stream.read(_MAX_SNAPSHOT_BYTES + 1)
        finally:
            os.close(descriptor)
        if len(payload) > _MAX_SNAPSHOT_BYTES:
            raise ValueError("legacy status snapshot is oversized")
        document = cast(object, json.loads(payload))
        _validate_snapshot_document(document)
        typed_document = cast(dict[str, object], document)
        identity = _decode_snapshot_identity(typed_document)
        states = _decode_snapshot_states(typed_document["states"])
        return identity, states
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, KeyError, TypeError, ValueError) as error:
        raise OperationalStatusError("legacy operational status is malformed or unsafe") from error


def _validate_snapshot_shape(document: dict[str, object]) -> None:
    expected_keys = {"boot_id", "invocation_id", "schema_version", "states"}
    if set(document) != expected_keys:
        raise ValueError("snapshot fields are invalid")
    if type(document["schema_version"]) is not int:
        raise ValueError("snapshot schema version must be an integer")
    if document["schema_version"] != 1:
        raise ValueError("snapshot schema version is unsupported")


def _validate_snapshot_identity(document: dict[str, object]) -> None:
    boot_id = document["boot_id"]
    if not isinstance(boot_id, str) or _BOOT_ID.fullmatch(boot_id) is None:
        raise ValueError("snapshot boot identity is invalid")
    invocation_id = document["invocation_id"]
    if invocation_id is None:
        return
    if not isinstance(invocation_id, str) or _INVOCATION_ID.fullmatch(invocation_id) is None:
        raise ValueError("snapshot invocation identity is invalid")


def _validate_snapshot_state_keys(document: dict[str, object]) -> None:
    states = document["states"]
    if not isinstance(states, dict):
        raise ValueError("snapshot states must be an object")
    states = cast(dict[str, object], states)
    if set(states) != {name.value for name in _DIMENSIONS}:
        raise ValueError("snapshot state dimensions are invalid")


def _decode_snapshot_states(document: object) -> dict[OperationalDimension, OperationalState]:
    if not isinstance(document, dict):
        raise ValueError("snapshot states must be an object")
    document = cast(dict[str, object], document)
    decoded: dict[OperationalDimension, OperationalState] = {}
    for dimension in _DIMENSIONS:
        value = document[dimension.value]
        if not isinstance(value, str):
            raise ValueError("snapshot state must be a string")
        decoded[dimension] = OperationalState(value)
    return decoded


def _decode_snapshot_identity(document: dict[str, object]) -> OperationalIdentity:
    boot_id = document["boot_id"]
    invocation_id = document["invocation_id"]
    assert isinstance(boot_id, str)
    assert invocation_id is None or isinstance(invocation_id, str)
    return OperationalIdentity(boot_id, invocation_id)


def _set_failure(
    future: asyncio.Future[_StatusFailure],
    error: _StatusFailure,
) -> None:
    if not future.done():
        future.set_result(error)


def quality_status_callback(operational_status: OperationalStatusStore) -> Callable[[OperationalSignal], None]:
    """Record a quality signal while leaving the other dimensions unchanged."""

    def record(signal: OperationalSignal) -> None:
        operational_status.update(OperationalDimension.PUBLICATION, OperationalSignal.UNCHANGED)
        operational_status.update(OperationalDimension.CLOCK, OperationalSignal.UNCHANGED)
        operational_status.update(OperationalDimension.QUALITY, signal)

    return record


def clock_reconciliation_is_conclusive(event: Mapping[str, object]) -> bool:
    if event.get("boundary_ambiguous") is True:
        return False
    if "reconciliation" in event:
        return False
    count = event.get("reconciled_operations")
    if count is None:
        return "reconciled_operations" not in event
    return isinstance(count, int) and not isinstance(count, bool) and count >= 0


def clock_status_callback(
    operational_status: OperationalStatusStore, state_db: StateDB | None = None
) -> Callable[[Mapping[str, object]], None]:
    """Fold a pendant clock-sync event into the clock dimension.

    The dimension clears only after a conclusive reconciliation while ``state_db``
    holds no pending clock intent; unreadable evidence cannot prove recovery.
    """

    def record(event: Mapping[str, object]) -> None:
        if event.get("event") != "pendant_clock_sync":
            return
        operational_status.update(OperationalDimension.QUALITY, OperationalSignal.UNCHANGED)
        operational_status.update(OperationalDimension.PUBLICATION, OperationalSignal.UNCHANGED)
        operational_status.update(OperationalDimension.CLOCK, _clock_signal(event, state_db))

    return record


def _clock_signal(event: Mapping[str, object], state_db: StateDB | None) -> OperationalSignal:
    outcome = event.get("outcome")
    if outcome in {"evidence_persist_failed", "intent_persist_failed", "result_persist_failed"}:
        return OperationalSignal.BLOCK
    if outcome not in {"verified", "within_threshold"} or not clock_reconciliation_is_conclusive(event):
        return OperationalSignal.UNCHANGED
    if state_db is None:
        return OperationalSignal.UNCHANGED
    try:
        pending = ClockStateStore(state_db).state().intent
    except FatalInternalAudioStorageError:
        raise
    except Exception:  # noqa: BLE001 - unreadable evidence cannot prove recovery
        return OperationalSignal.UNCHANGED
    return OperationalSignal.CLEAR if pending is None else OperationalSignal.UNCHANGED


async def supervise_operational_status(
    operation: Coroutine[object, object, object], operational_status: OperationalStatusStore
) -> object:
    """Run ``operation`` until it finishes or status persistence fails, cancelling it on failure."""
    capture_task = asyncio.create_task(operation)
    failure_task = asyncio.create_task(operational_status.wait_failure())
    try:
        done, _ = await asyncio.wait((capture_task, failure_task), return_when=asyncio.FIRST_COMPLETED)
        if failure_task in done:
            failure = failure_task.result()
            capture_task.cancel()
            try:
                await capture_task
            except asyncio.CancelledError:
                pass
            except Exception as cleanup_error:
                raise _status_cleanup_error(failure, cleanup_error) from cleanup_error
            _raise_status_failure(failure)
        return await capture_task
    except asyncio.CancelledError:
        if not capture_task.done():
            capture_task.cancel()
        try:
            await capture_task
        except asyncio.CancelledError:
            pass
        except Exception as cleanup_error:
            raise _status_cleanup_error(
                cleanup_error, cleanup_error, message="capture cleanup failed during cancellation"
            ) from cleanup_error
        raise
    finally:
        if not failure_task.done():
            failure_task.cancel()
        with suppress(asyncio.CancelledError, Exception):
            await failure_task


def _raise_status_failure(failure: BaseException) -> Never:
    if isinstance(failure, (FatalInternalAudioStorageError, TransientInternalAudioStorageError)):
        raise failure
    raise OperationalStatusError("operational status persistence failed") from failure


def _status_cleanup_error(
    failure: BaseException,
    cleanup_error: BaseException,
    *,
    message: str = "operational status persistence failed",
) -> Exception:
    if isinstance(failure, FatalInternalAudioStorageError):
        return failure
    if isinstance(cleanup_error, FatalInternalAudioStorageError):
        return cleanup_error
    if isinstance(failure, TransientInternalAudioStorageError):
        return failure
    if isinstance(cleanup_error, TransientInternalAudioStorageError):
        return cleanup_error
    return OperationalStatusError(message)

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import os
import socket
import sqlite3
import subprocess
import time
from collections.abc import Callable, Coroutine, Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager, suppress
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, ClassVar, Never, Protocol, cast
from uuid import uuid4

import typer

from omi_collector.config import DEFAULT_CONFIG
from omi_collector.core import package_version
from omi_collector.storage_layout import DEFAULT_CONFIG_PATH

if TYPE_CHECKING:
    from omi_collector.capture.adapters.collector_state_db import StateDB
    from omi_collector.capture.adapters.operational_status import OperationalIdentity, OperationalStatusStore
    from omi_collector.capture.adapters.staging_store import StagingStore
    from omi_collector.capture.application.stop_intent import StopIntent
    from omi_collector.capture.cli import DownloadProgress
    from omi_collector.capture.domain.operational_status_machine import OperationalSignal
    from omi_collector.storage_layout import OperatorConfig


class _CaptureCli(Protocol):
    """Runtime capture command surface loaded only for a device operation."""

    MAX_RECORDS: int
    SUPPORTED_ADAPTER: str
    OperationInterruptedError: type[BaseException]

    def phy_state_context(self, state_db: object) -> AbstractContextManager[None]: ...

    def run(self, operation: Coroutine[object, object, object], *, stop_intent: StopIntent | None = None) -> object: ...

    def phy_check(self, adapter: str) -> Coroutine[object, object, object]: ...

    def recover_phy(self, adapter: str) -> Coroutine[object, object, object]: ...

    def probe(self, address: str, adapter: str) -> Coroutine[object, object, object]: ...

    def info(self, address: str, adapter: str) -> Coroutine[object, object, object]: ...

    def collect(self, *args: object) -> Coroutine[object, object, object]: ...

    def sync(self, *args: object, **kwargs: object) -> Coroutine[object, object, object]: ...

    def make_presence_scheduler(self, address: str, adapter: str, **kwargs: object) -> object: ...

    def download_metrics(self, result: object, elapsed: float) -> object: ...

    def render_status(self, result: object) -> str: ...

    def render_info(self, result: object) -> str: ...

    def render_collect(self, result: object, metrics: object) -> str: ...

    def render_sync(self, result: object, metrics: object) -> str: ...


app = typer.Typer(help="Bounded pendant collection tools.")
device = typer.Typer(help="Safely inspect and collect bounded Omi ring batches.")
config = typer.Typer(help="Validate collector configuration.")
app.add_typer(device, name="device")
app.add_typer(config, name="config")


def _systemd_service_status(unit: str = "omi-collector.service") -> dict[str, object]:
    """Read the local supervisor state without requiring journal access."""
    command = [
        "systemctl",
        "show",
        unit,
        "--property=ActiveState,SubState,MainPID,NRestarts,ExecMainStatus,ActiveEnterTimestamp,InvocationID,StatusText",
    ]
    try:
        completed = subprocess.run(command, check=False, capture_output=True, text=True, timeout=3)
    except (OSError, subprocess.TimeoutExpired) as error:
        return {"available": False, "error": type(error).__name__, "unit": unit}
    if completed.returncode != 0:
        return {"available": False, "error": completed.stderr.strip() or "systemctl failed", "unit": unit}
    values = dict(line.split("=", 1) for line in completed.stdout.splitlines() if "=" in line)
    status: dict[str, object] = {
        "active_enter_timestamp": values.get("ActiveEnterTimestamp") or None,
        "active_state": values.get("ActiveState") or None,
        "available": True,
        "exec_main_status": _decimal(values.get("ExecMainStatus")),
        "invocation_id": values.get("InvocationID") or None,
        "main_pid": _decimal(values.get("MainPID")),
        "restart_count": _decimal(values.get("NRestarts")),
        "sub_state": values.get("SubState") or None,
        "unit": unit,
    }
    if values.get("StatusText"):
        status["status_text"] = values["StatusText"]
    return status


def _decimal(value: str | None) -> int | None:
    try:
        return int(value) if value is not None else None
    except ValueError:
        return None


def _notify_systemd_ready() -> None:
    """Mark the main process ready when systemd supplied a notification socket."""
    _notify_systemd(b"READY=1")


def _notify_systemd(message: bytes, *, nonblocking: bool = False) -> None:
    notify_socket = os.environ.get("NOTIFY_SOCKET")
    if not notify_socket:
        return
    address = "\0" + notify_socket[1:] if notify_socket.startswith("@") else notify_socket
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as connection:
        if nonblocking:
            connection.sendto(message, socket.MSG_DONTWAIT, address)
        else:
            connection.sendto(message, address)


def _capture_cli() -> _CaptureCli:
    """Load capture composition only when a device command is selected."""
    from omi_collector.capture import cli

    return cast(_CaptureCli, cli)


def _load_config(path: Path) -> OperatorConfig:
    from omi_collector.storage_layout import StorageLayoutError, load_operator_config

    try:
        return load_operator_config(path)
    except StorageLayoutError as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=2) from error


def _staging(operator_config: OperatorConfig, *, state_db: StateDB | None = None) -> StagingStore:
    from omi_collector.capture.adapters.collector_state_db import StateDBError
    from omi_collector.capture.adapters.staging_filesystem import StagingIO, StagingPaths
    from omi_collector.capture.adapters.staging_store import StagingStore
    from omi_collector.capture.application.storage_fault import (
        FatalInternalAudioStorageError,
        TransientInternalAudioStorageError,
    )
    from omi_collector.state_migration import InternalAudioCutoverRequiredError, StateMigrationError, open_runtime_state

    layout = operator_config.storage
    if state_db is None:
        try:
            state_db = open_runtime_state(layout)
        except InternalAudioCutoverRequiredError as error:
            typer.echo(str(error), err=True)
            raise typer.Exit(code=78) from error
        except FatalInternalAudioStorageError as error:
            typer.echo(str(error), err=True)
            raise typer.Exit(code=78) from error
        except TransientInternalAudioStorageError as error:
            typer.echo(str(error), err=True)
            raise typer.Exit(code=1) from error
        except (StateMigrationError, StateDBError) as error:
            typer.echo(str(error), err=True)
            raise typer.Exit(code=1) from error
    return StagingStore.from_paths(
        StagingPaths(
            layout.collector.root,
            layout.draft,
            layout.collector.attempts,
            layout.collector.quarantine,
            layout.collector.lock,
            layout.collector.state_db,
        ),
        state_db=state_db,
        publication_root=layout.publication.root,
        io=StagingIO(config=operator_config.config),
    )


@contextmanager
def _command_state(loaded: OperatorConfig) -> Iterator[StateDB]:
    """Hold the one Collector guard before any writable state or BLE work."""
    from omi_collector.capture.adapters.collector_guard import CollectorGuardError, collector_guard
    from omi_collector.capture.adapters.collector_state_db import StateDBError
    from omi_collector.capture.adapters.staging_contract import FatalInternalAudioStorageError
    from omi_collector.capture.application.storage_fault import TransientInternalAudioStorageError
    from omi_collector.state_migration import InternalAudioCutoverRequiredError, StateMigrationError, open_runtime_state

    try:
        _require_host_singleton(loaded)
        with collector_guard(loaded.storage.collector.lock):
            state_db = open_runtime_state(loaded.storage)
            with _capture_cli().phy_state_context(state_db):
                yield state_db
    except InternalAudioCutoverRequiredError as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=78) from error
    except FatalInternalAudioStorageError as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=78) from error
    except TransientInternalAudioStorageError as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=1) from error
    except (CollectorGuardError, StateMigrationError, StateDBError) as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=1) from error


def _require_host_singleton(loaded: OperatorConfig) -> None:
    """Do not let another state root control the installed Bluetooth adapter."""
    if loaded.path == DEFAULT_CONFIG_PATH:
        return
    from omi_collector.state_migration import StateMigrationError

    installed_root = DEFAULT_CONFIG_PATH.absolute().parent / "collector"
    for path in (DEFAULT_CONFIG_PATH, installed_root):
        try:
            path.lstat()
        except FileNotFoundError:
            continue
        except OSError as error:
            raise StateMigrationError("cannot verify the installed Collector state root") from error
        raise StateMigrationError("this Bluetooth adapter is bound to the installed Collector state root")


class SyncLogLevel(StrEnum):
    """The small, command-local verbosity surface for long-lived sync."""

    INFO = "INFO"
    DEBUG = "DEBUG"


@dataclass(frozen=True, slots=True)
class _SyncContext:
    operational_status: OperationalStatusStore | None = None
    stop_intent: StopIntent | None = None


def _config_fingerprint(loaded: OperatorConfig) -> str:
    return hashlib.sha256(repr(loaded).encode()).hexdigest()


def _notify_progress(fingerprint: str, identity: OperationalIdentity, progress: DownloadProgress) -> None:
    payload: dict[str, object] = {}
    if progress.state == "progress":
        payload = {
            "boot": identity.boot_id,
            "config": fingerprint,
            "invocation": identity.invocation_id,
            "monotonic": time.monotonic(),
            "progress": progress.as_dict(),
        }
    with suppress(OSError, ValueError):
        _notify_systemd(
            ("STATUS=" + json.dumps(payload, separators=(",", ":"), allow_nan=False)).encode(), nonblocking=True
        )


_PROGRESS_MAX_AGE_SECONDS = 30


def _valid_received_progress(progress: dict[str, object]) -> bool:
    for key in (
        "payload_bytes",
        "records_completed",
        "records_total",
        "remaining_bytes",
        "remaining_packets",
        "total_bytes",
    ):
        value = progress.get(key)
        if type(value) is not int or not 0 <= value <= 2**63 - 1:
            return False
    for key in ("bytes_per_second", "records_per_second", "eta_seconds"):
        value = progress.get(key)
        if value is not None and (
            type(value) not in (int, float)
            or not math.isfinite(cast(float, value))
            or not 0 <= cast(float, value) <= 2**63 - 1
        ):
            return False
    return cast(int, progress["records_completed"]) <= cast(int, progress["records_total"]) and cast(
        int, progress["payload_bytes"]
    ) <= cast(int, progress["total_bytes"])


def _busy_progress(
    loaded: OperatorConfig, service: dict[str, object], boot_id: str
) -> tuple[dict[str, object], int] | None:
    from omi_collector.operator_status import _active_transfer

    pid = service.get("main_pid")
    if (
        service.get("available") is not True
        or service.get("active_state") != "active"
        or service.get("sub_state") != "running"
        or type(pid) is not int
        or pid <= 0
    ):
        return None
    if boot_id == "unknown":
        return None
    try:
        payload = cast(dict[str, object], json.loads(cast(str, service.get("status_text"))))
        progress = cast(dict[str, object], payload["progress"])
        observed = payload["monotonic"]
        if type(observed) not in (int, float):
            raise ValueError("invalid progress timestamp")
        age = time.monotonic() - cast(float, observed)
        if (
            not isinstance(progress, dict)
            or payload["boot"] != boot_id
            or payload["config"] != _config_fingerprint(loaded)
            or not service.get("invocation_id")
            or payload["invocation"] != service["invocation_id"]
        ):
            return None
        if (
            not math.isfinite(age)
            or not 0 <= age <= _PROGRESS_MAX_AGE_SECONDS
            or progress.get("status") != "progress"
            or not _valid_received_progress(progress)
        ):
            return None
        return _active_transfer(progress), math.floor(age)
    except TypeError, ValueError, KeyError, OverflowError:
        return None


class SyncProgressReporter:
    """Classify sync callbacks before they reach the system journal.

    ``device_cli`` deliberately reports lifecycle callbacks rather than
    logging itself.  Keeping this state at the CLI boundary means the hot
    DATA path stays untouched and the machine-readable lines remain backward
    compatible.  A READ callback is already one aggregate leg, so INFO emits
    only the first such callback; DEBUG can still inspect later legs.
    """

    _DEBUG_STATES: ClassVar[frozenset[str]] = frozenset({"away", "connecting", "drained", "storage_wait"})
    _HEALTHY_CLOCK_OUTCOMES: ClassVar[frozenset[str]] = frozenset({"within_threshold", "verified"})
    _OBSERVATION_SIGNATURE_FIELDS: ClassVar[tuple[str, ...]] = (
        "battery_percent",
        "rtc_valid",
        "model",
        "firmware",
        "hardware",
        "manufacturer",
        "capacity_packets",
        "packet_size",
        "dropped_packets",
        "optional_outcomes",
    )

    def __init__(
        self,
        level: SyncLogLevel = SyncLogLevel.INFO,
        *,
        emit: Callable[[str], object] | None = None,
        debug_logger: logging.Logger | None = None,
        operational_status: OperationalStatusStore | None = None,
        staging: StagingStore | None = None,
    ) -> None:
        self._service_fingerprint: str | None = None
        self.level = level
        self._emit: Callable[[str], object] = emit or (lambda line: typer.echo(line, err=True))
        self._debug_logger = debug_logger
        self._operational_status = operational_status
        self._staging = staging
        self._session_error_keys: set[tuple[str, str, str | None]] = set()
        self._session_error_key: tuple[str, str, str | None] | None = None
        self._progress_emitted = False
        self._observation_signature: tuple[str, ...] | None = None

    def __call__(self, progress: DownloadProgress) -> None:
        from omi_collector.capture.adapters.debug_logging import debug_event

        """Persist every aggregate callback before journal visibility filtering."""
        if self._service_fingerprint is not None and self._operational_status is not None:
            _notify_progress(self._service_fingerprint, self._operational_status.identity, progress)
        runtime_progress = progress.as_dict()
        if self._operational_status is not None:
            runtime_progress["invocation_id"] = self._operational_status.identity.invocation_id
        debug_event("sync_progress", logger=self._debug_logger, progress=runtime_progress)
        if self._operational_status is not None and progress.operational_event is not None:
            self._record_clock_status(progress.operational_event)
        state = progress.state
        if state == "session_error":
            self._report_session_error(progress)
            return

        if state == "reading":
            self._progress_emitted = False

        if self._is_successful_read_or_operation(progress):
            self._report_recovery()

        if not self._visible(progress):
            return
        self._emit_json(progress.as_dict())

    def report_ble_link(self, record: dict[str, object]) -> None:
        """Persist a private terminal link record and emit it only at DEBUG."""
        from omi_collector.capture.adapters.debug_logging import debug_event

        public_record = dict(record)
        public_record.pop("address", None)
        debug_event("ble_link_session", logger=self._debug_logger, record=public_record)
        if self.level is not SyncLogLevel.DEBUG:
            return
        self._emit_json(public_record)

    def _report_session_error(self, progress: DownloadProgress) -> None:
        error_type = progress.error_type or "unknown"
        error_message = progress.error_message or "session operation failed"
        key = (error_type, error_message, progress.phase)
        self._session_error_key = key
        if self.level is not SyncLogLevel.DEBUG and key in self._session_error_keys:
            return
        self._session_error_keys.add(key)
        self._emit_json(progress.as_dict())

    def _record_clock_status(self, event: Mapping[str, object]) -> None:
        if event.get("event") != "pendant_clock_sync":
            return
        from omi_collector.capture.domain.operational_status_machine import (
            OperationalDimension,
            OperationalSignal,
        )

        assert self._operational_status is not None
        self._operational_status.update(OperationalDimension.QUALITY, OperationalSignal.UNCHANGED)
        self._operational_status.update(OperationalDimension.PUBLICATION, OperationalSignal.UNCHANGED)
        outcome = event.get("outcome")
        if outcome in {"evidence_persist_failed", "intent_persist_failed", "result_persist_failed"}:
            signal = OperationalSignal.BLOCK
        elif outcome in {"verified", "within_threshold"} and _clock_reconciliation_is_conclusive(event):
            signal = OperationalSignal.UNCHANGED
            if self._staging is not None:
                from omi_collector.capture.adapters.clock_state_store import ClockStateStore
                from omi_collector.capture.adapters.staging_contract import FatalInternalAudioStorageError

                try:
                    pending = ClockStateStore(self._staging.state_db).state().intent
                except FatalInternalAudioStorageError:
                    raise
                except Exception:  # noqa: BLE001 - unreadable evidence cannot prove recovery
                    pass
                else:
                    if pending is None:
                        signal = OperationalSignal.CLEAR
        else:
            signal = OperationalSignal.UNCHANGED
        self._operational_status.update(OperationalDimension.CLOCK, signal)

    def _report_recovery(self) -> None:
        if self._session_error_key is None:
            return
        error_type, _, _ = self._session_error_key
        self._emit_json({"recovered_from": error_type, "status": "recovered"})
        self._session_error_keys.clear()
        self._session_error_key = None

    def _is_successful_read_or_operation(self, progress: DownloadProgress) -> bool:
        if progress.state in {"drained", "progress", "batch_complete"}:
            return True
        if progress.state != "operational" or progress.operational_event is None:
            return False
        event = progress.operational_event
        event_name = event.get("event")
        if event_name == "pendant_observation":
            return True
        return event_name == "pendant_clock_sync" and event.get("outcome") in self._HEALTHY_CLOCK_OUTCOMES

    def _visible(self, progress: DownloadProgress) -> bool:
        if self.level is SyncLogLevel.DEBUG:
            return True
        if progress.state == "fatal":
            return True
        if progress.state == "reading":
            return False
        if progress.state == "progress":
            return self._first_progress_visible()
        if progress.state == "operational":
            return self._operational_visible(progress)
        return progress.state not in self._DEBUG_STATES

    def _first_progress_visible(self) -> bool:
        if self._progress_emitted:
            return False
        self._progress_emitted = True
        return True

    def _operational_visible(self, progress: DownloadProgress) -> bool:
        event = progress.operational_event or {}
        event_name = event.get("event")
        if event_name == "pendant_observation":
            signature = self._observation_health_signature(event)
            if signature == self._observation_signature:
                return False
            self._observation_signature = signature
            return True
        return not (event_name == "pendant_clock_sync" and event.get("outcome") == "within_threshold")

    def _observation_health_signature(self, event: Mapping[str, object]) -> tuple[str, ...]:
        return tuple(
            json.dumps(event.get(field), sort_keys=True, separators=(",", ":"))
            for field in self._OBSERVATION_SIGNATURE_FIELDS
        )

    def _emit_json(self, payload: dict[str, object]) -> None:
        self._emit(json.dumps(payload, sort_keys=True, separators=(",", ":")))


def _clock_reconciliation_is_conclusive(event: Mapping[str, object]) -> bool:
    if event.get("boundary_ambiguous") is True:
        return False
    if "reconciliation" in event:
        return False
    count = event.get("reconciled_operations")
    if count is None:
        return "reconciled_operations" not in event
    return isinstance(count, int) and not isinstance(count, bool) and count >= 0


@app.callback(invoke_without_command=True)
def main(
    version: Annotated[bool, typer.Option("--version", help="Show the installed version and exit.")] = False,
) -> None:
    if version:
        typer.echo(package_version())
        raise typer.Exit


@app.command()
def health() -> None:
    typer.echo("ok")


@config.command("check")
def config_check(
    config_path: Annotated[Path, typer.Option("--config", help="Collector TOML configuration.")],
) -> None:
    loaded = _load_config(config_path)
    typer.echo(
        json.dumps({"config": str(loaded.path), "status": "config_valid"}, sort_keys=True, separators=(",", ":"))
    )


@app.command("init-state")
def initialize_collector_state_command(
    config_path: Annotated[Path, typer.Option("--config", help="Collector TOML configuration.")] = DEFAULT_CONFIG_PATH,
) -> None:
    """Initialize empty Collector state or validate/migrate the existing database to v5."""
    from omi_collector.capture.adapters.collector_state_db import StateDBError
    from omi_collector.capture.application.storage_fault import (
        FatalInternalAudioStorageError,
        TransientInternalAudioStorageError,
    )
    from omi_collector.internal_audio_migration import InternalAudioMigrationError, initialize_collector_state
    from omi_collector.state_migration import StateMigrationError

    loaded = _load_config(config_path)
    try:
        _require_host_singleton(loaded)
        service_state = _systemd_service_status()
        if loaded.path == DEFAULT_CONFIG_PATH and (
            not service_state.get("available") or service_state.get("active_state") not in {"inactive", "failed"}
        ):
            raise StateMigrationError("confirm the Collector service is stopped before state initialization")
        result = initialize_collector_state(loaded.storage)
    except FatalInternalAudioStorageError as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=78) from error
    except (
        StateMigrationError,
        InternalAudioMigrationError,
        StateDBError,
        TransientInternalAudioStorageError,
        sqlite3.DatabaseError,
        OSError,
        ValueError,
    ) as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=1) from error
    typer.echo(json.dumps(result, sort_keys=True, separators=(",", ":")))


@app.command("check-state")
def check_collector_state(
    config_path: Annotated[Path, typer.Option("--config", help="Collector TOML configuration.")] = DEFAULT_CONFIG_PATH,
    stopped: Annotated[bool, typer.Option("--stopped", help="Require the installed service to be stopped.")] = False,
    prepare_current: Annotated[
        bool, typer.Option("--prepare-current", help="Prepare current state while stopped.")
    ] = False,
) -> None:
    """Check state read-only by default, or prepare current state while stopped."""
    from omi_collector.capture.adapters.collector_guard import CollectorGuardError, collector_guard
    from omi_collector.capture.application.storage_fault import (
        FatalInternalAudioStorageError,
        TransientInternalAudioStorageError,
    )
    from omi_collector.internal_audio_migration import (
        InternalAudioMigrationError,
        inspect_collector_state,
        prepare_current_collector_state,
    )
    from omi_collector.state_migration import StateMigrationError

    loaded = _load_config(config_path)
    exit_code = 1
    try:
        _require_host_singleton(loaded)
        if prepare_current and not stopped:
            raise StateMigrationError("state preparation requires --stopped")
        if stopped:
            with collector_guard(loaded.storage.collector.lock):
                service_state = _systemd_service_status()
                if not service_state.get("available") or service_state.get("active_state") not in {
                    "inactive",
                    "failed",
                }:
                    raise StateMigrationError("confirm the Collector service is stopped before state inspection")
                result = (
                    prepare_current_collector_state(loaded.storage)
                    if prepare_current
                    else inspect_collector_state(loaded.storage)
                )
        else:
            result = inspect_collector_state(loaded.storage)
    except (FatalInternalAudioStorageError, TransientInternalAudioStorageError) as error:
        result = {
            "detail": str(error),
            "fault": "fatal" if isinstance(error, FatalInternalAudioStorageError) else "transient",
            "reason": "inspection_failed",
            "status": "state_refused",
        }
        if isinstance(error, FatalInternalAudioStorageError):
            exit_code = 78
    except (CollectorGuardError, InternalAudioMigrationError, StateMigrationError, OSError, ValueError) as error:
        result = {"detail": str(error), "reason": "inspection_failed", "status": "state_refused"}
    typer.echo(json.dumps(result, sort_keys=True, separators=(",", ":")))
    if result["status"] not in {"state_compatible", "state_prepared"}:
        raise typer.Exit(code=exit_code)


@app.command("recover-state-journal")
def recover_collector_state_journal(
    config_path: Annotated[Path, typer.Option("--config", help="Collector TOML configuration.")] = DEFAULT_CONFIG_PATH,
) -> None:
    """Recover a verified hot SQLite journal under the stopped-service guard."""
    from omi_collector.capture.adapters.collector_guard import CollectorGuardError
    from omi_collector.capture.application.storage_fault import (
        FatalInternalAudioStorageError,
        TransientInternalAudioStorageError,
    )
    from omi_collector.internal_audio_migration import InternalAudioMigrationError, recover_canonical_journal
    from omi_collector.state_migration import StateMigrationError

    loaded = _load_config(config_path)
    try:
        _require_host_singleton(loaded)
        service_state = _systemd_service_status()
        if not service_state.get("available") or service_state.get("active_state") not in {"inactive", "failed"}:
            raise StateMigrationError("confirm the Collector service is stopped before journal recovery")
        result = recover_canonical_journal(loaded.storage)
    except FatalInternalAudioStorageError as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=78) from error
    except (
        CollectorGuardError,
        InternalAudioMigrationError,
        StateMigrationError,
        TransientInternalAudioStorageError,
        sqlite3.DatabaseError,
        OSError,
    ) as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=1) from error
    typer.echo(json.dumps(result, sort_keys=True, separators=(",", ":")))


@app.command()
def service(
    config_path: Annotated[Path, typer.Option("--config", help="Collector TOML configuration.")] = DEFAULT_CONFIG_PATH,
) -> None:
    """Run the long-lived single-pendant collector."""
    from omi_collector.capture.application.stop_intent import StopIntent, StopRequestedError

    loaded = _load_config(config_path)
    stop_intent = StopIntent()
    with stop_intent.installed():
        try:
            with _command_state(loaded) as state_db:
                stop_intent.check()
                capture_cli = _capture_cli()
                _run_device_operation(capture_cli.recover_phy(capture_cli.SUPPORTED_ADAPTER), stop_intent=stop_intent)
                stop_intent.check()
                _service_locked(loaded, state_db, stop_intent=stop_intent)
        except StopRequestedError as error:
            raise typer.Exit(code=stop_intent.exit_code) from error


def _service_locked(loaded: OperatorConfig, state_db: StateDB, *, stop_intent: StopIntent | None = None) -> None:
    if stop_intent is not None:
        stop_intent.check()
    staging = _staging(loaded, state_db=state_db)
    _preflight_storage(staging)
    from omi_collector.capture.adapters.operational_status import (
        OperationalIdentity,
        OperationalStatusError,
        OperationalStatusStore,
    )
    from omi_collector.capture.adapters.staging_contract import StagingError
    from omi_collector.capture.application.operational_telemetry import system_host_boot_id

    boot_id = system_host_boot_id()
    invocation_id = os.environ.get("INVOCATION_ID")
    if boot_id == "unknown":
        typer.echo("service invocation identity is unavailable", err=True)
        raise typer.Exit(code=1)
    if invocation_id is None:
        invocation_id = uuid4().hex
    operational_status: OperationalStatusStore | None = None
    try:
        operational_status = OperationalStatusStore(staging.state_db, OperationalIdentity(boot_id, invocation_id))
        staging.initialize_confirmed_loss_ledger()
        operational_status.initialize()
    except (OperationalStatusError, StagingError) as error:
        if operational_status is not None:
            operational_status.close()
        typer.echo(str(error), err=True)
        raise typer.Exit(code=1) from error
    try:
        assert operational_status is not None
        if stop_intent is not None:
            stop_intent.check()
        try:
            _notify_systemd_ready()
        except OSError as error:
            typer.echo(f"could not notify systemd that Collector is ready: {error}", err=True)
            raise typer.Exit(code=1) from error
        typer.echo(
            json.dumps(
                {"config": str(loaded.path), "status": "deployment_ready"},
                sort_keys=True,
                separators=(",", ":"),
            ),
            err=True,
        )
        _sync(
            loaded,
            staging,
            force_1m=False,
            log_level=SyncLogLevel.INFO,
            context=_SyncContext(operational_status, stop_intent),
        )
    finally:
        with suppress(OSError):
            _notify_systemd(b"STATUS={}", nonblocking=True)
        operational_status.close()


@device.command("phy-check")
def device_phy_check(
    config_path: Annotated[Path, typer.Option("--config", help="Collector TOML configuration.")] = DEFAULT_CONFIG_PATH,
    adapter: Annotated[
        str, typer.Option("--adapter", help="Bluetooth adapter to scope temporarily.")
    ] = DEFAULT_CONFIG.ble.adapter_name,
    confirm_host_change: Annotated[
        bool,
        typer.Option("--confirm-host-change", help="Acknowledge the temporary controller-wide PHY change."),
    ] = False,
) -> None:
    """Enter and restore the PHY guard without connecting a pendant."""
    _require_confirmation(confirm_host_change, "--confirm-host-change")
    loaded = _load_config(config_path)
    with _command_state(loaded):
        _run_device_operation(_capture_cli().phy_check(adapter))
    typer.echo('{"status": "phy_restored"}')


@device.command("recover-phy")
def device_recover_phy(
    config_path: Annotated[Path, typer.Option("--config", help="Collector TOML configuration.")] = DEFAULT_CONFIG_PATH,
    adapter: Annotated[
        str, typer.Option("--adapter", help="Bluetooth adapter with a stale PHY marker.")
    ] = DEFAULT_CONFIG.ble.adapter_name,
) -> None:
    """Restore a stale PHY snapshot from an interrupted Omi operation."""
    loaded = _load_config(config_path)
    with _command_state(loaded):
        _run_device_operation(_capture_cli().recover_phy(adapter))
    typer.echo('{"status": "phy_recovered"}')


@device.command("probe")
def device_probe(
    config_path: Annotated[Path, typer.Option("--config", help="Collector TOML configuration.")] = DEFAULT_CONFIG_PATH,
    confirm_host_change: Annotated[
        bool,
        typer.Option("--confirm-host-change", help="Acknowledge the temporary controller-wide PHY change."),
    ] = False,
) -> None:
    """Read cached ring status without issuing a ring control command."""
    _require_confirmation(confirm_host_change, "--confirm-host-change")
    loaded = _load_config(config_path)
    with _command_state(loaded):
        result = _run_device_operation(_capture_cli().probe(loaded.pendant.address, DEFAULT_CONFIG.ble.adapter_name))
    typer.echo(_capture_cli().render_status(cast(object, result)))


@device.command("info")
def device_info(
    config_path: Annotated[Path, typer.Option("--config", help="Collector TOML configuration.")] = DEFAULT_CONFIG_PATH,
    confirm_host_change: Annotated[
        bool,
        typer.Option("--confirm-host-change", help="Acknowledge the temporary controller-wide PHY change."),
    ] = False,
) -> None:
    """Read safe ring sequence metadata without requesting audio records."""
    _require_confirmation(confirm_host_change, "--confirm-host-change")
    loaded = _load_config(config_path)
    with _command_state(loaded):
        result = _run_device_operation(_capture_cli().info(loaded.pendant.address, DEFAULT_CONFIG.ble.adapter_name))
    typer.echo(_capture_cli().render_info(cast(object, result)))


@device.command("collect")
def device_collect(
    *,
    config_path: Annotated[Path, typer.Option("--config", help="Collector TOML configuration.")] = DEFAULT_CONFIG_PATH,
    max_records: Annotated[
        int,
        typer.Option("--max-records", min=1, max=DEFAULT_CONFIG.service.max_records, help="Bounded READ size."),
    ] = DEFAULT_CONFIG.service.default_collect_records,
    confirm_read: Annotated[
        bool,
        typer.Option(
            "--confirm-read",
            help="Acknowledge a consuming READ and the temporary controller-wide PHY change.",
        ),
    ] = False,
) -> None:
    """Durably stage a bounded READ; output contains bundle metadata only."""
    _require_confirmation(confirm_read, "--confirm-read")
    loaded = _load_config(config_path)
    with _command_state(loaded) as state_db:
        staging = _staging(loaded, state_db=state_db)
        _preflight_storage(staging)
        _initialize_confirmed_loss_ledger(staging)
        started = time.monotonic()
        result = _run_device_operation(
            _capture_cli().collect(
                loaded.pendant.address,
                _capture_cli().SUPPORTED_ADAPTER,
                staging,
                max_records,
            )
        )
        metrics = _capture_cli().download_metrics(cast(object, result), max(0.0, time.monotonic() - started))
    typer.echo(_capture_cli().render_collect(cast(object, result), metrics))


@device.command("sync")
def device_sync(
    *,
    config_path: Annotated[Path, typer.Option("--config", help="Collector TOML configuration.")] = DEFAULT_CONFIG_PATH,
    confirm_sync: Annotated[
        bool,
        typer.Option(
            "--confirm-sync",
            "--confirm-read-advance",
            help="Acknowledge consuming READ+ADVANCE; --force-1m additionally changes controller PHY policy.",
        ),
    ] = False,
    force_1m: Annotated[
        bool,
        typer.Option(
            "--force-1m",
            help="Fallback: temporarily force controller-wide LE 1M for weak RF, then restore it.",
        ),
    ] = False,
    log_level: Annotated[
        SyncLogLevel,
        typer.Option(
            "--log-level",
            help="Progress verbosity for the long-lived sync: INFO or DEBUG.",
        ),
    ] = SyncLogLevel.INFO,
) -> None:
    """Sync using normal PHY negotiation, or explicit temporary LE 1M fallback."""
    _require_confirmation(confirm_sync, "--confirm-sync")
    loaded = _load_config(config_path)
    with _command_state(loaded) as state_db:
        staging = _staging(loaded, state_db=state_db)
        _preflight_storage(staging)
        _initialize_confirmed_loss_ledger(staging)
        _sync(loaded, staging, force_1m=force_1m, log_level=log_level)


@contextmanager
def _ble_link_logging() -> Iterator[None]:
    """Route sanitized link observations to the service journal during sync."""
    logger = logging.getLogger("omi_collector.ble_link_status")
    if any(handler.name == "omi_collector.ble_link_status" for handler in logger.handlers):
        yield
        return
    old_level, old_propagate = logger.level, logger.propagate
    handler = logging.StreamHandler()
    handler.name = "omi_collector.ble_link_status"
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    logger.propagate = False
    try:
        yield
    finally:
        logger.removeHandler(handler)
        logger.setLevel(old_level)
        logger.propagate = old_propagate
        handler.close()


def _sync(
    loaded: OperatorConfig,
    staging: StagingStore,
    *,
    force_1m: bool,
    log_level: SyncLogLevel,
    context: _SyncContext | None = None,
) -> None:
    """Run one foreground sync using validated configuration and storage."""
    if context is None:
        context = _SyncContext()
    operational_status = context.operational_status
    stop_intent = context.stop_intent
    started = time.monotonic()
    from omi_collector.capture.adapters.debug_logging import (
        close_debug_logging,
        configure_debug_logging,
        debug_exception,
    )

    debug_logger = configure_debug_logging(loaded.storage.collector.root)
    with _ble_link_logging():
        try:
            if stop_intent is not None:
                stop_intent.check()
            report_progress = SyncProgressReporter(
                log_level,
                debug_logger=debug_logger,
                operational_status=operational_status,
                staging=staging,
            )
            if operational_status is not None:
                report_progress._service_fingerprint = _config_fingerprint(loaded)
            capture_cli = _capture_cli()
            presence = capture_cli.make_presence_scheduler(
                loaded.pendant.address,
                capture_cli.SUPPORTED_ADAPTER,
                config=loaded.config,
                staging=staging,
            )
            sync_operation = capture_cli.sync(
                loaded.pendant.address,
                capture_cli.SUPPORTED_ADAPTER,
                staging,
                report_progress,
                force_1m=force_1m,
                presence=presence,
                config=loaded.config,
                link_terminal_callback=report_progress.report_ble_link,
                debug_logger=debug_logger,
                operational_quality_signal=(
                    _quality_status_callback(operational_status) if operational_status is not None else None
                ),
                record_publication=(
                    operational_status.record_publication_outcome if operational_status is not None else None
                ),
                **({"stop_intent": stop_intent} if stop_intent is not None else {}),
            )
            if operational_status is not None:
                sync_operation = _supervise_operational_status(sync_operation, operational_status)
            result = _run_device_operation(sync_operation, stop_intent=stop_intent)
            metrics = capture_cli.download_metrics(cast(object, result), max(0.0, time.monotonic() - started))
            typer.echo(capture_cli.render_sync(cast(object, result), metrics))
        except Exception as error:
            debug_exception("sync_command_failed", error, logger=debug_logger)
            raise
        finally:
            close_debug_logging(debug_logger)


def _quality_status_callback(
    operational_status: OperationalStatusStore,
) -> Callable[[OperationalSignal], None]:
    from omi_collector.capture.domain.operational_status_machine import (
        OperationalDimension,
        OperationalSignal,
    )

    def record(signal: OperationalSignal) -> None:
        operational_status.update(OperationalDimension.PUBLICATION, OperationalSignal.UNCHANGED)
        operational_status.update(OperationalDimension.CLOCK, OperationalSignal.UNCHANGED)
        operational_status.update(OperationalDimension.QUALITY, signal)

    return record


async def _supervise_operational_status(
    operation: Coroutine[object, object, object], operational_status: OperationalStatusStore
) -> object:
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


def _raise_status_failure(
    failure: BaseException,
) -> Never:
    from omi_collector.capture.adapters.operational_status import OperationalStatusError
    from omi_collector.capture.adapters.staging_contract import FatalInternalAudioStorageError
    from omi_collector.capture.application.storage_fault import TransientInternalAudioStorageError

    if isinstance(failure, (FatalInternalAudioStorageError, TransientInternalAudioStorageError)):
        raise failure
    raise OperationalStatusError("operational status persistence failed") from failure


def _status_cleanup_error(
    failure: BaseException,
    cleanup_error: BaseException,
    *,
    message: str = "operational status persistence failed",
) -> Exception:
    from omi_collector.capture.adapters.operational_status import OperationalStatusError
    from omi_collector.capture.adapters.staging_contract import FatalInternalAudioStorageError
    from omi_collector.capture.application.storage_fault import TransientInternalAudioStorageError

    if isinstance(failure, FatalInternalAudioStorageError):
        return failure
    if isinstance(cleanup_error, FatalInternalAudioStorageError):
        return cleanup_error
    if isinstance(failure, TransientInternalAudioStorageError):
        return failure
    if isinstance(cleanup_error, TransientInternalAudioStorageError):
        return cleanup_error
    return OperationalStatusError(message)


@device.command("metrics")
def device_metrics(
    *,
    config_path: Annotated[Path, typer.Option("--config", help="Collector TOML configuration.")] = DEFAULT_CONFIG_PATH,
) -> None:
    """Report visible bundle metrics from metadata without reading audio payloads."""
    from omi_collector.capture.adapters.collector_state_db import StateDBError
    from omi_collector.capture.application.storage_fault import (
        FatalInternalAudioStorageError,
        TransientInternalAudioStorageError,
    )
    from omi_collector.spool_metrics import SpoolMetricsError, collect_spool_metrics
    from omi_collector.state_migration import StateMigrationError, open_runtime_state

    try:
        loaded = _load_config(config_path)
        result = collect_spool_metrics(
            loaded.storage.publication.root,
            state_db=open_runtime_state(loaded.storage, read_only=True),
        )
    except FatalInternalAudioStorageError as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=78) from error
    except (SpoolMetricsError, StateDBError, StateMigrationError, TransientInternalAudioStorageError) as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=1) from error
    typer.echo(json.dumps(result.as_dict(), sort_keys=True, separators=(",", ":")))


@device.command("status")
def device_status(
    *,
    config_path: Annotated[Path, typer.Option("--config", help="Collector TOML configuration.")] = DEFAULT_CONFIG_PATH,
    hours: Annotated[int, typer.Option("--hours", min=1, max=8760, help="Recent quality window in hours.")] = 24,
) -> None:
    """Summarize current backlog, publication, transfers, and confirmed loss."""
    from omi_collector.capture.adapters.operational_status import OperationalIdentity
    from omi_collector.capture.application.operational_telemetry import system_host_boot_id
    from omi_collector.capture.application.storage_fault import (
        FatalInternalAudioStorageError,
        TransientInternalAudioStorageError,
    )
    from omi_collector.operator_status import OperatorStatusError, collect_operator_status

    loaded = _load_config(config_path)
    result: dict[str, object]
    try:
        service_status = _systemd_service_status()
        raw_invocation_id = (
            service_status.get("invocation_id")
            if service_status.get("available") is True and service_status.get("active_state") == "active"
            else None
        )
        invocation_id = raw_invocation_id if isinstance(raw_invocation_id, str) else None
        result = collect_operator_status(
            loaded.storage,
            hours=hours,
            identity=OperationalIdentity(system_host_boot_id(), invocation_id),
        )
    except FatalInternalAudioStorageError as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=78) from error
    except TransientInternalAudioStorageError as error:
        service_status = _systemd_service_status()
        progress = (
            _busy_progress(loaded, service_status, system_host_boot_id())
            if error.sqlite_errorcode & 0xFF in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
            else None
        )
        if progress is None:
            typer.echo(str(error), err=True)
            raise typer.Exit(code=1) from error
        result = {
            "status": "partial",
            "runtime": {"state": "transferring", "transfer": progress[0], "updated_age_seconds": progress[1]},
            "transfer_basis": "received_not_durable",
            "database_sections": "unavailable",
        }
    except OperatorStatusError as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=1) from error
    service_status.pop("status_text", None)
    result["service"] = service_status
    if service_status.get("available") is True and service_status.get("active_state") != "active":
        result["status"] = "attention"
    typer.echo(json.dumps(result, sort_keys=True, separators=(",", ":")))


def _require_confirmation(confirmed: bool, flag: str) -> None:
    if not confirmed:
        typer.echo(f"refusing operation without {flag}", err=True)
        raise typer.Exit(code=2)


def _preflight_storage(staging: StagingStore) -> None:
    """Fail before BLE composition when local storage cannot safely accept a READ."""
    from omi_collector.capture.adapters.staging_contract import StagingError

    try:
        staging.preflight_storage()
    except StagingError as error:
        typer.echo(f"storage preflight failed: {error}", err=True)
        raise typer.Exit(code=1) from error


def _initialize_confirmed_loss_ledger(staging: StagingStore) -> None:
    """Initialize first-use evidence only at an explicit capture boundary."""
    from omi_collector.capture.adapters.staging_contract import StagingError

    try:
        staging.initialize_confirmed_loss_ledger()
    except StagingError as error:
        typer.echo(f"confirmed-loss ledger initialization failed: {error}", err=True)
        raise typer.Exit(code=1) from error


def _run_device_operation(
    operation: Coroutine[object, object, object], *, stop_intent: StopIntent | None = None
) -> object:
    capture_cli = _capture_cli()
    from omi_collector.capture.adapters.staging_contract import FatalInternalAudioStorageError
    from omi_collector.capture.application.stop_intent import StopRequestedError

    try:
        if stop_intent is None:
            return capture_cli.run(operation)
        return capture_cli.run(operation, stop_intent=stop_intent)
    except FatalInternalAudioStorageError as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=78) from error
    except capture_cli.OperationInterruptedError as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(
            code=stop_intent.exit_code if stop_intent is not None and stop_intent.requested else 0
        ) from error
    except StopRequestedError as error:
        raise typer.Exit(code=stop_intent.exit_code if stop_intent is not None else 1) from error
    except Exception as error:  # User-facing boundary; BaseException remains unsuppressed.
        from omi_collector.capture.adapters.debug_logging import safe_exception_summary

        typer.echo(f"device operation failed: {safe_exception_summary(error)}", err=True)
        raise typer.Exit(code=1) from error

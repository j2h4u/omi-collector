"""Local systemd supervisor IPC and progress-payload validation.

This module knows ``systemctl show``, ``NOTIFY_SOCKET`` and the shape of the
progress status text; it deliberately knows nothing about capture.
"""

from __future__ import annotations

import json
import math
import os
import socket
import subprocess
from collections.abc import Mapping
from contextlib import suppress
from typing import cast

SERVICE_UNIT = "omi-collector.service"
PROGRESS_MAX_AGE_SECONDS = 30

_STOPPED_STATES = frozenset({"inactive", "failed"})
_MAX_COUNTER = 2**63 - 1
_REQUIRED_COUNTERS = (
    "payload_bytes",
    "records_completed",
    "records_total",
    "remaining_bytes",
    "remaining_packets",
    "total_bytes",
)
_OPTIONAL_RATES = ("bytes_per_second", "records_per_second", "eta_seconds")


def systemd_service_status(unit: str = SERVICE_UNIT) -> dict[str, object]:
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


def service_is_stopped(service: Mapping[str, object]) -> bool:
    """Whether systemd positively reports the unit as inactive or failed."""
    return bool(service.get("available")) and service.get("active_state") in _STOPPED_STATES


def _decimal(value: str | None) -> int | None:
    try:
        return int(value) if value is not None else None
    except ValueError:
        return None


def notify_systemd_ready() -> None:
    """Mark the main process ready when systemd supplied a notification socket."""
    notify_systemd(b"READY=1")


def notify_systemd(message: bytes, *, nonblocking: bool = False) -> None:
    notify_socket = os.environ.get("NOTIFY_SOCKET")
    if not notify_socket:
        return
    address = "\0" + notify_socket[1:] if notify_socket.startswith("@") else notify_socket
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as connection:
        if nonblocking:
            connection.sendto(message, socket.MSG_DONTWAIT, address)
        else:
            connection.sendto(message, address)


def notify_progress(
    *,
    boot_id: str,
    config_fingerprint: str,
    invocation_id: str | None,
    progress: Mapping[str, object] | None,
    now: float,
) -> None:
    """Publish received-transfer progress as the unit status; ``None`` clears it."""
    payload: dict[str, object] = {}
    if progress is not None:
        payload = {
            "boot": boot_id,
            "config": config_fingerprint,
            "invocation": invocation_id,
            "monotonic": now,
            "progress": progress,
        }
    with suppress(OSError, ValueError):
        notify_systemd(
            ("STATUS=" + json.dumps(payload, separators=(",", ":"), allow_nan=False)).encode(), nonblocking=True
        )


def valid_received_progress(progress: Mapping[str, object]) -> bool:
    """Whether every transfer counter and rate is a bounded, finite, consistent number."""
    for key in _REQUIRED_COUNTERS:
        value = progress.get(key)
        if type(value) is not int or not 0 <= value <= _MAX_COUNTER:
            return False
    for key in _OPTIONAL_RATES:
        value = progress.get(key)
        if value is not None and (
            type(value) not in (int, float)
            or not math.isfinite(cast(float, value))
            or not 0 <= cast(float, value) <= _MAX_COUNTER
        ):
            return False
    return cast(int, progress["records_completed"]) <= cast(int, progress["records_total"]) and cast(
        int, progress["payload_bytes"]
    ) <= cast(int, progress["total_bytes"])


def _is_running_service(service: Mapping[str, object]) -> bool:
    pid = service.get("main_pid")
    return (
        service.get("available") is True
        and service.get("active_state") == "active"
        and service.get("sub_state") == "running"
        and type(pid) is int
        and pid > 0
    )


def received_progress(
    service: Mapping[str, object], *, boot_id: str, config_fingerprint: str, now: float
) -> tuple[dict[str, object], int] | None:
    """Return the live running service's fresh progress and its whole-second age, if trustworthy."""
    if not _is_running_service(service) or boot_id == "unknown":
        return None
    try:
        payload = cast(dict[str, object], json.loads(cast(str, service.get("status_text"))))
        progress = cast(dict[str, object], payload["progress"])
        observed = payload["monotonic"]
        if type(observed) not in (int, float):
            raise ValueError("invalid progress timestamp")
        age = now - cast(float, observed)
        if (
            not isinstance(progress, dict)
            or payload["boot"] != boot_id
            or payload["config"] != config_fingerprint
            or not service.get("invocation_id")
            or payload["invocation"] != service["invocation_id"]
        ):
            return None
        if (
            not math.isfinite(age)
            or not 0 <= age <= PROGRESS_MAX_AGE_SECONDS
            or progress.get("status") != "progress"
            or not valid_received_progress(progress)
        ):
            return None
        return progress, math.floor(age)
    except TypeError, ValueError, KeyError, OverflowError:
        return None

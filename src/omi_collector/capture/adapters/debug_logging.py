"""Redacted opt-in DEBUG diagnostics and a compact runtime-status projection."""

from __future__ import annotations

import json
import logging
import re
import sys
import traceback
import weakref
from collections.abc import Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from math import isfinite
from pathlib import Path
from types import TracebackType
from typing import cast

from omi_collector.capture.application import collector
from omi_collector.json_type_guards import is_mapping as _is_mapping
from omi_collector.json_type_guards import is_sequence as _is_sequence

from ...config import DEFAULT_CONFIG, DebugLogConfig
from .runtime_status_projection import (
    runtime_fields,
    validate_runtime_event,
)

_FILTER_ATTRIBUTE = "_omi_collector_debug_filter"
_RUNTIME_SINK_ATTRIBUTE = "_omi_collector_runtime_status_sink"
_EXCEPTION_INFO_LENGTH = 3
_MAX_JOURNAL_CODE_PARTS = 8
# Journal diagnostics are a projection, not a dump of caller-provided text.
# Every string that survives this boundary is assembled from fixed code values.
_JOURNAL_CODE_PARTS = {
    part: part
    for part in (
        "1m",
        "acquired",
        "admitted",
        "address",
        "att",
        "attempt",
        "auto",
        "available",
        "away",
        "ble",
        "blocked",
        "callback",
        "central",
        "change",
        "characteristics",
        "clean",
        "cleanup",
        "clock",
        "close",
        "command",
        "compaction",
        "configuration",
        "connect",
        "connecting",
        "connection",
        "cooldown",
        "data",
        "deferred",
        "degraded",
        "deleted",
        "device",
        "disable",
        "disconnect",
        "download",
        "drain",
        "drained",
        "duplicate",
        "effect",
        "enable",
        "enabled",
        "error",
        "event",
        "factory",
        "failed",
        "failure",
        "fatal",
        "feature",
        "firmware",
        "force",
        "gatt",
        "hci",
        "host",
        "hourly",
        "identity",
        "initiated",
        "input",
        "intent",
        "invalid",
        "length",
        "link",
        "local",
        "lock",
        "malformed",
        "mark",
        "marker",
        "metrics",
        "mismatch",
        "mtu",
        "none",
        "not",
        "notifications",
        "observation",
        "observed",
        "observer",
        "operational",
        "outcome",
        "overflow",
        "packet",
        "parameter",
        "parser",
        "partial",
        "post",
        "pendant",
        "peripheral",
        "phy",
        "prefix",
        "preserved",
        "processor",
        "progress",
        "public",
        "publication",
        "publish",
        "published",
        "projection",
        "quality",
        "quarantine",
        "query",
        "queue",
        "random",
        "reading",
        "ready",
        "receive",
        "recovery",
        "refresh",
        "released",
        "remote",
        "request",
        "requested",
        "required",
        "resolved",
        "retired",
        "retry",
        "retryable",
        "returned",
        "revision",
        "rssi",
        "scan",
        "services",
        "session",
        "setup",
        "shutdown",
        "socket",
        "start",
        "started",
        "status",
        "stopped",
        "storage",
        "success",
        "sweep",
        "sync",
        "teardown",
        "terminal",
        "timeout",
        "transient",
        "transition",
        "truncated",
        "unexpected",
        "unknown",
        "unsupported",
        "update",
        "utc",
        "validated",
        "wait",
        "waiting",
        "write",
        "writer",
    )
}
_JOURNAL_TEXT_FIELDS = frozenset(
    {
        "detail",
        "disconnect_class",
        "disconnect_reason_name",
        "event",
        "observer_status",
        "operation",
        "peer_address_type",
        "phase",
        "phy_policy",
        "reason",
        "role",
        "rx_phy",
        "status",
        "status_name",
        "tx_phy",
    }
)
_JOURNAL_FIELDS = frozenset(
    {
        "attempt_id",
        "battery_percent",
        "bytes_per_second",
        "connection_parameter_requests",
        "connection_parameter_updates",
        "connection_rssi_dbm",
        "data_length",
        "data_length_transitions",
        "detail",
        "disconnect_class",
        "disconnect_reason_hex",
        "disconnect_reason_name",
        "dropped_packets",
        "duration_seconds",
        "effective_parameters",
        "effective_phy",
        "elapsed_seconds",
        "error_name",
        "error_type",
        "eta_seconds",
        "event",
        "fields",
        "final_connection_parameters",
        "firmware",
        "handle",
        "initial_connection_parameters",
        "initial_phy_snapshot",
        "interval_ms",
        "latency",
        "lock_context",
        "max_interval_ms",
        "max_rx_octets",
        "max_rx_time",
        "max_tx_octets",
        "max_tx_time",
        "min_interval_ms",
        "next_attempt_in_seconds",
        "observer_status",
        "operation",
        "packet_bytes",
        "payload_bytes",
        "peer_address_type",
        "peer_address_type_hex",
        "phase",
        "phy_policy",
        "phy_transitions",
        "phy_update_outcomes",
        "progress",
        "reason",
        "record",
        "records_completed",
        "records_per_second",
        "records_total",
        "remaining_bytes",
        "remaining_packets",
        "retry_seconds",
        "role",
        "role_hex",
        "rssi_dbm",
        "rx_phy",
        "source",
        "status",
        "status_hex",
        "status_name",
        "supervision_timeout_ms",
        "total_bytes",
        "tx_phy",
        "unavailable",
    }
)
_JOURNAL_FIELD_KEYS = {name: name for name in _JOURNAL_FIELDS}
_JOURNAL_HEX_FIELDS = frozenset({"disconnect_reason_hex", "peer_address_type_hex", "role_hex", "status_hex"})
_RUNTIME_NUMERIC_FIELDS = frozenset(
    {
        "battery_percent",
        "bytes_per_second",
        "duration_seconds",
        "elapsed_seconds",
        "eta_seconds",
        "next_attempt_in_seconds",
        "payload_bytes",
        "records_completed",
        "records_per_second",
        "records_total",
        "remaining_bytes",
        "remaining_packets",
        "retry_seconds",
        "total_bytes",
    }
)
_RUNTIME_CODE_FIELDS = frozenset({"event", "outcome", "phase", "reason", "status"})
_RUNTIME_ERROR_TYPES = {
    part: part
    for part in (
        "BleakError",
        "CollectorTimeoutError",
        "ConnectionError",
        "DeviceAlreadyRunningError",
        "OSError",
        "PermissionError",
        "RingTransportDisconnected",
        "RingTransportUnavailable",
        "RuntimeError",
        "TimeoutError",
        "UnexpectedError",
    )
}
_FIRMWARE_VERSION = re.compile(r"v?\d{1,3}(?:\.\d{1,3}){1,3}")
_INVOCATION_ID = re.compile(r"[0-9a-f]{32}\Z")

type ExceptionInfo = bool | BaseException | tuple[type[BaseException], BaseException, TracebackType | None] | None
type LoggedExceptionInfo = tuple[type[BaseException], BaseException, TracebackType | None] | tuple[None, None, None]


@dataclass(frozen=True, slots=True)
class _SafeTraceback:
    text: str
    contains_recursion: bool = False


class _RedactingDebugFilter(logging.Filter):
    """Accept only projected fields and internally constructed stack summaries."""

    def filter(self, record: logging.LogRecord) -> bool:
        event = _journal_code(getattr(record, "debug_event", None))
        fields = _journal_fields(getattr(record, "debug_fields", {}))
        safe_traceback = getattr(record, "debug_traceback", None)
        if not isinstance(safe_traceback, _SafeTraceback) and record.exc_info is not None:
            with suppress(Exception):
                safe_traceback = _exception_summary(cast(LoggedExceptionInfo, record.exc_info))
        detail = safe_traceback.text if isinstance(safe_traceback, _SafeTraceback) else ""
        rendered_fields = json.dumps(fields, ensure_ascii=True, separators=(",", ":"), sort_keys=True)
        record.msg = f"{event}: {detail} fields={rendered_fields}"
        record.args = ()
        record.exc_info = None
        record.exc_text = None
        record.stack_info = None
        return True


def configure_debug_logging(
    collector_root: Path,
    config: DebugLogConfig = DEFAULT_CONFIG.observability.debug_log,
    *,
    file_name: str | None = None,
) -> logging.Logger:
    """Route redacted opt-in diagnostics through the configured root logger."""
    del collector_root, file_name
    logger = logging.getLogger(config.logger_name)
    logger.setLevel(logging.DEBUG)
    logger.propagate = True
    _install_filter(logger)
    return logger


def set_runtime_status_sink(logger: logging.Logger, sink: Callable[[str, dict[str, object], str], bool] | None) -> None:
    """Attach the existing bounded quality worker as the status projection sink."""
    if sink is None:
        if hasattr(logger, _RUNTIME_SINK_ATTRIBUTE):
            delattr(logger, _RUNTIME_SINK_ATTRIBUTE)
    else:
        try:
            stored_sink: object = weakref.WeakMethod(sink)  # type: ignore[arg-type]
        except TypeError:
            stored_sink = sink
        setattr(logger, _RUNTIME_SINK_ATTRIBUTE, stored_sink)


def _install_filter(logger: logging.Logger) -> None:
    existing = getattr(logger, _FILTER_ATTRIBUTE, None)
    if not isinstance(existing, _RedactingDebugFilter):
        filter_ = _RedactingDebugFilter()
        logger.addFilter(filter_)
        setattr(logger, _FILTER_ATTRIBUTE, filter_)


def close_debug_logging(logger: logging.Logger) -> int:
    """Detach the runtime projection sink; the quality worker owns queue shutdown."""
    set_runtime_status_sink(logger, None)
    return 0


def debug_event(
    event: str,
    message: str | None = None,
    *,
    logger: logging.Logger | None = None,
    exc_info: ExceptionInfo = None,
    **fields: object,
) -> None:
    """Emit a redacted diagnostic and enqueue only status-changing callbacks."""
    _emit_debug_event(event, message, logger, fields, exc_info)


def _emit_debug_event(
    event: str,
    message: str | None,
    logger: logging.Logger | None,
    fields: Mapping[str, object],
    exc_info: ExceptionInfo,
) -> None:
    """Project one event before handing it to a logger or runtime sink."""
    target = logger or logging.getLogger(DEFAULT_CONFIG.observability.debug_log.logger_name)
    _install_filter(target)
    del message  # Caller text is untrusted, even when common credential patterns are redacted.
    journal_fields = _journal_fields(fields)
    exception_info = _exception_info(exc_info) if exc_info else None
    safe_traceback = _exception_summary(exception_info) if exception_info is not None else None
    with suppress(Exception):
        is_recursion = safe_traceback is not None and safe_traceback.contains_recursion
        log = target.error if event == "attempt_writer_failed" or is_recursion else target.debug
        log(
            "diagnostic",
            extra={
                "debug_event": _journal_code(event),
                "debug_fields": journal_fields,
                "debug_traceback": safe_traceback,
            },
            exc_info=None,
        )
    sink: object = getattr(target, _RUNTIME_SINK_ATTRIBUTE, None)
    if isinstance(sink, weakref.WeakMethod):
        sink = cast(weakref.ReferenceType[object], sink)()
    if event == "ble_link_status":
        safe = runtime_fields(event, fields)
        with suppress(Exception):
            validate_runtime_event({"event": event, "fields": safe, "timestamp": datetime.now(UTC).isoformat()})
            logging.getLogger("omi_collector.ble_link_status").info(
                "BLE link observation %s",
                json.dumps({k: v for k, v in safe.items() if k not in {"link_id", "invocation_id"}}, sort_keys=True),
            )
    if callable(sink) and event in {"sync_progress", "ble_link_rssi_observed", "ble_link_status"}:
        try:
            runtime_sink = cast(Callable[[str, dict[str, object], str], object], sink)
            accepted = runtime_sink(
                event, runtime_fields(event, fields), datetime.now(UTC).isoformat(timespec="microseconds")
            )
        except Exception:  # noqa: BLE001 - diagnostics cannot interrupt capture
            accepted = False
        if event == "ble_link_status" and not accepted:
            with suppress(Exception):
                logging.getLogger("omi_collector.ble_link_status").warning("BLE link status projection missed")
    elif event == "ble_link_status":
        with suppress(Exception):
            logging.getLogger("omi_collector.ble_link_status").warning("BLE link status projection unavailable")


def debug_exception(
    event: str,
    error: BaseException,
    message: str | None = None,
    *,
    logger: logging.Logger | None = None,
    **fields: object,
) -> None:
    """Log exception type and stack without backend-controlled exception text."""
    info: ExceptionInfo = None if _is_expected_connect_timeout(event, error, fields) else error
    _emit_debug_event(event, message, logger, fields, info)


def _exception_info(value: ExceptionInfo) -> LoggedExceptionInfo:
    if isinstance(value, tuple) and len(value) == _EXCEPTION_INFO_LENGTH:
        return cast(LoggedExceptionInfo, value)
    if isinstance(value, BaseException):
        return type(value), value, value.__traceback__
    if value is True:
        info = sys.exc_info()
        return cast(LoggedExceptionInfo, info)
    return None, None, None


def _is_expected_connect_timeout(event: str, error: BaseException, fields: Mapping[str, object]) -> bool:
    return (
        event == "session_error"
        and fields.get("phase") == "connect"
        and isinstance(error, collector.CollectorTimeoutError)
    )


def _exception_summary(exc_info: LoggedExceptionInfo) -> _SafeTraceback:
    error_type, error, traceback_ = exc_info
    summaries: list[str] = []
    seen: set[int] = set()
    contains_recursion = False
    while error is not None and len(summaries) < DEFAULT_CONFIG.observability.max_error_chain_entries:
        if id(error) in seen:
            break
        seen.add(id(error))
        summary = _single_exception_summary(type(error), error.__traceback__)
        summaries.append(summary.text)
        contains_recursion |= summary.contains_recursion
        error = error.__cause__ or (error.__context__ if not error.__suppress_context__ else None)
    if summaries:
        return _SafeTraceback(" <- ".join(summaries), contains_recursion)
    return _single_exception_summary(error_type, traceback_)


def _single_exception_summary(
    error_type: type[BaseException] | None, traceback_: TracebackType | None
) -> _SafeTraceback:
    name = error_type.__name__ if error_type is not None else "Exception"
    package_root = Path(__file__).resolve().parents[2]
    frames: list[str] = []
    if traceback_ is not None:
        for frame in traceback.extract_tb(traceback_, limit=-16):
            try:
                source = Path(frame.filename).resolve().relative_to(package_root).as_posix()
            except OSError, RuntimeError, ValueError:
                source = "<external>"
            frames.append(f"{source}:{frame.lineno}")
    return _SafeTraceback(
        f"{name} at {' <- '.join(frames) if frames else '<no stack>'}",
        error_type is not None and issubclass(error_type, RecursionError),
    )


def safe_exception_summary(error: BaseException) -> str:
    """Return an exception type and redacted, package-relative stack summary."""
    return _exception_summary(_exception_info(error)).text


def _journal_code(value: object) -> str:
    if not isinstance(value, str):
        return "<omitted>"
    if value == "read/reconcile":
        return "read/reconcile"
    parts = value.split("_")
    if not parts or len(parts) > _MAX_JOURNAL_CODE_PARTS or any(part not in _JOURNAL_CODE_PARTS for part in parts):
        return "<omitted>"
    return "_".join(_JOURNAL_CODE_PARTS[part] for part in parts)


def _journal_fields(fields: object) -> dict[str, object]:
    if not _is_mapping(fields):
        return {}
    try:
        return {
            _JOURNAL_FIELD_KEYS[name]: _journal_value(value, name)
            for name, value in fields.items()
            if isinstance(name, str) and name in _JOURNAL_FIELDS and name != "address"
        }
    except Exception:  # noqa: BLE001 - diagnostic fields are best effort
        return {"unavailable": True}


def _journal_value(value: object, field_name: str) -> object:
    if value is None:
        result: object = None
    elif isinstance(value, bool):
        result = bool(value)
    elif isinstance(value, int):
        result = int(value)
    elif isinstance(value, float):
        result = float(value) if isfinite(value) else None
    elif _is_mapping(value):
        result = _journal_fields(value)
    elif _is_sequence(value) and not isinstance(value, str | bytes):
        result = [_journal_value(item, field_name) for item in value]
    elif isinstance(value, str) and field_name in _JOURNAL_TEXT_FIELDS:
        result = _journal_code(value)
    elif isinstance(value, str) and field_name in _JOURNAL_HEX_FIELDS:
        try:
            result = int(value, 16) if re.fullmatch(r"0x[0-9a-fA-F]{2}", value) else "<omitted>"
        except ValueError:
            result = "<omitted>"
    else:
        result = "<omitted>"
    return result

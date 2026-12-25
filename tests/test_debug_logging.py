from __future__ import annotations

import ast
import gc
import logging
import subprocess
import sys
import weakref
from collections.abc import Callable
from itertools import pairwise
from pathlib import Path
from typing import cast

import pytest

from omi_collector.capture.adapters import debug_logging
from omi_collector.capture.adapters.collector_state_db import StateDB
from omi_collector.capture.adapters.debug_logging import (
    close_debug_logging,
    configure_debug_logging,
    debug_event,
    debug_exception,
    safe_exception_summary,
    set_runtime_status_sink,
)
from omi_collector.capture.adapters.quality_metrics import SQLiteQualityMetrics
from omi_collector.capture.adapters.runtime_status_projection import (
    import_legacy_runtime_status,
    legacy_runtime_projection,
    merge_runtime_status,
    read_runtime_status,
    validate_runtime_event,
    write_runtime_status_event,
)
from omi_collector.config import DEFAULT_CONFIG, DebugLogConfig


def test_every_emitted_event_code_renders_in_the_journal() -> None:
    package_root = Path(debug_logging.__file__).parents[2]
    names: set[str] = set()
    for path in package_root.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not isinstance(node, ast.Call) or not node.args:
                continue
            function = getattr(node.func, "id", None) or getattr(node.func, "attr", None)
            if function not in {"debug_event", "debug_exception"}:
                continue
            argument = node.args[0]
            if isinstance(argument, ast.Constant) and isinstance(argument.value, str):
                names.add(argument.value)

    assert len(names) > 30
    assert sorted(name for name in names if debug_logging._journal_code(name) == "<omitted>") == []


def test_safe_exception_summary_keeps_tail_frames_and_omits_exception_data() -> None:
    package_file = Path(__file__).parents[1] / "src/omi_collector/capture/adapters/debug_logging.py"
    namespace: dict[str, object] = {}
    exec(
        compile(
            "def descend(depth):\n"
            "    secret_local = 'private-local-value'\n"
            "    if depth:\n"
            "        return descend(depth - 1)\n"
            "    raise RecursionError('private-exception-value')\n",
            str(package_file),
            "exec",
        ),
        namespace,
    )

    try:
        cast(Callable[[int], None], namespace["descend"])(24)
    except RecursionError as error:
        summary = safe_exception_summary(error)
    else:
        pytest.fail("synthetic recursive failure was not raised")

    assert summary.startswith("RecursionError at ")
    assert "capture/adapters/debug_logging.py:" in summary
    assert summary.count("capture/adapters/debug_logging.py:") == 16
    assert "<external>" not in summary
    assert "private-exception-value" not in summary
    assert "private-local-value" not in summary


def test_safe_exception_summary_marks_external_and_missing_frames() -> None:
    try:
        raise RuntimeError("private message")
    except RuntimeError as error:
        external = safe_exception_summary(error)

    assert "<external>:" in external
    assert "private message" not in external
    assert safe_exception_summary(ValueError("secret")) == "ValueError at <no stack>"


def test_safe_exception_summary_bounds_and_guards_chained_causes() -> None:
    errors = [RuntimeError(f"secret-{index}") for index in range(10)]
    for outer, inner in pairwise(errors):
        outer.__cause__ = inner

    summary = safe_exception_summary(errors[0])

    assert summary.count(" at <no stack>") == DEFAULT_CONFIG.observability.max_error_chain_entries
    assert "secret-" not in summary
    assert "RuntimeError" in summary

    errors[1].__cause__ = errors[0]
    cyclic = safe_exception_summary(errors[0])
    assert cyclic.count(" at <no stack>") == 2

    contextual_error = LookupError("outer secret")
    contextual_error.__context__ = ValueError("context secret")
    contextual = safe_exception_summary(contextual_error)
    assert contextual.startswith("LookupError at <no stack>")
    assert "ValueError at <no stack>" in contextual
    assert "secret" not in contextual
    contextual_error.__suppress_context__ = True
    suppressed = safe_exception_summary(contextual_error)
    assert "LookupError at <no stack>" in suppressed
    assert "ValueError" not in suppressed


def test_attempt_writer_failure_event_is_logged_at_error(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO)
    try:
        raise OSError("private message")
    except OSError as error:
        debug_exception("attempt_writer_failed", error)

    assert any(record.levelno == logging.ERROR for record in caplog.records)
    assert "OSError" in caplog.text
    assert "private message" not in caplog.text


def test_recursion_exception_reaches_default_stderr_without_debug_telemetry() -> None:
    script = """\
import logging
from pathlib import Path
from omi_collector.capture.adapters.debug_logging import configure_debug_logging, debug_event, debug_exception

logger = configure_debug_logging(Path('.'))
assert not logging.getLogger().handlers
assert not logging.getLogger('omi_collector.debug').handlers
try:
    raise RuntimeError('private-publication-message')
except RuntimeError:
    logger.exception(
        'diagnostic',
        extra={
            'debug_event': 'ready_publication_failure',
            'debug_fields': {'phase': 'publication_effect'},
        },
    )
try:
    raise RecursionError('private-recursion-message')
except RecursionError as error:
    try:
        raise RuntimeError('private-wrapper-message') from error
    except RuntimeError as wrapped:
        debug_exception('sync_progress', wrapped)
debug_event('ble_link_rssi_observed', rssi_dbm=-68)
debug_exception('session_error', RuntimeError('private-handled-error'), phase='operation')
"""
    filename = Path(__file__).parents[1] / "src/omi_collector/diagnostic_probe.py"
    result = subprocess.run(
        [sys.executable, "-c", f"exec(compile({script!r}, {str(filename)!r}, 'exec'))"],
        check=True,
        capture_output=True,
        text=True,
        timeout=60,
    )

    assert "ready_publication_failure: RuntimeError at " in result.stderr
    assert "sync_progress: RuntimeError at " in result.stderr
    assert " <- RecursionError at " in result.stderr
    assert "diagnostic_probe.py:" in result.stderr
    assert '"phase":"publication_effect"' in result.stderr
    assert "private-publication-message" not in result.stderr
    assert "private-recursion-message" not in result.stderr
    assert "private-wrapper-message" not in result.stderr
    assert "private-handled-error" not in result.stderr
    assert "ble_link_rssi_observed" not in result.stderr
    assert "session_error" not in result.stderr
    assert result.stdout == ""


def test_safe_exception_summary_resolves_current_symlink_frame_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    package_root = tmp_path / "release" / "omi_collector"
    package_root.mkdir(parents=True)
    current = tmp_path / "current"
    current.symlink_to(package_root, target_is_directory=True)
    monkeypatch.setattr(debug_logging, "__file__", str(current / "capture/adapters/debug_logging.py"))
    namespace: dict[str, object] = {}
    exec(
        compile(
            "def inner():\n"
            "    secret_local = 'private-local-value'\n"
            "    raise RuntimeError('private-exception-value')\n",
            str(package_root / "cli.py"),
            "exec",
        ),
        namespace,
    )
    exec(
        compile(
            "def outer():\n    secret_source = 'private-source-value'\n    return inner()\n",
            str(current / "cli.py"),
            "exec",
        ),
        namespace,
    )

    try:
        cast(Callable[[], None], namespace["outer"])()
    except RuntimeError as error:
        summary = safe_exception_summary(error)
    else:
        pytest.fail("synthetic symlink-path failure was not raised")

    assert summary.startswith("RuntimeError at ")
    assert summary.count("cli.py:") == 2
    assert "<external>:" in summary
    assert str(tmp_path) not in summary
    assert "private-exception-value" not in summary
    assert "private-local-value" not in summary
    assert "private-source-value" not in summary


def test_safe_exception_summary_survives_traceback_path_resolution_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    package_root = tmp_path / "release" / "omi_collector"
    package_root.mkdir(parents=True)
    monkeypatch.setattr(debug_logging, "__file__", str(package_root / "capture/adapters/debug_logging.py"))
    loop = tmp_path / "loop.py"
    loop.symlink_to(loop)
    namespace: dict[str, object] = {}
    exec(
        compile("def fail():\n    raise LookupError('private-message')\n", str(loop), "exec"),
        namespace,
    )

    try:
        cast(Callable[[], None], namespace["fail"])()
    except LookupError as error:
        summary = safe_exception_summary(error)
    else:
        pytest.fail("synthetic path-resolution failure was not raised")

    assert summary.startswith("LookupError at <external>:")
    assert "private-message" not in summary
    assert str(tmp_path) not in summary


def test_debug_events_are_redacted_before_they_reach_root_logging(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    secret = "secret-value-123"
    config = DebugLogConfig(logger_name="tests.debug.redaction")
    logger = configure_debug_logging(tmp_path, config)
    caplog.set_level(logging.DEBUG)
    try:
        debug_event(
            "unsafe_event",
            f"Bearer {secret} https://example.test/?access_token={secret} unlabeled {secret}",
            logger=logger,
            token=secret,
            api_key=secret,
            **{
                "api_key=secret-value-123": "visible",
                "nested": {"access_key": secret, "signature": secret, f"signature={secret}": "visible"},
                "path": Path(f"/tmp/api_key={secret}"),
            },
            visible=secret,
            record={"address": "01:02:03:04:05:06", "handle": 7},
        )
        try:
            raise RuntimeError(f"unlabeled {secret}")
        except RuntimeError as error:
            debug_exception("unsafe_exception", error, logger=logger, exc_info=object())
        logger.handle(logging.LogRecord(logger.name, logging.DEBUG, __file__, 0, "unlabeled %s", (secret,), None))
    finally:
        close_debug_logging(logger)

    assert secret not in caplog.text
    assert "<omitted>" in caplog.text
    assert '"handle":7' in caplog.text
    assert "01:02:03:04:05:06" not in caplog.text
    assert "RuntimeError" in caplog.text
    assert "secret-value-123" not in caplog.text
    assert list(tmp_path.iterdir()) == []


def test_runtime_projection_coalesces_aggregate_status_and_keeps_latest_observations(tmp_path: Path) -> None:
    database = StateDB(tmp_path / "collector-state.db")
    writer = SQLiteQualityMetrics(database, release_version="1.2.3")
    logger = configure_debug_logging(tmp_path, DebugLogConfig(logger_name="tests.debug.runtime_projection"))
    timestamps: list[str] = []

    def enqueue(event: str, fields: dict[str, object], timestamp: str) -> bool:
        timestamps.append(timestamp)
        return writer.record_runtime_status(event, fields, timestamp)

    set_runtime_status_sink(logger, enqueue)
    progress = {
        "status": "progress",
        "invocation_id": "00000000000000000000000000000001",
        "records_completed": 2,
        "records_total": 4,
        "payload_bytes": 888,
        "remaining_packets": 2,
    }
    try:
        debug_event("sync_progress", logger=logger, progress=progress)
        debug_event("sync_progress", logger=logger, progress=progress)
        debug_event(
            "sync_progress",
            logger=logger,
            progress={
                "event": "pendant_observation",
                "status": "operational",
                "battery_percent": 71,
                "firmware": "1.2.3",
            },
        )
        debug_event("ble_link_rssi_observed", logger=logger, rssi_dbm=-68)
        assert writer.close(timeout_seconds=2)
    finally:
        close_debug_logging(logger)

    projection = cast(dict[str, object], read_runtime_status(database))
    assert timestamps[0] < timestamps[1]
    assert projection["updated_at"] == timestamps[2]
    observation = cast(dict[str, object], projection["observation"])
    battery = cast(dict[str, object], projection["battery_observation"])
    assert projection["connection_rssi_dbm"] == -68
    assert projection["connection_rssi_observed_at"]
    assert observation["firmware"] == "1.2.3"
    assert battery["battery_percent"] == 71
    assert cast(dict[str, object], projection["progress"])["status"] == "operational"
    projected_fields = debug_logging.runtime_fields("sync_progress", {"progress": progress})
    assert cast(dict[str, object], projected_fields["progress"])["invocation_id"] == "00000000000000000000000000000001"


def test_runtime_projection_omits_invalid_invocation_identity() -> None:
    fields = debug_logging.runtime_fields(
        "sync_progress", {"progress": {"status": "progress", "invocation_id": "private-id"}}
    )
    assert "invocation_id" not in cast(dict[str, object], fields["progress"])


def test_runtime_projection_does_not_store_unrelated_debug_events(tmp_path: Path) -> None:
    database = StateDB(tmp_path / "collector-state.db")
    writer = SQLiteQualityMetrics(database, release_version="1.2.3")
    logger = configure_debug_logging(tmp_path, DebugLogConfig(logger_name="tests.debug.no_trace_history"))
    set_runtime_status_sink(logger, writer.record_runtime_status)
    try:
        debug_event("ble_link_session", logger=logger, record={"events": [1, 2, 3]})
    finally:
        close_debug_logging(logger)
        assert writer.close(timeout_seconds=2)

    assert read_runtime_status(database) is None


def test_runtime_projection_drops_backend_error_text_from_live_and_legacy_events(tmp_path: Path) -> None:
    secret = "unlabeled secret-value-123"
    database = StateDB(tmp_path / "collector-state.db")
    writer = SQLiteQualityMetrics(database, release_version="1.2.3")
    logger = configure_debug_logging(tmp_path, DebugLogConfig(logger_name="tests.debug.safe_status"))
    set_runtime_status_sink(logger, writer.record_runtime_status)
    try:
        debug_event(
            "sync_progress",
            logger=logger,
            progress={
                "status": "session_error",
                "phase": "connect",
                "error_type": "UnexpectedError",
                "error_message": secret,
                "lock_context": {"visible": secret},
                "records_completed": 3,
            },
        )
        assert writer.close(timeout_seconds=2)
    finally:
        close_debug_logging(logger)
    live = cast(dict[str, object], read_runtime_status(database))
    assert secret not in str(live)
    assert cast(dict[str, object], live["last_error"])["records_completed"] == 3
    assert cast(dict[str, object], live["last_error"])["error_type"] == "UnexpectedError"

    legacy = StateDB(tmp_path / "legacy-import.db")
    import_legacy_runtime_status(
        legacy,
        [
            {
                "event": "sync_progress",
                "fields": {"progress": {"status": "session_error", "error_message": secret}},
                "timestamp": "2026-10-11T01:02:03+00:00",
            }
        ],
    )
    imported = cast(dict[str, object], read_runtime_status(legacy))
    assert secret not in str(imported)
    assert cast(dict[str, object], imported["last_error"])["status"] == "session_error"


def test_runtime_sink_does_not_retain_a_closed_quality_writer(tmp_path: Path) -> None:
    database = StateDB(tmp_path / "collector-state.db")
    writer = SQLiteQualityMetrics(database, release_version="1.2.3")
    writer_reference = weakref.ref(writer)
    logger = configure_debug_logging(tmp_path, DebugLogConfig(logger_name="tests.debug.weak_sink"))
    set_runtime_status_sink(logger, writer.record_runtime_status)
    assert writer.close(timeout_seconds=2)
    assert not writer.record_runtime_status(
        "sync_progress", {"progress": {"status": "progress"}}, "2026-10-11T01:02:03+00:00"
    )

    del writer
    gc.collect()
    assert writer_reference() is None


def test_runtime_projection_ignores_older_delayed_updates_and_refreshes_repeated_progress(tmp_path: Path) -> None:
    database = StateDB(tmp_path / "collector-state.db")
    fields = {"progress": {"status": "reading", "records_completed": 4}}
    write_runtime_status_event(database, "sync_progress", fields, "2026-10-11T01:02:03.000000+00:00")
    write_runtime_status_event(database, "sync_progress", fields, "2026-10-11T01:02:04.000000+00:00")
    projection = cast(dict[str, object], read_runtime_status(database))
    assert projection["updated_at"] == "2026-10-11T01:02:04.000000+00:00"

    older = merge_runtime_status(
        projection,
        "sync_progress",
        {"progress": {"status": "session_error"}},
        "2026-10-11T01:02:03.500000+00:00",
    )
    assert older is not None
    assert older["updated_at"] == "2026-10-11T01:02:04.000000+00:00"
    assert cast(dict[str, object], older["progress"])["status"] == "reading"


def test_legacy_runtime_projection_matches_import_and_preserves_source_timestamps(tmp_path: Path) -> None:
    rows = (
        {
            "event": "sync_progress",
            "fields": {"progress": {"status": "progress", "records_completed": 3}},
            "timestamp": "2026-10-11T06:02:03.123456+03:00",
        },
        {
            "event": "sync_progress",
            "fields": {
                "progress": {
                    "event": "pendant_observation",
                    "status": "operational",
                    "battery_percent": 71,
                    "firmware": "1.2.3",
                }
            },
            "timestamp": "2026-10-11T03:02:04.654321+00:00",
        },
        {
            "event": "ble_link_rssi_observed",
            "fields": {"rssi_dbm": -68},
            "timestamp": "2026-10-11T03:02:05.000000+00:00",
        },
    )
    expected = legacy_runtime_projection(rows)
    database = StateDB(tmp_path / "collector-state.db")
    import_legacy_runtime_status(database, rows)

    assert expected is not None
    assert read_runtime_status(database) == expected
    assert expected["updated_at"] == "2026-10-11T03:02:04.654321+00:00"
    assert expected["observation_at"] == "2026-10-11T03:02:04.654321+00:00"
    assert expected["battery_observed_at"] == "2026-10-11T03:02:04.654321+00:00"
    assert expected["connection_rssi_observed_at"] == "2026-10-11T03:02:05.000000+00:00"


def test_unavailable_rssi_does_not_replace_a_numeric_observation(tmp_path: Path) -> None:
    database = StateDB(tmp_path / "collector-state.db")
    rows = (
        {
            "event": "ble_link_rssi_observed",
            "fields": {"rssi_dbm": None, "status_name": "success", "status_hex": "0x00"},
            "timestamp": "2026-10-11T03:02:03+00:00",
        },
        {
            "event": "ble_link_rssi_observed",
            "fields": {"rssi_dbm": -68},
            "timestamp": "2026-10-11T03:02:04+00:00",
        },
        {
            "event": "ble_link_rssi_observed",
            "fields": {"rssi_dbm": None, "status_name": "success", "status_hex": "0x00"},
            "timestamp": "2026-10-11T03:02:05+00:00",
        },
    )
    assert legacy_runtime_projection(rows[:1]) is None
    import_legacy_runtime_status(database, rows)
    projection = cast(dict[str, object], read_runtime_status(database))
    assert projection["connection_rssi_dbm"] == -68
    assert projection["connection_rssi_observed_at"] == "2026-10-11T03:02:04+00:00"


def test_live_unavailable_rssi_keeps_status_absent(tmp_path: Path) -> None:
    database = StateDB(tmp_path / "collector-state.db")
    writer = SQLiteQualityMetrics(database, release_version="1.2.3")
    logger = configure_debug_logging(tmp_path, DebugLogConfig(logger_name="tests.debug.unavailable_rssi"))
    set_runtime_status_sink(logger, writer.record_runtime_status)
    try:
        debug_event("ble_link_rssi_observed", logger=logger, rssi_dbm=None, status_name="success")
        assert writer.close(timeout_seconds=2)
    finally:
        close_debug_logging(logger)
    assert read_runtime_status(database) is None


@pytest.mark.parametrize(
    "value",
    [
        pytest.param({}, id="missing-envelope-fields"),
        pytest.param(
            {"event": "sync_progress", "fields": [], "timestamp": "2026-10-11T01:02:03+00:00"},
            id="fields-not-an-object",
        ),
        pytest.param(
            {"event": "sync_progress", "fields": {}, "timestamp": "not-a-timestamp"},
            id="invalid-timestamp",
        ),
        pytest.param(
            {"event": "sync_progress", "fields": {}, "timestamp": "2026-10-11T01:02:03"},
            id="timezone-naive-timestamp",
        ),
        pytest.param(
            {
                "event": "sync_progress",
                "fields": {"progress": []},
                "timestamp": "2026-10-11T01:02:03+00:00",
            },
            id="progress-not-an-object",
        ),
        pytest.param(
            {
                "event": "sync_progress",
                "fields": {"progress": {"status": 3}},
                "timestamp": "2026-10-11T01:02:03+00:00",
            },
            id="status-not-text",
        ),
        pytest.param(
            {
                "event": "sync_progress",
                "fields": {"progress": {"status": "progress", "event": 3}},
                "timestamp": "2026-10-11T01:02:03+00:00",
            },
            id="observation-type-not-text",
        ),
        pytest.param(
            {
                "event": "sync_progress",
                "fields": {"progress": {"status": "progress", "battery_percent": True}},
                "timestamp": "2026-10-11T01:02:03+00:00",
            },
            id="boolean-battery-is-not-an-integer-reading",
        ),
        pytest.param(
            {
                "event": "sync_progress",
                "fields": {"progress": {"status": "progress", "battery_percent": "71"}},
                "timestamp": "2026-10-11T01:02:03+00:00",
            },
            id="text-battery-is-not-an-integer-reading",
        ),
        pytest.param(
            {
                "event": "sync_progress",
                "fields": {"progress": {"status": "progress", "firmware": 1}},
                "timestamp": "2026-10-11T01:02:03+00:00",
            },
            id="firmware-not-text",
        ),
        pytest.param(
            {
                "event": "ble_link_rssi_observed",
                "fields": {"rssi_dbm": False},
                "timestamp": "2026-10-11T01:02:03+00:00",
            },
            id="boolean-rssi-is-not-an-integer-reading",
        ),
        pytest.param(
            {
                "event": "ble_link_rssi_observed",
                "fields": {"rssi_dbm": "-68"},
                "timestamp": "2026-10-11T01:02:03+00:00",
            },
            id="text-rssi-is-not-an-integer-reading",
        ),
        pytest.param(
            {
                "event": "ble_link_rssi_observed",
                "fields": {},
                "timestamp": "2026-10-11T01:02:03+00:00",
            },
            id="missing-rssi-is-not-an-unavailable-reading",
        ),
        pytest.param(
            {
                "event": "unsupported",
                "fields": {},
                "timestamp": "2026-10-11T01:02:03+00:00",
            },
            id="unsupported-event",
        ),
    ],
)
def test_runtime_event_validator_rejects_malformed_event_boundaries(value: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        validate_runtime_event(value)

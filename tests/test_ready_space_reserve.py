"""Public v2 space admission reserves bounded metadata work, not unrelated audio pages."""

from __future__ import annotations

import os
from contextlib import closing
from pathlib import Path
from struct import pack
from typing import cast

import pytest

from omi_collector.capture.adapters import ready_bundles, ready_storage
from omi_collector.capture.adapters.collector_state_db import StateDB
from omi_collector.capture.adapters.internal_audio_store import (
    AUDIO_PAYLOAD_SIZE,
    AUDIO_RECORD_SIZE,
    InternalAudioStore,
)
from omi_collector.capture.adapters.ready_bundles import (
    PublicAudioV2Options,
    ReadyOutcomeState,
    SqlitePublicationSource,
)
from omi_collector.capture.domain.clock_state import ClockState
from omi_collector.config import ReadyConfig
from test_public_audio_v2_integration import _source as _verified_source

_FILLER_RECORDS = 20_000
_FREE_ABOVE_HEADROOM = 5 * 1024 * 1024


def _record(timestamp: int, fill: int) -> bytes:
    return pack(">I", timestamp) + bytes((2, 8, fill)) + bytes(AUDIO_RECORD_SIZE - 7)


def _inflate_unrelated_audio(store: InternalAudioStore) -> None:
    source_id = "f" * 32
    store.create_source(source_id, "attempt", 0, _FILLER_RECORDS)
    payload = bytes(AUDIO_PAYLOAD_SIZE)
    with closing(store.state_db.open_connection()) as connection:
        connection.execute("BEGIN IMMEDIATE")
        connection.executemany(
            "INSERT INTO capture_record(source_id,ordinal,device_timestamp,payload) VALUES (?,?,?,?)",
            ((source_id, ordinal, ordinal, payload) for ordinal in range(_FILLER_RECORDS)),
        )
        connection.execute(
            "UPDATE capture_source SET lifecycle='covered',committed_count=?,committed_sha256=? WHERE source_id=?",
            (_FILLER_RECORDS, "0" * 64, source_id),
        )
        connection.commit()


def _sealed_source(store: InternalAudioStore) -> SqlitePublicationSource:
    raw = _record(100, 1)
    return _verified_source(store, "a" * 32, 100, (raw,))


@pytest.mark.parametrize("split_filesystem", [False, True], ids=["shared-device", "split-devices"])
def test_v2_reserve_ignores_unrelated_audio_pages_and_checks_each_device(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, split_filesystem: bool
) -> None:
    database = StateDB(tmp_path / "state.sqlite3")
    store = InternalAudioStore(database)
    _inflate_unrelated_audio(store)
    source = _sealed_source(store)
    ready = tmp_path / "ready"
    ready.mkdir()
    ready.chmod(0o2750)

    with closing(database.open_connection(read_only=True)) as connection:
        page_size = cast(int, connection.execute("PRAGMA page_size").fetchone()[0])
        page_count = cast(int, connection.execute("PRAGMA page_count").fetchone()[0])
    database_bytes = max(database.path.stat().st_size, page_size * page_count)
    available = ready_storage.TYPED_SPACE_HEADROOM + _FREE_ABOVE_HEADROOM
    assert ready_storage.TYPED_SPACE_HEADROOM + database_bytes > available

    real_stat = Path.stat
    database_device = real_stat(database.path).st_dev

    def fake_stat(path: Path, *, follow_symlinks: bool = True):
        result = real_stat(path, follow_symlinks=follow_symlinks)
        device = (database_device + 1) if split_filesystem and path == database.path else result.st_dev
        return type(result)([*tuple(result)[:2], device, *tuple(result)[3:]]) if device != result.st_dev else result

    monkeypatch.setattr(Path, "stat", fake_stat)
    checked: list[Path] = []

    class _Available:
        f_frsize = 4096
        f_bavail = available // f_frsize

    monkeypatch.setattr(os, "statvfs", lambda path: checked.append(Path(path)) or _Available())
    outcome = ready_bundles.finalize_public_audio_v2(
        store,
        (source,),
        ready,
        PublicAudioV2Options(ReadyConfig(target_audio_seconds=0.02), ClockState(), 101, True, 128),
    )

    assert outcome.state is ReadyOutcomeState.PUBLISHED
    assert set(checked) == ({ready} if not split_filesystem else {ready, database.path.parent})
    store.close()


def test_v2_shortage_retains_requirements_for_both_filesystems(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    database = StateDB(tmp_path / "state.sqlite3")
    store = InternalAudioStore(database)
    source = _sealed_source(store)
    ready = tmp_path / "ready"
    ready.mkdir(mode=0o2750)
    ready.chmod(0o2750)
    real_stat = Path.stat
    database_device = real_stat(database.path).st_dev

    def fake_stat(path: Path, *, follow_symlinks: bool = True):
        result = real_stat(path, follow_symlinks=follow_symlinks)
        if path == database.path:
            return type(result)([*tuple(result)[:2], database_device + 1, *tuple(result)[3:]])
        return result

    monkeypatch.setattr(Path, "stat", fake_stat)
    checked: list[tuple[Path, int]] = []

    def shortage(path: Path, required: int) -> None:
        checked.append((path, required))
        raise ready_bundles.ReadySpaceError(path, required)

    monkeypatch.setattr(ready_storage, "_require_typed_filesystem_space", shortage)
    with pytest.raises(ready_bundles.ReadySpaceError) as raised:
        ready_bundles.finalize_public_audio_v2(
            store,
            (source,),
            ready,
            PublicAudioV2Options(ReadyConfig(target_audio_seconds=0.02), ClockState(), 101, True),
        )
    assert [path for path, _ in checked] == [ready, database.path.parent]
    assert raised.value.requirements == tuple(checked)
    store.close()

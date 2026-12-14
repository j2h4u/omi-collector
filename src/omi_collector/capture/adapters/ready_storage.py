"""Low-level READY filesystem, permission, durability, space, and proof-scratch primitives."""

from __future__ import annotations

import errno
import json
import os
import sqlite3
import stat
from collections.abc import Callable, Iterable, Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from hashlib import sha256
from math import ceil
from pathlib import Path
from typing import Literal, NoReturn, cast

from omi_collector.json_type_guards import is_list as _is_list

from ..domain.replay_proof import ProofPage, build_proof_pages, pack_page_index
from .collector_state_db import StateDBError, raise_if_sqlite_storage_fault
from .internal_audio_store import InternalAudioStore
from .ready_ledger import ReadyBundleError

MANIFEST_NAME = "manifest.json"
V2_AUDIO_NAME = "audio.ogg"
READY_DIRECTORY_MODE = 0o2750
READY_DIRECTORY_CREATE_MODE = READY_DIRECTORY_MODE & 0o777
READY_FILE_MODE = 0o640
TYPED_PAGE_MAX = 128
TYPED_SPACE_HEADROOM = 64 * 1024 * 1024
TYPED_JOURNAL_MARGIN_PAGES = 16
TYPED_BTREE_PAGES_PER_LEVEL = 3
# A 15-column range row needs at most 31 record-header bytes, nine-byte
# integer serializations, two eight-byte sequence blobs and short scalar text;
# identifiers and clock text are counted separately below. Round that <160-byte
# fixed part up to one explicit 256-byte per-row bound.
TYPED_METADATA_ROW_BYTES = 256
PROOF_SCRATCH_CACHE_KIB = 256


class ReadySpaceError(ReadyBundleError):
    """The measured reserve for a publication is unavailable."""

    def __init__(self, path: Path, required: int) -> None:
        super().__init__("insufficient filesystem space for typed ready publication")
        self.path = path
        self.required = required
        self.requirements: tuple[tuple[Path, int], ...] = ((path, required),)


class ReadyMaintenanceDeferredError(Exception):
    """Cooperative capture preemption before an ACK retirement marker."""


class ObservedDurabilityIOError(OSError):
    """An EIO was observed from a write, flush, or durability barrier."""


@dataclass(frozen=True, slots=True)
class V2ProofContent:
    """Canonical inputs covered by a v2 replay-proof content digest."""

    artifact_id: str
    order: int
    audio_sha256: str
    manifest_sha256: str
    records_sha256: str
    record_count: int
    packet_count: int
    projection_sha256: str
    page_index: bytes
    normalization_runs: bytes
    descriptor: bytes


@dataclass(frozen=True, slots=True)
class V2StageProof:
    """Prepared proof material held in bounded temporary scratch until reservation."""

    descriptor: bytes
    descriptor_sha256: str
    packed_runs: bytes
    records_sha256: str
    page_index: bytes
    scratch: sqlite3.Connection


def sql_one(cursor: sqlite3.Cursor) -> tuple[object, ...] | None:
    """Fetch a single row as a plain tuple and close the SQLite cursor."""
    try:
        row = cast(tuple[object, ...] | sqlite3.Row | None, cursor.fetchone())
        return None if row is None else tuple(row)
    finally:
        cursor.close()


def prepare_directory(path: Path) -> None:
    """Create a READY directory if missing and verify it is a non-symlink directory."""
    path.mkdir(mode=READY_DIRECTORY_CREATE_MODE, parents=True, exist_ok=True)
    if path.is_symlink() or not path.is_dir():
        raise ReadyBundleError("ready storage root is unsafe")


def require_shared_ready_directory(path: Path) -> None:
    """Verify the READY root has group-readable and setgid permissions."""
    mode = path.stat().st_mode
    required = stat.S_ISGID | stat.S_IRGRP | stat.S_IXGRP
    if mode & required != required:
        raise ReadyBundleError("ready directory is not group-readable and setgid")


def require_operator_ready_directory(path: Path) -> None:
    """Verify a READY bundle directory inherited setgid operator group access."""
    directory = path.lstat()
    parent = path.parent.stat()
    if (
        not stat.S_ISDIR(directory.st_mode)
        or stat.S_IMODE(directory.st_mode) != READY_DIRECTORY_MODE
        or directory.st_gid != parent.st_gid
    ):
        raise ReadyBundleError("ready bundle directory did not inherit operator access")


def require_v2_operator_access(path: Path) -> None:
    """Verify a v2 READY bundle directory and its artifacts preserve operator access."""
    require_operator_ready_directory(path)
    directory_gid = path.lstat().st_gid
    for name in (V2_AUDIO_NAME, MANIFEST_NAME):
        metadata = (path / name).lstat()
        if (
            not stat.S_ISREG(metadata.st_mode)
            or stat.S_IMODE(metadata.st_mode) != READY_FILE_MODE
            or metadata.st_gid != directory_gid
        ):
            raise ReadyBundleError("v2 ready artifact does not preserve operator access")


def write_file(path: Path, payload: bytes) -> None:
    """Exclusively create, chmod, flush, and fsync a READY file."""
    with path.open("xb") as stream:
        try:
            stream.write(payload)
        except OSError as error:
            _raise_if_observed_durability_eio(error)
        os.fchmod(stream.fileno(), READY_FILE_MODE)
        try:
            stream.flush()
        except OSError as error:
            _raise_if_observed_durability_eio(error)
    sync_regular_file(path)


def read_json(path: Path) -> object:
    """Read and parse a regular non-symlink JSON metadata file."""
    if path.is_symlink() or not path.is_file():
        raise ReadyBundleError("ready metadata is not a regular file")
    try:
        return cast(object, json.loads(path.read_text(encoding="utf-8")))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ReadyBundleError("ready metadata is invalid") from error


def remove_v2_artifact(
    path: Path,
    label: Literal["retired public audio v2 artifact", "v2 ready stage"],
) -> None:
    """Safely remove a validated v2 READY directory or stage and sync its parent."""
    if not os.path.lexists(path):
        return
    if path.is_symlink() or not path.is_dir():
        raise ReadyBundleError(f"{label} is unsafe")
    entries = {item.name: item for item in path.iterdir()}
    if not set(entries).issubset({V2_AUDIO_NAME, MANIFEST_NAME}):
        detail = "inventory is invalid" if label == "retired public audio v2 artifact" else "contains an unsafe entry"
        raise ReadyBundleError(f"{label} {detail}")
    for item in entries.values():
        if item.is_symlink() or not item.is_file():
            detail = "is unsafe" if label == "retired public audio v2 artifact" else "contains an unsafe entry"
            raise ReadyBundleError(f"{label} {detail}")
        item.unlink()
    path.rmdir()
    sync_directory(path.parent)


def materialize_v2_files(
    path: Path,
    artifact_id: str,
    validate: Callable[[Path, bool], None],
    write: Callable[[], None],
) -> Path:
    """Resume a validated stage or atomically install its READY directory."""
    destination = path.parent / artifact_id
    if os.path.lexists(destination):
        validate(destination, True)
        remove_v2_artifact(path, "v2 ready stage")
    else:
        if os.path.lexists(path):
            try:
                validate(path, False)
            except ReadyBundleError:
                remove_v2_artifact(path, "v2 ready stage")
        if not os.path.lexists(path):
            write()
        validate(path, False)
        try:
            path.rename(destination)
        except FileExistsError:
            validate(destination, True)
            remove_v2_artifact(path, "v2 ready stage")
        sync_directory(destination.parent)
    validate(destination, True)
    return destination


@contextmanager
def proof_page_scratch(records: Iterable[bytes], *, record_count: int) -> Iterator[tuple[bytes, sqlite3.Connection]]:
    """Build bounded file-backed SQLite temp scratch holding replay proof pages."""
    try:
        scratch = sqlite3.connect(":memory:")
    except sqlite3.DatabaseError as error:
        raise_if_sqlite_storage_fault(error)
        raise ReadyBundleError("private replay proof scratch could not be opened") from error
    try:
        try:
            scratch.execute("PRAGMA temp_store = FILE")
            mode = sql_one(scratch.execute("PRAGMA temp_store"))
            if mode != (1,):
                raise ReadyBundleError("private replay proof scratch is not file-backed")
            scratch.execute(f"PRAGMA temp.cache_size = -{PROOF_SCRATCH_CACHE_KIB}")
            cache_size = sql_one(scratch.execute("PRAGMA temp.cache_size"))
            if cache_size != (-PROOF_SCRATCH_CACHE_KIB,):
                raise ReadyBundleError("private replay proof scratch cache is unbounded")
            scratch.execute(
                "CREATE TEMP TABLE replay_proof_page ("
                "page_ordinal INTEGER PRIMARY KEY, first_record_index INTEGER NOT NULL, record_count INTEGER NOT NULL,"
                "hashes BLOB NOT NULL, page_sha256 BLOB NOT NULL) WITHOUT ROWID"
            )

            def prepared_pages() -> Iterator[ProofPage]:
                for ordinal, page in enumerate(build_proof_pages(records)):
                    scratch.execute(
                        "INSERT INTO replay_proof_page VALUES (?, ?, ?, ?, ?)",
                        (ordinal, page.first_record_index, page.record_count, page.hashes, page.page_sha256),
                    )
                    yield page

            page_index = pack_page_index(prepared_pages(), record_count=record_count)
            scratch.commit()
        except sqlite3.DatabaseError as error:
            raise_if_sqlite_storage_fault(error)
            raise ReadyBundleError("private replay proof scratch failed") from error
        yield page_index, scratch
    finally:
        scratch.close()


def replay_proof_page_values(connection: sqlite3.Connection) -> Iterator[tuple[object, ...]]:
    """Stream ordered proof-page tuples from the scratch SQLite connection."""
    yield from _stream_sql_rows(
        connection.execute(
            "SELECT page_ordinal,first_record_index,record_count,hashes,page_sha256 "
            "FROM replay_proof_page ORDER BY page_ordinal"
        )
    )


def _stream_sql_rows(cursor: sqlite3.Cursor) -> Iterator[tuple[object, ...]]:
    try:
        while True:
            raw_batch = cast(object, cursor.fetchmany(TYPED_PAGE_MAX))
            if not _is_list(raw_batch):
                raise ReadyBundleError("SQLite row stream returned an invalid batch")
            if not raw_batch:
                return
            for raw_row in raw_batch:
                if not isinstance(raw_row, (tuple, sqlite3.Row)):
                    raise ReadyBundleError("SQLite row stream returned an invalid row")
                yield tuple(cast(Iterable[object], raw_row))
    finally:
        cursor.close()


def insert_replay_proof_pages(
    connection: sqlite3.Connection,
    bundle_id: str,
    scratch: sqlite3.Connection,
) -> None:
    """Copy staged proof pages from scratch into the persistent state database."""
    connection.executemany(
        "INSERT INTO ready_replay_proof_page(bundle_id,page_ordinal,first_record_index,record_count,hashes,"
        "page_sha256) VALUES (?, ?, ?, ?, ?, ?)",
        ((bundle_id, *values) for values in replay_proof_page_values(scratch)),
    )


def digest(path: Path, should_defer: Callable[[], bool] | None = None) -> str:
    """Compute SHA-256 hex digest of a regular file, optionally yielding between chunks."""
    if path.is_symlink() or not path.is_file():
        raise ReadyBundleError("ready records are not a regular file")
    hasher = sha256()
    with path.open("rb") as stream:
        while True:
            if should_defer is not None and should_defer():
                raise ReadyMaintenanceDeferredError
            chunk = stream.read(1024 * 1024)
            if not chunk:
                break
            hasher.update(chunk)
    return hasher.hexdigest()


def sync_directory(path: Path) -> None:
    """Flush directory metadata changes to durable storage."""
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        try:
            os.fsync(descriptor)
        except OSError as error:
            _raise_if_observed_durability_eio(error)
    finally:
        os.close(descriptor)


def sync_regular_file(path: Path) -> None:
    """Ensure mode and durability barrier for a non-symlink regular READY file."""
    flags = os.O_RDONLY | os.O_CLOEXEC
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    descriptor = os.open(path, flags)
    try:
        os.fchmod(descriptor, READY_FILE_MODE)
        try:
            os.fsync(descriptor)
        except OSError as error:
            _raise_if_observed_durability_eio(error)
    finally:
        os.close(descriptor)


def _raise_if_observed_durability_eio(error: OSError) -> NoReturn:
    if error.errno == errno.EIO:
        raise ObservedDurabilityIOError(error.errno, "READY durability I/O error") from error
    raise error


def v2_proof_content_sha256(content: V2ProofContent) -> str:
    """Hash length-prefixed canonical v2 replay-proof fields."""
    hasher = sha256(b"omi-collector-replay-proof-v2\0")
    for value in (
        bytes.fromhex(content.artifact_id),
        content.order.to_bytes(8, "big"),
        bytes.fromhex(content.audio_sha256),
        bytes.fromhex(content.manifest_sha256),
        bytes.fromhex(content.records_sha256),
        content.record_count.to_bytes(8, "big"),
        content.packet_count.to_bytes(8, "big"),
        bytes.fromhex(content.projection_sha256),
        content.page_index,
        content.normalization_runs,
        content.descriptor,
    ):
        hasher.update(len(value).to_bytes(8, "big"))
        hasher.update(value)
    return hasher.hexdigest()


def _v2_database_space(dimensions: tuple[int, int, int, int], page_size: int, page_count: int) -> int:
    record_count, descriptor_bytes, slice_count, _ = dimensions
    proof_pages = ceil(record_count / 128)
    payload = (
        record_count * 64 + proof_pages * 64 + descriptor_bytes + slice_count * TYPED_METADATA_ROW_BYTES + 16 * 1024
    )
    mutations = slice_count + proof_pages + 12
    dirty_pages = TYPED_BTREE_PAGES_PER_LEVEL * max(1, page_count.bit_length()) * mutations
    return (
        min(page_count, dirty_pages) + dirty_pages + ceil(payload / page_size) + TYPED_JOURNAL_MARGIN_PAGES
    ) * page_size


def _require_typed_filesystem_space(path: Path, required: int) -> None:
    filesystem = os.statvfs(path)
    available = filesystem.f_bavail * filesystem.f_frsize
    if available < required:
        raise ReadySpaceError(path, required)


def require_v2_space(
    audio_store: InternalAudioStore,
    ready_root: Path,
    dimensions: tuple[int, int, int, int],
) -> None:
    """Ensure READY output and state database filesystems have bounded free space."""
    _, _, _, audio_bytes = dimensions
    database = audio_store.state_db.path
    try:
        with (
            closing(audio_store.state_db.open_connection(read_only=True)) as connection,
            audio_store.state_db.access(connection),
        ):
            page_size_row = sql_one(connection.execute("PRAGMA page_size"))
            page_count_row = sql_one(connection.execute("PRAGMA page_count"))
        if page_size_row is None or page_count_row is None:
            raise ReadyBundleError("v2 publication SQLite page accounting is unavailable")
        page_size, page_count = cast(int, page_size_row[0]), cast(int, page_count_row[0])
        if page_size <= 0 or page_count <= 0:
            raise ReadyBundleError("v2 publication SQLite page accounting is invalid")
        database_bytes = _v2_database_space(dimensions, page_size, page_count)
        output_bytes = audio_bytes + 64 * 1024
        ready_stat = ready_root.stat()
        database_stat = database.stat()
        if ready_stat.st_dev == database_stat.st_dev:
            requirements = ((ready_root, output_bytes + database_bytes + TYPED_SPACE_HEADROOM),)
        else:
            requirements = (
                (ready_root, output_bytes + TYPED_SPACE_HEADROOM),
                (database.parent, database_bytes + TYPED_SPACE_HEADROOM),
            )
        shortage = None
        for path, required in requirements:
            try:
                _require_typed_filesystem_space(path, required)
            except ReadySpaceError as error:
                shortage = error
        if shortage is not None:
            shortage.requirements = requirements
            raise shortage
    except ReadyBundleError:
        raise
    except (OSError, StateDBError, sqlite3.DatabaseError, TypeError, IndexError) as error:
        raise_if_sqlite_storage_fault(error)
        raise ReadyBundleError("v2 publication space reserve could not be inspected") from error

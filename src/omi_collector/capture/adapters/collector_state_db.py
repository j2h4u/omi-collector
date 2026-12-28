"""Small SQLite store for Collector-owned mutable domain snapshots."""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import stat
import sys
import threading
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager, suppress
from enum import StrEnum
from pathlib import Path
from typing import cast, overload
from urllib.parse import quote

from ..application.storage_fault import FatalInternalAudioStorageError, TransientInternalAudioStorageError
from .collector_state_schema import (
    SCHEMA_VERSION,
    StateDBError,
    fetchall,
    fetchone,
    install_audio_schema,
    row_int,
    row_text,
    user_version,
    validate_audio_schema,
    validate_state_schema,
)
from .sqlite_admission import admit_exclusive, admit_immediate, commit_with_busy_retry

_BUSY_TIMEOUT_MS = 5_000
_READ_BUSY_TIMEOUT_MS = 30_000
_STATE_DB_MODE = 0o640


class StateKind(StrEnum):
    FIRMWARE = "firmware"
    OPERATIONAL_STATUS = "operational_status"
    CONFIRMED_LOSS = "confirmed_loss"
    ATTEMPT = "attempt"
    QUARANTINE = "quarantine"
    READY_PUBLICATION = "ready_publication"
    READY_CLOSURE = "ready_closure"
    CLOCK = "clock"
    PHY_RESTORATION = "phy_restoration"
    MIGRATION = "migration"
    PUBLICATION_GENERATION = "publication_generation"
    QUALITY_EVENT = "quality_event"
    RUNTIME_STATUS = "runtime_status"
    QUALITY_EVENT_BUDGET = "quality_event_budget"
    COMPACTION = "compaction"
    PENDANT_DRAIN = "pendant_drain"
    BLE_SCAN_INCIDENT = "ble_scan_incident"
    PUBLICATION_CONTRACT = "publication_contract"
    PUBLICATION_V2_FRONTIER = "publication_v2_frontier"
    PACKET_SUMMARY = "packet_summary"
    PENDANT_STORAGE_INCIDENT = "pendant_storage_incident"
    AUDIO_DAMAGE_ALERT = "audio_damage_alert"
    AUDIO_DAMAGE_ELIGIBLE = "audio_damage_eligible"
    HISTORICAL_RESOLUTION = "historical_resolution"
    PHYSICAL_IMPORT = "physical_import"
    PHYSICAL_CONTINUATION = "physical_continuation"
    ORDERED_FULL_REPLAY = "ordered_full_replay"
    ORDERED_SUCCESSOR = "ordered_successor"
    ORDERED_REPLAY_SUCCESSOR = "ordered_replay_successor"
    ORDERED_RETIREMENT = "ordered_retirement"
    CAPTURE_READ_ORDER = "capture_read_order"
    CAPTURE_PHYSICAL_RECEIPT = "capture_physical_receipt"
    SALVAGE_DRAIN_PERMIT = "salvage_drain_permit"
    SALVAGE_PUBLICATION_RECEIPT = "salvage_publication_receipt"
    SALVAGE_COHORT = "salvage_cohort"
    SALVAGE_SOURCE_TERMINAL = "salvage_source_terminal"
    SALVAGE_PUBLICATION_BOUNDARY = "salvage_publication_boundary"


class StateDBVersionError(StateDBError):
    """An existing database has an unsupported schema version."""

    def __init__(self, version: int) -> None:
        super().__init__("state database schema is unsupported")
        self.version = version


def raise_if_sqlite_storage_fault(error: BaseException) -> None:
    """Classify only the error being handled, never an arbitrary cause chain."""

    code = getattr(error, "sqlite_errorcode", None)
    if type(code) is not int:
        return
    primary = code & 0xFF
    if primary in {sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB}:
        raise FatalInternalAudioStorageError("canonical audio database is corrupt", sqlite_errorcode=code) from error
    if primary in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}:
        raise TransientInternalAudioStorageError("canonical audio database is busy", sqlite_errorcode=code) from error


def raise_if_sqlite_corrupt(error: BaseException) -> None:
    """Stop before attempted reconciliation can hide a corrupt SQLite page."""

    code = getattr(error, "sqlite_errorcode", None)
    if type(code) is int and code & 0xFF in {sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB}:
        raise FatalInternalAudioStorageError("canonical audio database is corrupt", sqlite_errorcode=code) from error


def _database_failure(message: str, error: BaseException) -> StateDBError:
    raise_if_sqlite_storage_fault(error)
    return StateDBError(message, sqlite_errorcode=getattr(error, "sqlite_errorcode", None))


class _Operations:
    """Operations bound to one connection, shared by DB and transaction handles."""

    def __init__(self, connection: sqlite3.Connection) -> None:
        self._connection = connection

    def get(self, kind: StateKind, item_id: str) -> dict[str, object] | None:
        _validate_key(kind, item_id)
        try:
            row = fetchone(
                self._connection.execute("SELECT payload FROM state WHERE kind = ? AND id = ?", (kind.value, item_id))
            )
        except sqlite3.DatabaseError as error:
            raise _database_failure("state database read failed", error) from error
        return decode_state_payload(row_text(row, 0)) if row is not None else None

    def list(self, kind: StateKind, *, limit: int | None = None) -> tuple[tuple[str, dict[str, object]], ...]:
        _validate_kind(kind)
        if limit is not None and (type(limit) is not int or limit < 0):
            raise StateDBError("state list limit is invalid")
        try:
            query = "SELECT id, payload FROM state WHERE kind = ? ORDER BY id"
            parameters: tuple[str | int, ...] = (kind.value,)
            if limit is not None:
                query += " LIMIT ?"
                parameters += (limit,)
            rows = fetchall(self._connection.execute(query, parameters))
        except sqlite3.DatabaseError as error:
            raise _database_failure("state database list failed", error) from error
        return tuple((row_text(row, 0), decode_state_payload(row_text(row, 1))) for row in rows)

    def put(self, kind: StateKind, item_id: str, payload: dict[str, object]) -> None:
        _validate_key(kind, item_id)
        encoded = encode_state_payload(payload)
        try:
            row = fetchone(
                self._connection.execute("SELECT payload FROM state WHERE kind = ? AND id = ?", (kind.value, item_id))
            )
            if row is not None:
                stored = row_text(row, 0)
                decode_state_payload(stored)
                if stored == encoded:
                    return
            self._connection.execute(
                "INSERT INTO state(kind, id, payload) VALUES (?, ?, ?) "
                "ON CONFLICT(kind, id) DO UPDATE SET payload = excluded.payload",
                (kind.value, item_id, encoded),
            )
        except sqlite3.DatabaseError as error:
            raise _database_failure("state database write failed", error) from error

    def delete(self, kind: StateKind, item_id: str) -> bool:
        _validate_key(kind, item_id)
        try:
            cursor = self._connection.execute("DELETE FROM state WHERE kind = ? AND id = ?", (kind.value, item_id))
        except sqlite3.DatabaseError as error:
            raise _database_failure("state database delete failed", error) from error
        try:
            return cursor.rowcount == 1
        finally:
            cursor.close()


class StateTransaction(_Operations):
    """Operations on the one connection held by a ``StateDB.transaction``."""

    def __init__(self, connection: sqlite3.Connection) -> None:
        super().__init__(connection)
        self._publication_changed = False

    def put(self, kind: StateKind, item_id: str, payload: dict[str, object]) -> None:
        before = self._connection.total_changes
        super().put(kind, item_id, payload)
        self._publication_changed |= self._connection.total_changes != before and _is_publication_input(kind)

    def put_retired_ready_publication(self, item_id: str, payload: dict[str, object]) -> None:
        """Record a completed ACK without treating physical retirement as new input."""
        if payload.get("state") != "retired":
            raise StateDBError("ready publication retirement state is invalid")
        super().put(StateKind.READY_PUBLICATION, item_id, payload)

    def delete(self, kind: StateKind, item_id: str) -> bool:
        deleted = super().delete(kind, item_id)
        self._publication_changed |= deleted and _is_publication_input(kind)
        return deleted

    def get_generation(self) -> int:
        row = super().get(StateKind.PUBLICATION_GENERATION, "current")
        return _generation_value(row)

    def mark_publication_changed(self) -> None:
        """Wake publication for a typed audio mutation in this transaction."""

        self._publication_changed = True

    def delete_active_replay_proof(self, bundle_id: str) -> bool:
        """Delete the ACKed proof without waking the publication scheduler."""

        try:
            cursor = self._connection.execute(
                "DELETE FROM ready_replay_proof WHERE bundle_id=? AND lifecycle='active'", (bundle_id,)
            )
        except sqlite3.DatabaseError as error:
            raise _database_failure("private replay proof deletion failed", error) from error
        try:
            deleted = cursor.rowcount == 1
        finally:
            cursor.close()
        return deleted

    def payload_bytes(self, kind: StateKind, *, row_overhead: int = 0) -> int:
        _validate_kind(kind)
        if type(row_overhead) is not int or row_overhead < 0:
            raise StateDBError("state payload row overhead is invalid")
        try:
            row = fetchone(
                self._connection.execute(
                    "SELECT COALESCE(SUM(length(CAST(payload AS BLOB)) + ?), 0) FROM state WHERE kind = ?",
                    (row_overhead, kind.value),
                )
            )
        except sqlite3.DatabaseError as error:
            raise _database_failure("state payload size query failed", error) from error
        if row is None:
            raise StateDBError("state payload size is invalid")
        size = row_int(row, 0)
        if size < 0:
            raise StateDBError("state payload size is invalid")
        return size

    def _bump_generation(self) -> None:
        generation = self.get_generation()
        if generation == 2**63 - 1:
            raise StateDBError("publication generation is exhausted")
        _Operations.put(self, StateKind.PUBLICATION_GENERATION, "current", {"value": generation + 1})

    def finish(self) -> None:
        """Apply the publication-generation change on this same open transaction."""

        if self._publication_changed:
            self._bump_generation()


class _GuardedCursor(sqlite3.Cursor):
    """Reject a stale raw handle before it touches a different write owner."""

    _state_db: StateDB
    _owner: sqlite3.Connection

    def _check(self) -> None:
        self._state_db._check_sql_thread(self._owner)

    def execute(self, sql: str, parameters: object = (), /) -> _GuardedCursor:
        self._check()
        super().execute(sql, cast(tuple[object, ...] | dict[str, object], parameters))
        return self

    def executemany(self, sql: str, parameters: Iterable[object], /) -> _GuardedCursor:
        self._check()
        super().executemany(sql, cast(Iterable[tuple[object, ...] | dict[str, object]], parameters))
        return self

    def fetchone(self) -> sqlite3.Row | None:
        self._check()
        return cast(sqlite3.Row | None, super().fetchone())

    def fetchall(self) -> list[sqlite3.Row]:
        self._check()
        return cast(list[sqlite3.Row], super().fetchall())

    def fetchmany(self, size: int | None = 1) -> list[sqlite3.Row]:
        self._check()
        return cast(list[sqlite3.Row], super().fetchmany(size))

    def __next__(self) -> sqlite3.Row:
        self._check()
        return cast(sqlite3.Row, super().__next__())


class _GuardedConnection(sqlite3.Connection):
    """Retain the shared-instance check even for a previously opened handle."""

    _state_db: StateDB

    def bind(self, state_db: StateDB) -> None:
        self._state_db = state_db

    def _check(self) -> None:
        self._state_db._check_sql_thread(self)

    @overload
    def cursor(self, factory: None = None) -> sqlite3.Cursor: ...

    @overload
    def cursor[CursorT: sqlite3.Cursor](self, factory: Callable[[sqlite3.Connection], CursorT]) -> CursorT: ...

    def cursor(self, factory: Callable[[sqlite3.Connection], sqlite3.Cursor] | None = None) -> sqlite3.Cursor:
        self._check()
        if factory not in {None, _GuardedCursor}:
            raise StateDBError("custom state database cursors are unsupported")
        cursor = cast(_GuardedCursor, super().cursor(factory=_GuardedCursor))
        cursor._state_db = self._state_db
        cursor._owner = self
        return cursor

    def execute(self, sql: str, parameters: object = (), /) -> sqlite3.Cursor:
        self._check()
        return self.cursor().execute(sql, cast(tuple[object, ...] | dict[str, object], parameters))

    def executemany(self, sql: str, parameters: Iterable[object], /) -> sqlite3.Cursor:
        self._check()
        return self.cursor().executemany(sql, cast(Iterable[tuple[object, ...] | dict[str, object]], parameters))

    def executescript(self, sql_script: str, /) -> sqlite3.Cursor:
        self._check()
        return super().executescript(sql_script)

    def commit(self) -> None:
        self._check()
        commit_with_busy_retry(self, super().commit)

    def rollback(self) -> None:
        self._check()
        super().rollback()


def _guarded_connect(uri: str, state_db: StateDB, *, timeout_ms: int) -> sqlite3.Connection:
    connection = sqlite3.connect(
        uri, uri=True, timeout=timeout_ms / 1000, isolation_level=None, factory=_GuardedConnection
    )
    if isinstance(connection, _GuardedConnection):
        connection.bind(state_db)
    return connection


class StateDB(_Operations):
    """Thread-safe facade; each call owns and closes its SQLite connection."""

    def __init__(self, path: Path, *, read_only: bool = False, read_timeout_ms: int = _READ_BUSY_TIMEOUT_MS) -> None:
        self.path = Path(path).absolute()
        self.read_only = read_only
        self._read_timeout_ms = read_timeout_ms
        self._active = threading.local()
        self._access_lock = threading.RLock()
        self._allow_create = not read_only and not self.path.exists()
        if read_only:
            _require_directory(self.path.parent)
            self._validate_existing()
        else:
            _ensure_directory(self.path.parent)
            self._initialize()

    def _check_sql_thread(self, connection: sqlite3.Connection) -> None:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            raise StateDBError("state database access on the event-loop thread")
        owner = getattr(self._active, "write_connection", None)
        if owner is not None and owner is not connection:
            raise StateDBError("another state connection owns the write transaction")

    @contextmanager
    def access(self, connection: sqlite3.Connection | None = None) -> Iterator[None]:
        """Serialize this instance's active SQL, including cursor and transaction life."""

        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            raise StateDBError("state database access on the event-loop thread")
        with self._access_lock:
            owner = getattr(self._active, "write_connection", None)
            if owner is not None and owner is not connection:
                raise StateDBError("another state connection owns the write transaction")
            self._active.access_depth = getattr(self._active, "access_depth", 0) + 1
            try:
                yield
            finally:
                self._active.access_depth -= 1
                if self._active.access_depth == 0:
                    owner = cast(sqlite3.Connection | None, getattr(self._active, "write_connection", None))
                    if owner is not None:
                        if owner.in_transaction:
                            raise StateDBError("state write transaction escaped its access guard")
                        self._active.write_connection = None

    def _begin_write(self, connection: sqlite3.Connection, admit: Callable[[sqlite3.Connection], None]) -> None:
        if getattr(self._active, "access_depth", 0) == 0:
            raise StateDBError("write admission requires the state access guard")
        owner = getattr(self._active, "write_connection", None)
        if owner is not None and owner is not connection:
            raise StateDBError("another state connection owns the write transaction")
        admit(connection)
        self._active.write_connection = connection

    def begin_exclusive(self, connection: sqlite3.Connection) -> None:
        """Admit a schema or recovery transaction as this thread's sole writer."""

        self._begin_write(connection, admit_exclusive)

    def begin_write(self, connection: sqlite3.Connection) -> None:
        """Admit a runtime writer without blocking readers of committed data."""

        self._begin_write(connection, admit_immediate)

    def end_write(self, connection: sqlite3.Connection) -> None:
        """Release ownership only after the transaction has actually ended."""

        if getattr(self._active, "access_depth", 0) == 0:
            raise StateDBError("write completion requires the state access guard")
        if getattr(self._active, "write_connection", None) is not connection:
            raise StateDBError("state write owner is invalid")
        if connection.in_transaction:
            raise StateDBError("state write transaction is still active")
        self._active.write_connection = None

    def close_managed_write(self, connection: sqlite3.Connection) -> None:
        """Retain a prior corruption fatal if rollback itself could not settle."""

        if getattr(self._active, "write_connection", None) is connection:
            if connection.in_transaction:
                pending = sys.exception()
                try:
                    connection.close()
                except sqlite3.DatabaseError as close_error:
                    if isinstance(pending, FatalInternalAudioStorageError):
                        raise pending from pending.__cause__
                    raise FatalInternalAudioStorageError("state write transaction could not be closed") from close_error
                finally:
                    self._active.write_connection = None
                if not isinstance(pending, FatalInternalAudioStorageError):
                    raise FatalInternalAudioStorageError(
                        "state write transaction could not be rolled back"
                    ) from pending
                return
            self.end_write(connection)
        connection.close()

    def rollback_managed_write(self, connection: sqlite3.Connection, error: BaseException) -> None:
        """Attempt one rollback while retaining the first direct corruption fault."""

        corruption: FatalInternalAudioStorageError | None = (
            error if isinstance(error, FatalInternalAudioStorageError) else None
        )
        if corruption is None:
            try:
                raise_if_sqlite_corrupt(error)
            except FatalInternalAudioStorageError as classified:
                corruption = classified
        if connection.in_transaction:
            try:
                connection.rollback()
            except sqlite3.DatabaseError as rollback_error:
                error.add_note(
                    f"Rollback failed ({type(rollback_error).__name__}, "
                    f"SQLite code={getattr(rollback_error, 'sqlite_errorcode', None)}, "
                    f"name={getattr(rollback_error, 'sqlite_errorname', None)}): {rollback_error}"
                )
                if corruption is None:
                    raise_if_sqlite_corrupt(rollback_error)
        if corruption is not None:
            if corruption is error:
                raise corruption
            raise corruption from error

    def _connect(self) -> sqlite3.Connection:
        with self.access():
            return self._connect_unlocked()

    def _connect_unlocked(self) -> sqlite3.Connection:
        connection: sqlite3.Connection | None = None
        try:
            if self.path.is_symlink():
                raise StateDBError("state database must not be a symlink")
            if self.read_only and not self.path.is_file():
                raise StateDBError("state database does not exist")
            mode = "ro" if self.read_only else "rwc" if self._allow_create and not self.path.exists() else "rw"
            uri = f"file:{quote(self.path.as_posix(), safe='/')}?mode={mode}"
            timeout_ms = self._read_timeout_ms if self.read_only else _BUSY_TIMEOUT_MS
            connection = _guarded_connect(uri, self, timeout_ms=timeout_ms)
            connection.row_factory = sqlite3.Row
            connection.execute(f"PRAGMA busy_timeout = {timeout_ms}")
            connection.execute("PRAGMA synchronous = EXTRA")
            connection.execute("PRAGMA foreign_keys = ON")
            journal_row = fetchone(connection.execute("PRAGMA journal_mode"))
            if journal_row is None:
                raise StateDBError("state database journal mode is unavailable")
            journal_mode = row_text(journal_row, 0)
            if journal_mode.lower() != "delete" and not self.read_only:
                connection.execute("PRAGMA journal_mode = DELETE")
            elif journal_mode.lower() != "delete":
                raise StateDBError("state database journal mode is unsupported")
            return connection
        except (OSError, sqlite3.DatabaseError) as error:
            if connection is not None:
                connection.close()
            raise _database_failure("state database is unavailable", error) from error
        except BaseException:
            if connection is not None:
                connection.close()
            raise

    def _initialize(self) -> None:
        with self.access():
            self._initialize_locked()

    def _initialize_locked(self) -> None:
        connection = self._connect_unlocked()
        try:
            mode = fetchone(connection.execute("PRAGMA journal_mode = DELETE"))
            if mode is None or row_text(mode, 0).lower() != "delete":
                raise StateDBError("state database journal mode is unsupported")
            self.begin_exclusive(connection)
            version = user_version(connection)
            tables = {
                name
                for row in fetchall(connection.execute("SELECT name FROM sqlite_master WHERE type = 'table'"))
                if not (name := row_text(row, 0)).startswith("sqlite_")
            }
            if version == 0 and not tables:
                connection.execute(
                    "CREATE TABLE state ("
                    "kind TEXT NOT NULL, id TEXT NOT NULL, payload TEXT NOT NULL, "
                    "PRIMARY KEY(kind, id)) WITHOUT ROWID"
                )
                connection.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
                install_audio_schema(connection)
                connection.execute(
                    "INSERT INTO state(kind,id,payload) VALUES (?,?,?)",
                    (
                        StateKind.PUBLICATION_CONTRACT.value,
                        "current",
                        encode_state_payload({"version": 1, "mode": "v2_open", "next_public_order": 0}),
                    ),
                )
            elif version != SCHEMA_VERSION or "state" not in tables:
                raise StateDBError("state database schema is unsupported")
            validate_state_schema(connection)
            validate_audio_schema(connection)
            connection.commit()
            self._allow_create = False
            mode = stat.S_IMODE(self.path.stat().st_mode)
            if mode != _STATE_DB_MODE:
                self.path.chmod(_STATE_DB_MODE)
        except (OSError, sqlite3.DatabaseError) as error:
            _rollback(connection)
            raise _database_failure("state database initialization failed", error) from error
        except BaseException:
            _rollback(connection)
            raise
        finally:
            self.close_managed_write(connection)

    def _validate_existing(self) -> None:
        with self.access():
            self._validate_existing_locked()

    def _validate_existing_locked(self) -> None:
        connection = self._connect_unlocked()
        try:
            version = user_version(connection)
            tables = {
                name
                for row in fetchall(connection.execute("SELECT name FROM sqlite_master WHERE type = 'table'"))
                if not (name := row_text(row, 0)).startswith("sqlite_")
            }
            if version != SCHEMA_VERSION:
                raise StateDBVersionError(version)
            if "state" not in tables:
                raise StateDBError("state database schema is unsupported")
            validate_state_schema(connection)
            validate_audio_schema(connection)
        except sqlite3.DatabaseError as error:
            raise _database_failure("state database validation failed", error) from error
        finally:
            connection.close()

    def _ensure_outside_transaction(self) -> None:
        if getattr(self._active, "in_transaction", False):
            raise StateDBError("use the active state transaction handle")

    @contextmanager
    def _connection_for_call(self, *, write: bool = False) -> Iterator[sqlite3.Connection]:
        self._ensure_outside_transaction()
        if write and self.read_only:
            raise StateDBError("state database is read-only")
        with self.access():
            connection = self._connect_unlocked()
            try:
                if write:
                    self.begin_write(connection)
                yield connection
                if write:
                    connection.commit()
            except sqlite3.DatabaseError as error:
                if write:
                    _rollback(connection)
                raise _database_failure("state database transaction failed", error) from error
            except BaseException:
                if write:
                    _rollback(connection)
                raise
            finally:
                if write:
                    self.close_managed_write(connection)
                else:
                    connection.close()

    @contextmanager
    def typed_write_transaction(self) -> Iterator[sqlite3.Connection]:
        """Commit typed custody rows with managed rollback and corruption handling."""
        with self.access():
            connection = self.open_connection()
            try:
                self.begin_write(connection)
                yield connection
                connection.commit()
            except BaseException as error:
                self.rollback_managed_write(connection, error)
                raise
            finally:
                self.close_managed_write(connection)

    def get(self, kind: StateKind, item_id: str) -> dict[str, object] | None:
        with self._connection_for_call() as connection:
            return _Operations(connection).get(kind, item_id)

    def list(self, kind: StateKind, *, limit: int | None = None) -> tuple[tuple[str, dict[str, object]], ...]:
        with self._connection_for_call() as connection:
            return _Operations(connection).list(kind, limit=limit)

    def put(self, kind: StateKind, item_id: str, payload: dict[str, object]) -> None:
        with self.transaction() as transaction:
            transaction.put(kind, item_id, payload)

    def delete(self, kind: StateKind, item_id: str) -> bool:
        with self.transaction() as transaction:
            return transaction.delete(kind, item_id)

    def get_generation(self) -> int:
        row = self.get(StateKind.PUBLICATION_GENERATION, "current")
        return _generation_value(row)

    @contextmanager
    def transaction(self) -> Iterator[StateTransaction]:
        self._ensure_outside_transaction()
        if self.read_only:
            raise StateDBError("state database is read-only")
        with self.access():
            connection = self._connect_unlocked()
            try:
                self.begin_write(connection)
                self._active.in_transaction = True
                transaction = StateTransaction(connection)
                yield transaction
                transaction.finish()
                connection.commit()
            except sqlite3.DatabaseError as error:
                _rollback(connection)
                raise _database_failure("state database transaction failed", error) from error
            except BaseException:
                _rollback(connection)
                raise
            finally:
                self._active.in_transaction = False
                self.close_managed_write(connection)

    def integrity_check(self) -> None:
        with self._connection_for_call() as connection:
            try:
                result = fetchone(connection.execute("PRAGMA integrity_check"))
            except sqlite3.DatabaseError as error:
                raise _database_failure("state database integrity check failed", error) from error
        if result is None or row_text(result, 0) != "ok":
            raise StateDBError("state database integrity check failed")

    def open_connection(self, *, read_only: bool = False) -> sqlite3.Connection:
        """Open a configured connection for a persistent typed-store caller."""

        with self.access():
            return self._open_connection_unlocked(read_only=read_only)

    def _open_connection_unlocked(self, *, read_only: bool = False) -> sqlite3.Connection:

        if self.path.is_symlink():
            raise StateDBError("state database must not be a symlink")
        if read_only:
            if not self.path.is_file():
                raise StateDBError("state database does not exist")
            mode = "ro"
        else:
            if self.read_only:
                raise StateDBError("state database is read-only")
            mode = "rw"
        connection: sqlite3.Connection | None = None
        try:
            uri = f"file:{quote(self.path.as_posix(), safe='/')}?mode={mode}"
            timeout_ms = self._read_timeout_ms if self.read_only else _BUSY_TIMEOUT_MS
            connection = _guarded_connect(uri, self, timeout_ms=timeout_ms)
            connection.row_factory = sqlite3.Row
            connection.execute(f"PRAGMA busy_timeout = {timeout_ms}")
            connection.execute("PRAGMA synchronous = EXTRA")
            connection.execute("PRAGMA foreign_keys = ON")
            journal_row = fetchone(connection.execute("PRAGMA journal_mode"))
            if journal_row is None or row_text(journal_row, 0).lower() != "delete":
                raise StateDBError("state database journal mode is unsupported")
            return connection
        except (OSError, sqlite3.DatabaseError) as error:
            if connection is not None:
                connection.close()
            raise _database_failure("state database is unavailable", error) from error
        except BaseException:
            if connection is not None:
                connection.close()
            raise


def _validate_kind(kind: StateKind) -> None:
    if not isinstance(kind, StateKind):
        raise StateDBError("state kind is invalid")


def _validate_key(kind: StateKind, item_id: str) -> None:
    _validate_kind(kind)
    if not isinstance(item_id, str) or not item_id:
        raise StateDBError("state identity is invalid")


def _is_publication_input(kind: StateKind) -> bool:
    return kind in {
        StateKind.ATTEMPT,
        StateKind.QUARANTINE,
        StateKind.READY_PUBLICATION,
        StateKind.READY_CLOSURE,
        StateKind.CLOCK,
        StateKind.PUBLICATION_CONTRACT,
        StateKind.PUBLICATION_V2_FRONTIER,
        StateKind.ORDERED_FULL_REPLAY,
    }


def _generation_value(row: dict[str, object] | None) -> int:
    if row is None:
        return 0
    value = row.get("value")
    if type(value) is not int or not 0 <= value <= 2**63 - 1:
        raise StateDBError("publication generation is invalid")
    return value


def encode_state_payload(payload: dict[str, object]) -> str:
    """Serialize a JSON state object into canonical UTF-8 text."""

    if not isinstance(payload, dict) or any(not isinstance(key, str) for key in payload):
        raise StateDBError("state payload must be an object with string keys")
    try:
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
        encoded.encode("utf-8")
        return encoded
    except (TypeError, ValueError) as error:
        raise StateDBError("state payload is not canonical JSON") from error


def decode_state_payload(payload: str) -> dict[str, object]:
    """Parse canonical JSON state text while rejecting duplicate keys."""

    try:
        value = cast(object, json.loads(payload, object_pairs_hook=_unique_keys))
    except (json.JSONDecodeError, TypeError, ValueError) as error:
        raise StateDBError("state payload is malformed") from error
    if not isinstance(value, dict) or any(not isinstance(key, str) for key in cast(dict[object, object], value)):
        raise StateDBError("state payload is not an object")
    return cast(dict[str, object], value)


def _unique_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    document: dict[str, object] = {}
    for key, value in pairs:
        if key in document:
            raise ValueError("duplicate state payload key")
        document[key] = value
    return document


def _ensure_directory(path: Path) -> None:
    missing: list[Path] = []
    current = Path(path.anchor)
    for component in path.parts[1:]:
        current /= component
        try:
            mode = current.lstat().st_mode
        except FileNotFoundError:
            missing.append(current)
            continue
        if stat.S_ISLNK(mode) or not stat.S_ISDIR(mode):
            raise StateDBError("state database directory must be a regular directory")
    for directory in missing:
        with suppress(FileExistsError):
            directory.mkdir(mode=0o750)
        _require_directory(directory)
        _sync_directory(directory.parent)


def _require_directory(path: Path) -> None:
    try:
        mode = path.lstat().st_mode
    except OSError as error:
        raise StateDBError("state database directory is unavailable") from error
    if stat.S_ISLNK(mode) or not stat.S_ISDIR(mode):
        raise StateDBError("state database directory must be a regular directory")


def _sync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _rollback(connection: sqlite3.Connection) -> None:
    with suppress(sqlite3.DatabaseError):
        connection.rollback()

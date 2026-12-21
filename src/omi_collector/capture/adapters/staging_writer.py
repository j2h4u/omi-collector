"""Single-threaded target adapter for one streaming staging attempt.

``AttemptWriter`` owns a worker thread, but intentionally knows nothing about
the on-disk staging protocol.  This module is the narrow synchronous target
between the two: it acquires one device lease and then keeps the
``StagingStore`` and its typed SQL attempt behind methods called only by
that worker thread.

Construction is side-effect free.  The lease, partial attempt, and any
durability work are created by :meth:`prepare` (or :meth:`prepare_leg`) on the
owning thread.  The adapter does not introduce another persistence format or
copy the staging validation rules.
"""

from __future__ import annotations

import sys
from contextlib import AbstractContextManager
from threading import get_ident
from typing import Protocol

from ..domain.ring_protocol import RECORD_SIZE, DoneNotification, ReadBeginNotification
from .attempts import DurableSqliteSeal, SqliteStagedAttempt
from .ready_bundles import ReadyOutcome
from .staging_contract import AttemptDescriptor, DurablePrefix
from .staging_filesystem import DeviceLock


class _WakeableDrain(Protocol):
    def wake(self) -> None: ...


class _StagingWriterStore(Protocol):
    @property
    def public_drain(self) -> _WakeableDrain: ...
    def device_lock(self, *, operation: str) -> AbstractContextManager[DeviceLock]: ...
    def resume_streaming_attempt(self, lease: DeviceLock) -> SqliteStagedAttempt | None: ...
    def prepare_streaming_attempt(self, start_sequence: int, packet_count: int) -> SqliteStagedAttempt: ...
    def publication_input_changed(self) -> bool: ...
    def publish_ready(self, held_lease: DeviceLock | None = None) -> ReadyOutcome: ...
    def quarantine_attempt_source(self, attempt_id: str) -> str: ...
    def terminalize_prefix_attempt_held(self, attempt_id: str, lease: DeviceLock) -> None: ...


class StagingWriterError(RuntimeError):
    """Base error for an incorrectly used staging writer target."""


class ThreadAffinityError(StagingWriterError):
    """A target operation was called from a thread other than its owner."""


class StagingWriterStateError(StagingWriterError):
    """A target operation does not fit the adapter's lifecycle."""


class StagingWriter:
    """Own one streaming attempt and its device lease on one thread.

    The constructor only stores immutable transfer intent and the supplied
    ``StagingStore``.  It does not create directories, locks, or partial
    attempts.  ``prepare`` first resumes the unique streaming partial, if one
    exists, and otherwise creates a fresh streaming attempt.
    """

    def __init__(
        self,
        store: _StagingWriterStore,
        start_sequence: int,
        packet_count: int,
    ) -> None:
        self._store = store
        self._start_sequence = start_sequence
        self._packet_count = packet_count
        self._lease_context: AbstractContextManager[DeviceLock] | None = None
        self._lease: DeviceLock | None = None
        self._attempt: SqliteStagedAttempt | None = None
        self._owner_thread: int | None = None
        self._prepared = False
        self._read_started = False
        self._sealed = False
        self._prefix_published = False
        self._closed = False
        self._active_start = start_sequence
        self._active_count = packet_count
        self._received_bytes = 0

    def prepare(self) -> AttemptDescriptor:
        """Acquire the lease and prepare or resume the streaming attempt."""
        self._enter("prepare")
        if self._closed:
            raise StagingWriterStateError("staging writer is closed")
        if self._prepared:
            assert self._attempt is not None
            return self._attempt.descriptor

        context = self._store.device_lock(operation="capture_batch")
        lease: DeviceLock | None = None
        try:
            lease = context.__enter__()
            attempt = self._store.resume_streaming_attempt(lease)
            if attempt is None:
                attempt = self._store.prepare_streaming_attempt(self._start_sequence, self._packet_count)
        except BaseException:
            if lease is not None:
                context.__exit__(*sys.exc_info())
            raise
        self._lease_context = context
        self._lease = lease
        self._attempt = attempt
        self._prepared = True
        self._active_start = attempt.descriptor.start_sequence
        self._active_count = attempt.descriptor.packet_count
        return attempt.descriptor

    @property
    def attempt_id(self) -> str:
        """Return the prepared attempt identity for source quarantine."""
        self._require_prepared()
        assert self._attempt is not None
        return self._attempt.attempt_id

    @property
    def durable_prefix(self) -> DurablePrefix:
        """Return the authenticated prefix exposed while preparing the target."""
        self._require_prepared()
        assert self._attempt is not None
        return self._attempt.durable_prefix

    def prepare_leg(self, start_sequence: int, record_count: int) -> DurablePrefix:
        """Prepare an initial or in-process recovery range before READ."""
        self._enter("prepare_leg")
        if not self._prepared:
            self.prepare()
        self._require_prepared()
        self._validate_leg(start_sequence, record_count)
        assert self._attempt is not None
        prefix = self._attempt.prepare_leg(start_sequence, record_count)
        self._active_start = start_sequence
        self._active_count = record_count
        self._read_started = False
        self._received_bytes = 0
        return prefix

    def begin_recovery(self, start_sequence: int, packet_count: int) -> DurablePrefix:
        """Persist recovery intent before accepting a recovery READ."""
        self._enter("begin_recovery")
        self._require_prepared()
        self._validate_leg(start_sequence, packet_count)
        assert self._attempt is not None
        prefix = self._attempt.begin_recovery(start_sequence, packet_count)
        self._active_start = start_sequence
        self._active_count = packet_count
        self._read_started = False
        self._received_bytes = 0
        return prefix

    def read_begin(self, notice: ReadBeginNotification) -> None:
        """Persist READ_BEGIN using the notification's existing typed fields."""
        self._enter("read_begin")
        self._require_ready_for_read()
        if not isinstance(notice, ReadBeginNotification):
            raise TypeError("notice must be a ReadBeginNotification")
        assert self._attempt is not None
        self._require_lease()
        notice_range = (notice.transfer_start_sequence, notice.packet_count)
        descriptor = self._attempt.descriptor
        if self._read_started and notice_range == (
            descriptor.read_begin_start,
            descriptor.read_begin_count,
        ):
            self._attempt.record_read_begin(notice)
            return
        if (notice.transfer_start_sequence, notice.packet_count) != (
            self._active_start,
            self._active_count,
        ):
            raise StagingWriterStateError("READ_BEGIN does not match the prepared leg")
        self._attempt.record_read_begin(notice)
        self._read_started = True

    def append_chunk(self, offset: int, chunk: memoryview, tail: bytes = b"") -> None:
        """Map an arena-relative byte offset to the exact ring sequence."""
        self._enter("append_chunk")
        self._require_ready_for_data()
        if isinstance(offset, bool) or not isinstance(offset, int):
            raise TypeError("offset must be an integer")
        if offset < 0 or offset % RECORD_SIZE:
            raise ValueError(f"offset must be a non-negative multiple of {RECORD_SIZE}")
        if not isinstance(chunk, memoryview):
            raise TypeError("chunk must be a memoryview")
        if not chunk.c_contiguous:
            raise ValueError("chunk must be C-contiguous")
        byte_count = chunk.nbytes
        if byte_count % RECORD_SIZE:
            raise ValueError(f"chunk must be a multiple of {RECORD_SIZE} bytes")
        if not isinstance(tail, bytes) or len(tail) >= RECORD_SIZE:
            raise ValueError(f"tail must be bytes shorter than {RECORD_SIZE} bytes")
        if byte_count == 0 and not tail:
            raise ValueError("drain must contain records or a partial tail")
        if offset + byte_count > self._active_count * RECORD_SIZE:
            raise ValueError("chunk exceeds the prepared READ leg")
        if offset + byte_count + len(tail) > self._active_count * RECORD_SIZE:
            raise ValueError("tail exceeds the prepared READ leg")
        assert self._attempt is not None
        self._require_lease()
        sequence = self._active_start + offset // RECORD_SIZE
        self._attempt.accept_chunk(sequence, chunk, tail)
        self._received_bytes = offset + byte_count + len(tail)

    def checkpoint(self) -> DurablePrefix:
        """Checkpoint through the existing staging API."""
        self._enter("checkpoint")
        self._require_ready_for_data()
        assert self._attempt is not None
        self._require_lease()
        return self._attempt.checkpoint()

    def interrupt(self) -> DurablePrefix:
        """Persist interruption after the writer has drained its exact frontier."""
        self._enter("interrupt")
        self._require_ready_for_data()
        assert self._attempt is not None
        self._require_lease()
        self._attempt.interrupt()
        self._store.public_drain.wake()
        self._read_started = False
        return self._attempt.durable_prefix

    def quarantine_unconfirmed(self) -> DurablePrefix:
        """Close the attempt into durable custody without assigning provisional positions."""
        self._enter("quarantine_unconfirmed")
        self._require_ready_for_read()
        assert self._attempt is not None
        self._require_lease()
        result = self._attempt.quarantine_unconfirmed()
        self._store.public_drain.wake()
        self._sealed = True
        self._store.publication_input_changed()
        return result

    def finish_read(self, done_notice: DoneNotification) -> bool:
        """Record the actual terminal notice after all received bytes are durable."""
        self._enter("finish_read")
        self._require_ready_for_data()
        if not isinstance(done_notice, DoneNotification):
            raise TypeError("done_notice must be a DoneNotification")
        assert self._attempt is not None
        self._require_lease()
        complete = self._attempt.finish_read(done_notice, self._received_bytes)
        self._store.public_drain.wake()
        if not complete:
            self._sealed = True
            self._store.publication_input_changed()
        return complete

    def seal(self, done_notice: DoneNotification) -> DurableSqliteSeal:
        """Validate and publish through the existing staging API."""
        self._enter("seal")
        self._require_ready_for_read()
        if not isinstance(done_notice, DoneNotification):
            raise TypeError("done_notice must be a DoneNotification")
        if self._sealed:
            raise StagingWriterStateError("staging writer is already sealed")
        assert self._attempt is not None
        self._require_lease()
        result = self._attempt.seal(done_notice)
        self._sealed = True
        self._store.publication_input_changed()
        return result

    def publish_ready(self) -> ReadyOutcome:
        """Project sealed capture using this writer's already-held device lease."""
        self._enter("publish_ready")
        self._require_prepared()
        self._require_lease()
        assert self._lease is not None
        return self._store.publish_ready(self._lease)

    def publish_prefix(self) -> DurableSqliteSeal | None:
        """Publish the checkpoint-authenticated prefix through staging."""
        self._enter("publish_prefix")
        self._require_ready_for_read()
        assert self._attempt is not None
        self._require_lease()
        prefix = self._attempt.durable_prefix
        result = self._attempt.publish_prefix()
        if prefix.has_unconfirmed:
            self._attempt.quarantine_unconfirmed()
            self._sealed = True
            self._store.publication_input_changed()
            return result if result.record_count else None
        if result.record_count == 0:
            self._store.quarantine_attempt_source(self._attempt.attempt_id)
            self._sealed = True
            return None
        self._prefix_published = True
        self._sealed = True
        self._store.publication_input_changed()
        return result

    def close(self) -> None:
        """Durably close the attempt, then release its device lease."""
        self._enter("close")
        if self._closed:
            return
        error: BaseException | None = None
        try:
            if self._attempt is not None:
                self._require_lease()
                self._attempt.close(durable=True)
                if self._prefix_published:
                    assert self._lease is not None
                    self._store.terminalize_prefix_attempt_held(self._attempt.attempt_id, self._lease)
        except BaseException as caught:  # noqa: BLE001 - release must run for every failure
            error = caught
        finally:
            context = self._lease_context
            self._lease_context = None
            self._lease = None
            self._closed = True
            if context is not None:
                try:
                    if error is None:
                        context.__exit__(None, None, None)
                    else:
                        context.__exit__(type(error), error, error.__traceback__)
                except BaseException as release_error:  # noqa: BLE001 - preserve the close failure
                    if error is None:
                        error = release_error
        if error is not None:
            raise error

    def _enter(self, operation: str) -> None:
        del operation
        current = get_ident()
        if self._owner_thread is None:
            self._owner_thread = current
        elif self._owner_thread != current:
            raise ThreadAffinityError("staging writer target is owned by another thread")

    def _require_prepared(self) -> None:
        if self._closed:
            raise StagingWriterStateError("staging writer is closed")
        if not self._prepared or self._attempt is None or self._lease is None:
            raise StagingWriterStateError("staging writer has not been prepared")

    def _require_ready_for_read(self) -> None:
        self._require_prepared()
        if self._sealed:
            raise StagingWriterStateError("staging writer is sealed")

    def _require_ready_for_data(self) -> None:
        self._require_ready_for_read()
        if not self._read_started:
            raise StagingWriterStateError("READ_BEGIN has not been recorded")

    def _require_lease(self) -> None:
        if self._lease is None:
            raise StagingWriterStateError("staging writer has no active device lease")
        self._lease.require_active()

    def _validate_leg(self, start_sequence: int, packet_count: int) -> None:
        if isinstance(start_sequence, bool) or not isinstance(start_sequence, int) or start_sequence < 0:
            raise ValueError("start_sequence must be a non-negative integer")
        if isinstance(packet_count, bool) or not isinstance(packet_count, int) or packet_count <= 0:
            raise ValueError("packet_count must be a positive integer")

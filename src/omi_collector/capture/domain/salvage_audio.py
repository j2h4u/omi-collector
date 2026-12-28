"""Extract complete Opus packets from an observed, possibly interrupted READ."""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from dataclasses import dataclass

from .opus_duration import inspect_mono_20ms_record
from .physical_recovery import RECORD_SIZE, inspect_partial_seam

_TIMESTAMP_BYTES = 4


@dataclass(frozen=True, slots=True)
class SalvageRecord:
    start: int
    end: int
    decoded_prefix_end: int
    timestamp: int | None
    packets: tuple[bytes, ...]
    boundary_before: bool
    incomplete: bool
    invalid: bool


def iter_salvage_records(chunks: Iterable[bytes]) -> Iterator[SalvageRecord]:
    """Read physical records in transfer order, retaining only complete valid packets."""
    buffer = bytearray()
    offset = 0
    previous_overflow: int | None = None
    boundary = False
    for chunk in chunks:
        if not isinstance(chunk, bytes):
            raise ValueError("salvage READ contains non-bytes")
        cursor = 0
        while cursor < len(chunk):
            end = min(len(chunk), cursor + RECORD_SIZE - len(buffer))
            buffer.extend(chunk[cursor:end])
            cursor = end
            if len(buffer) == RECORD_SIZE:
                record, previous_overflow = _salvage_record(bytes(buffer), offset, previous_overflow, boundary)
                buffer.clear()
                yield record
                boundary = record.incomplete or record.invalid
                offset += RECORD_SIZE
    if buffer:
        record, _ = _salvage_record(bytes(buffer), offset, previous_overflow, boundary)
        yield record


def _salvage_record(
    raw: bytes, start: int, previous_overflow: int | None, boundary: bool
) -> tuple[SalvageRecord, int | None]:
    if len(raw) <= _TIMESTAMP_BYTES:
        return SalvageRecord(start, start + len(raw), start, None, (), boundary, True, False), None
    mismatch = previous_overflow is not None and previous_overflow != raw[_TIMESTAMP_BYTES]
    if len(raw) == RECORD_SIZE:
        try:
            layout = inspect_mono_20ms_record(raw)
        except ValueError:
            pass
        else:
            record = SalvageRecord(
                start,
                start + len(raw),
                start + len(raw),
                int.from_bytes(raw[:_TIMESTAMP_BYTES], "big"),
                layout.packets,
                boundary or mismatch,
                False,
                False,
            )
            return record, layout.overflow_size
    prefix = inspect_partial_seam(raw, None)
    packets = tuple(raw[item.offset : item.offset + item.length] for item in prefix.packets)
    record = SalvageRecord(
        start,
        start + len(raw),
        start + prefix.consumed_prefix_len,
        int.from_bytes(raw[:_TIMESTAMP_BYTES], "big"),
        packets,
        boundary or mismatch,
        len(raw) < RECORD_SIZE,
        prefix.invalid_offset is not None,
    )
    return record, None

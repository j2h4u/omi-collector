from __future__ import annotations

from omi_collector.capture.domain.salvage_audio import iter_salvage_records


def _record(timestamp: int, packet: bytes) -> bytes:
    return timestamp.to_bytes(4, "big") + bytes((len(packet),)) + packet + bytes(439 - len(packet))


def test_salvage_stream_keeps_full_records_and_one_complete_packet_in_tail() -> None:
    first = _record(10, b"\x08\x01")
    tail = _record(11, b"\x08\x02")[:7]
    data = first + tail
    records = tuple(iter_salvage_records((data[:3], data[3:445], data[445:])))
    assert [(item.start, item.end, item.timestamp, item.packets) for item in records] == [
        (0, 444, 10, (b"\x08\x01",)),
        (444, 451, 11, (b"\x08\x02",)),
    ]
    assert records[1].incomplete
    assert not records[1].invalid
    assert records[1].decoded_prefix_end == 451


def test_salvage_keeps_valid_prefix_before_corruption_and_next_record() -> None:
    broken = bytearray(_record(10, b"\x08\x01"))
    broken[7] = 161
    following = _record(11, b"\x08\x02")
    first, second = tuple(iter_salvage_records((bytes(broken) + following,)))
    assert first.packets == (b"\x08\x01",) and first.invalid
    assert first.decoded_prefix_end == 7
    assert second.packets == (b"\x08\x02",) and second.boundary_before


def test_salvage_short_header_keeps_bytes_without_fabricating_packet_or_time() -> None:
    (record,) = tuple(iter_salvage_records((b"\x01\x02\x03",)))
    assert (record.start, record.end, record.timestamp, record.packets) == (0, 3, None, ())
    assert record.decoded_prefix_end == 0
    assert record.incomplete and not record.invalid

"""Linux raw HCI socket ABI constants, native bind wrapper, and event filter."""

from __future__ import annotations

import ctypes
import errno
import os
import re
import socket
import struct
from collections.abc import Callable
from typing import Protocol

AF_BLUETOOTH = getattr(socket, "AF_BLUETOOTH", 31)
BTPROTO_HCI = getattr(socket, "BTPROTO_HCI", 1)
HCI_CHANNEL_RAW = 0
HCI_SOL = 0
HCI_FILTER_OPTION = 2

_HCI_EVENT_MASK_WORD_BITS = 32
_HCI_DEVICE_LIMIT = 0xFFFF
_UNSIGNED_SHORT_MAX = 0xFFFF
_HCI_ADAPTER_PATTERN = re.compile(r"hci[0-9]+")
_HCI_EVENT_PACKET = 0x04
_HCI_FILTER_OPCODE = 0
_HCI_EVENT_DISCONNECTION_COMPLETE = 0x05
_HCI_EVENT_COMMAND_COMPLETE = 0x0E
_HCI_EVENT_LE_META = 0x3E


class HciSocket(Protocol):
    """Minimal nonblocking raw HCI socket interface used by link observability."""

    def fileno(self) -> int: ...

    def setblocking(self, flag: bool) -> object: ...

    def recv(self, size: int) -> bytes: ...

    def send(self, payload: bytes) -> int: ...

    def setsockopt(self, level: int, option: int, value: bytes) -> object: ...

    def close(self) -> object: ...


SocketFactory = Callable[[int, int, int], HciSocket]
HciBinder = Callable[[int, int, int, int], None]


class _SockaddrHci(ctypes.Structure):
    """Linux ``struct sockaddr_hci`` (family, device, channel)."""

    _fields_ = [
        ("family", ctypes.c_ushort),
        ("dev", ctypes.c_ushort),
        ("channel", ctypes.c_ushort),
    ]


def native_hci_bind(file_descriptor: int, family: int, dev: int, channel: int) -> None:
    """Bind an HCI socket through libc, bypassing Python's missing AF support."""
    if os.name != "posix" or not hasattr(os, "uname") or os.uname().sysname != "Linux":
        raise OSError(errno.ENOTSUP, "native HCI bind requires Linux")
    if not 0 <= family <= _UNSIGNED_SHORT_MAX:
        raise ValueError(f"family must fit unsigned short: {family}")
    if not 0 <= dev < _HCI_DEVICE_LIMIT:
        raise ValueError(f"dev must be in [0, {_HCI_DEVICE_LIMIT}): {dev}")
    if not 0 <= channel <= _UNSIGNED_SHORT_MAX:
        raise ValueError(f"channel must fit unsigned short: {channel}")
    address = _SockaddrHci(family, dev, channel)
    libc = ctypes.CDLL(None, use_errno=True)
    bind = libc.bind
    bind.argtypes = [ctypes.c_int, ctypes.c_void_p, ctypes.c_uint]
    bind.restype = ctypes.c_int
    if bind(file_descriptor, ctypes.byref(address), ctypes.sizeof(address)) == 0:
        return
    error_number = ctypes.get_errno() or errno.EIO
    raise OSError(error_number, os.strerror(error_number))


def hci_adapter_index(adapter: str) -> int:
    """Parse an ``hci<decimal>`` adapter name into its validated kernel device index."""
    if _HCI_ADAPTER_PATTERN.fullmatch(adapter) is None:
        raise ValueError("adapter must match hci<decimal>")
    index = int(adapter[3:])
    if index >= _HCI_DEVICE_LIMIT:
        raise ValueError(f"adapter device must be in [0, {_HCI_DEVICE_LIMIT})")
    return index


def hci_filter_bytes() -> bytes:
    """Build the Linux ``struct hci_filter`` ABI for event-only telemetry."""
    event_mask_low = (1 << _HCI_EVENT_DISCONNECTION_COMPLETE) | (1 << _HCI_EVENT_COMMAND_COMPLETE)
    le_meta_bit = _HCI_EVENT_LE_META - _HCI_EVENT_MASK_WORD_BITS
    event_mask_high = 1 << le_meta_bit
    type_mask = 1 << _HCI_EVENT_PACKET
    return struct.pack("<IIIH2x", type_mask, event_mask_low, event_mask_high, _HCI_FILTER_OPCODE)

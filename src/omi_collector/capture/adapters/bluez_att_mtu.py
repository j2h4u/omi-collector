"""BlueZ D-Bus ATT MTU probing seam and pure reply decoder."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Sequence
from typing import Protocol, cast

from dbus_fast import Message, MessageType, Variant

from .debug_logging import debug_event

_MIN_ATT_MTU = 23
_MAX_ATT_MTU = 517
_MAX_DBUS_ERROR_NAME_CHARS = 128


class BlueZBus(Protocol):
    async def call(self, message: Message) -> object:
        """Send one low-level D-Bus message and return its reply."""


def att_mtu_query_seam(
    client: object, characteristic: object, logger: logging.Logger | None
) -> tuple[BlueZBus, str] | None:
    try:
        backend = cast(object | None, getattr(cast(object, client), "_backend", None))
        bus = cast(BlueZBus | None, getattr(backend, "_bus", None))
        obj = cast(object | None, getattr(cast(object, characteristic), "obj", None))
        if bus is None:
            raise LookupError("BlueZ D-Bus bus is unavailable")
        if isinstance(obj, (str, bytes, bytearray)) or not isinstance(obj, Sequence) or not obj:
            raise TypeError("BlueZ characteristic object is malformed")
        path = cast(Sequence[object], obj)[0]
        if not isinstance(path, str) or not path:
            raise TypeError("BlueZ characteristic object path is malformed")
    except Exception:  # noqa: BLE001 - a diagnostic seam must never affect collection
        att_mtu_query_failure("missing_private_seam", logger)
        return None
    return bus, path


def att_mtu_query_failure(reason: str, logger: logging.Logger | None, *, error_name: str | None = None) -> None:
    if error_name is None:
        debug_event("ble_gatt_att_mtu_query_failed", logger=logger, reason=reason)
    else:
        debug_event("ble_gatt_att_mtu_query_failed", logger=logger, reason=reason, error_name=error_name)


def sanitized_dbus_error_name(reply: object) -> str:
    error_name = getattr(reply, "error_name", None)
    if not isinstance(error_name, str) or not error_name or len(error_name) > _MAX_DBUS_ERROR_NAME_CHARS:
        return "<invalid>"
    if any(not (character.isalnum() or character in "._") for character in error_name):
        return "<invalid>"
    return error_name


def decode_bluez_att_mtu_reply(reply: object, logger: logging.Logger | None) -> int | None:
    mtu_result: int | None = None
    reply_type = getattr(reply, "message_type", None)
    if reply_type == MessageType.ERROR:
        att_mtu_query_failure("dbus_error_reply", logger, error_name=sanitized_dbus_error_name(reply))
    elif reply_type != MessageType.METHOD_RETURN:
        att_mtu_query_failure("malformed_reply_type", logger)
    elif getattr(reply, "signature", None) != "v":
        att_mtu_query_failure("malformed_reply_signature", logger)
    else:
        body = getattr(reply, "body", None)
        if not isinstance(body, list) or len(cast(list[object], body)) != 1 or not isinstance(body[0], Variant):
            att_mtu_query_failure("malformed_reply_body", logger)
        else:
            value = body[0]
            if value.signature != "q":
                att_mtu_query_failure("malformed_mtu_variant", logger)
            else:
                mtu = cast(object, value.value)
                if isinstance(mtu, int) and not isinstance(mtu, bool) and _MIN_ATT_MTU <= mtu <= _MAX_ATT_MTU:
                    mtu_result = mtu
                else:
                    att_mtu_query_failure("invalid_mtu_value", logger)
    return mtu_result


async def read_bluez_att_mtu(
    client: object,
    characteristic: object,
    logger: logging.Logger | None,
    *,
    timeout_seconds: float,
) -> int | None:
    """Passively read the negotiated ATT MTU from BlueZ's live D-Bus property."""
    seam = att_mtu_query_seam(client, characteristic, logger)
    if seam is None:
        return None
    bus, path = seam

    try:
        async with asyncio.timeout(timeout_seconds):
            reply = await bus.call(
                Message(
                    destination="org.bluez",
                    path=path,
                    interface="org.freedesktop.DBus.Properties",
                    member="Get",
                    signature="ss",
                    body=["org.bluez.GattCharacteristic1", "MTU"],
                )
            )
    except asyncio.CancelledError:
        raise
    except TimeoutError:
        att_mtu_query_failure("timeout", logger)
        return None
    except Exception:  # noqa: BLE001 - telemetry must not affect collection
        att_mtu_query_failure("call_failed", logger)
        return None
    return decode_bluez_att_mtu_reply(reply, logger)

"""Pure HCI wire event decoding and immutable BLE link telemetry records."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

LE_READ_PHY_OPCODE = 0x2030
READ_RSSI_OPCODE = 0x1405

_HCI_HEADER_BYTES = 3
_LEGACY_CONNECTION_BYTES = 18
_ENHANCED_CONNECTION_BYTES = 30
_CONNECTION_UPDATE_BYTES = 9
_REMOTE_CONNECTION_PARAMETER_REQUEST_BYTES = 10
_DATA_LENGTH_CHANGE_BYTES = 10
_PHY_UPDATE_BYTES = 5
_DISCONNECT_BYTES = 4
_COMMAND_COMPLETE_HEADER_BYTES = 4
_READ_PHY_PARAMS_BYTES = 5
_READ_RSSI_PARAMS_BYTES = 4
_HCI_EVENT_PACKET = 0x04
_HCI_EVENT_LE_META = 0x3E
_HCI_EVENT_DISCONNECTION_COMPLETE = 0x05
_HCI_EVENT_COMMAND_COMPLETE = 0x0E
_LE_CONNECTION_COMPLETE = 0x01
_LE_ENHANCED_CONNECTION_COMPLETE = 0x0A
_LE_CONNECTION_UPDATE_COMPLETE = 0x03
_LE_REMOTE_CONNECTION_PARAMETER_REQUEST = 0x06
_LE_DATA_LENGTH_CHANGE = 0x07
_LE_PHY_UPDATE_COMPLETE = 0x0C
_RSSI_UNAVAILABLE = 127
_PHY_1M = 0x01
_PHY_2M = 0x02
_PHY_CODED = 0x03
_ROLE_CENTRAL = 0x00
_ROLE_PERIPHERAL = 0x01
_PEER_ADDRESS_PUBLIC = 0x00
_PEER_ADDRESS_RANDOM = 0x01
_PEER_ADDRESS_PUBLIC_IDENTITY = 0x02
_PEER_ADDRESS_RANDOM_IDENTITY = 0x03
_INTERVAL_UNIT_MS = 1.25
_SUPERVISION_TIMEOUT_UNIT_MS = 10.0


@dataclass(frozen=True, slots=True)
class PhyTransition:
    """One observed controller-reported PHY transition."""

    tx_phy: str | None
    rx_phy: str | None

    def as_dict(self) -> dict[str, object]:
        return {"tx_phy": self.tx_phy, "rx_phy": self.rx_phy}


@dataclass(frozen=True, slots=True)
class PhyOutcome:
    """Status and effective values from one PHY operation."""

    status_hex: str
    status_name: str
    effective_phy: PhyTransition | None

    def as_dict(self) -> dict[str, object]:
        return {
            "status_hex": self.status_hex,
            "status_name": self.status_name,
            "effective_phy": self.effective_phy.as_dict() if self.effective_phy is not None else None,
        }


@dataclass(frozen=True, slots=True)
class DataLengthTransition:
    """One effective LE Data Length Change negotiation result."""

    max_tx_octets: int
    max_tx_time: int
    max_rx_octets: int
    max_rx_time: int

    def as_dict(self) -> dict[str, object]:
        return {
            "max_tx_octets": self.max_tx_octets,
            "max_tx_time": self.max_tx_time,
            "max_rx_octets": self.max_rx_octets,
            "max_rx_time": self.max_rx_time,
        }


@dataclass(frozen=True, slots=True)
class ConnectionParameters:
    """Effective BLE connection parameters in human-readable units."""

    interval_ms: float
    latency: int
    supervision_timeout_ms: float

    def as_dict(self) -> dict[str, object]:
        return {
            "interval_ms": round(self.interval_ms, 3),
            "latency": self.latency,
            "supervision_timeout_ms": round(self.supervision_timeout_ms, 3),
        }


@dataclass(frozen=True, slots=True)
class ConnectionParameterRequest:
    """One controller-reported remote connection parameter request."""

    min_interval_ms: float
    max_interval_ms: float
    latency: int
    supervision_timeout_ms: float

    def as_dict(self) -> dict[str, object]:
        return {
            "min_interval_ms": round(self.min_interval_ms, 3),
            "max_interval_ms": round(self.max_interval_ms, 3),
            "latency": self.latency,
            "supervision_timeout_ms": round(self.supervision_timeout_ms, 3),
        }


@dataclass(frozen=True, slots=True)
class ConnectionParameterUpdate:
    """One controller-reported result of a connection parameter update."""

    status_hex: str
    status_name: str
    effective_parameters: ConnectionParameters | None

    def as_dict(self) -> dict[str, object]:
        return {
            "status_hex": self.status_hex,
            "status_name": self.status_name,
            "effective_parameters": self.effective_parameters.as_dict()
            if self.effective_parameters is not None
            else None,
        }


@dataclass(frozen=True, slots=True)
class BleLinkSessionRecord:
    """Terminal, bounded summary of one matched physical BLE connection."""

    address: str
    handle: int
    initial_connection_parameters: ConnectionParameters
    connection_parameter_requests: tuple[ConnectionParameterRequest, ...]
    connection_parameter_updates: tuple[ConnectionParameterUpdate, ...]
    final_connection_parameters: ConnectionParameters
    phy_policy: str
    tx_phy: str | None
    rx_phy: str | None
    phy_transitions: tuple[PhyTransition, ...]
    initial_phy_snapshot: PhyOutcome | None
    phy_update_outcomes: tuple[PhyOutcome, ...]
    data_length: DataLengthTransition | None
    data_length_transitions: tuple[DataLengthTransition, ...]
    role: str
    role_hex: str | None
    peer_address_type: str
    peer_address_type_hex: str | None
    duration_seconds: float
    disconnect_reason_hex: str | None
    disconnect_reason_name: str | None
    disconnect_class: str | None
    observer_status: str
    dropped_packets: int

    def as_dict(self) -> dict[str, object]:
        return {
            "event": "ble_link_session",
            "address": self.address,
            "handle": self.handle,
            "initial_connection_parameters": self.initial_connection_parameters.as_dict(),
            "connection_parameter_requests": tuple(item.as_dict() for item in self.connection_parameter_requests),
            "connection_parameter_updates": tuple(item.as_dict() for item in self.connection_parameter_updates),
            "final_connection_parameters": self.final_connection_parameters.as_dict(),
            "phy_policy": self.phy_policy,
            "tx_phy": self.tx_phy,
            "rx_phy": self.rx_phy,
            "phy_transitions": tuple(item.as_dict() for item in self.phy_transitions),
            "initial_phy_snapshot": self.initial_phy_snapshot.as_dict()
            if self.initial_phy_snapshot is not None
            else None,
            "phy_update_outcomes": tuple(item.as_dict() for item in self.phy_update_outcomes),
            "data_length": self.data_length.as_dict() if self.data_length is not None else None,
            "data_length_transitions": tuple(item.as_dict() for item in self.data_length_transitions),
            "role": self.role,
            "role_hex": self.role_hex,
            "peer_address_type": self.peer_address_type,
            "peer_address_type_hex": self.peer_address_type_hex,
            "duration_seconds": round(self.duration_seconds, 3),
            "disconnect_reason_hex": self.disconnect_reason_hex,
            "disconnect_reason_name": self.disconnect_reason_name,
            "disconnect_class": self.disconnect_class,
            "observer_status": self.observer_status,
            "dropped_packets": self.dropped_packets,
        }


@dataclass(frozen=True, slots=True)
class ConnectEvent:
    """Decoded LE Connection Complete or Enhanced Connection Complete event."""

    handle: int
    address: str
    role: int
    peer_address_type: int
    interval: int
    latency: int
    supervision_timeout: int


@dataclass(frozen=True, slots=True)
class PhyEvent:
    """Decoded LE PHY Update Complete event."""

    handle: int
    status: int
    tx_phy: int | None
    rx_phy: int | None


@dataclass(frozen=True, slots=True)
class DataLengthChangeEvent:
    """Decoded LE Data Length Change event."""

    handle: int
    max_tx_octets: int
    max_tx_time: int
    max_rx_octets: int
    max_rx_time: int


@dataclass(frozen=True, slots=True)
class ConnectionParameterUpdateEvent:
    """Decoded LE Connection Update Complete event."""

    handle: int
    status: int
    interval: int
    latency: int
    supervision_timeout: int


@dataclass(frozen=True, slots=True)
class ConnectionParameterRequestEvent:
    """Decoded LE Remote Connection Parameter Request event."""

    handle: int
    min_interval: int
    max_interval: int
    latency: int
    supervision_timeout: int


@dataclass(frozen=True, slots=True)
class CommandCompleteEvent:
    """Decoded HCI Command Complete event for LE Read PHY."""

    opcode: int
    status: int
    handle: int | None
    tx_phy: int | None
    rx_phy: int | None


@dataclass(frozen=True, slots=True)
class RssiEvent:
    """Decoded HCI Command Complete event for Read RSSI."""

    handle: int | None
    status: int
    rssi_dbm: int | None


@dataclass(frozen=True, slots=True)
class DisconnectEvent:
    """Decoded HCI Disconnection Complete event."""

    handle: int
    reason: int


@dataclass(frozen=True, slots=True)
class MalformedHciPacket:
    """Bounded metadata for a malformed or truncated HCI event frame."""

    packet_bytes: int
    detail: str


HciParsedEvent = (
    ConnectEvent
    | PhyEvent
    | ConnectionParameterUpdateEvent
    | ConnectionParameterRequestEvent
    | DataLengthChangeEvent
    | CommandCompleteEvent
    | RssiEvent
    | DisconnectEvent
    | MalformedHciPacket
)


def normalize_address(address: str) -> str:
    """Normalize colon-separated Bluetooth addresses for exact matching."""
    return address.strip().lower()


def _format_address(raw: bytes) -> str:
    return ":".join(f"{value:02x}" for value in raw[::-1])


def parse_hci_packet(packet: bytes | bytearray) -> HciParsedEvent | None:
    """Parse only the HCI event subset used by the link observer.

    Invalid or truncated frames return ``MalformedHciPacket``.  ACL, command,
    and every unrelated event packet are deliberately ignored with ``None``.
    """
    data = bytes(packet)
    if len(data) < _HCI_HEADER_BYTES - 1 or data[0] != _HCI_EVENT_PACKET:
        return None
    payload_length = data[2] if len(data) >= _HCI_HEADER_BYTES else -1
    if payload_length < 0 or len(data) < _HCI_HEADER_BYTES + payload_length:
        return MalformedHciPacket(len(data), "truncated_hci_event")
    event = data[1]
    payload = data[_HCI_HEADER_BYTES : _HCI_HEADER_BYTES + payload_length]
    if event == _HCI_EVENT_LE_META:
        return _parse_le_meta(payload, data)
    if event == _HCI_EVENT_DISCONNECTION_COMPLETE:
        return _parse_disconnect(payload, data)
    if event == _HCI_EVENT_COMMAND_COMPLETE:
        return _parse_command_complete(payload, data)
    return None


def _parse_le_meta(
    payload: bytes, packet: bytes
) -> (
    ConnectEvent
    | PhyEvent
    | ConnectionParameterUpdateEvent
    | ConnectionParameterRequestEvent
    | DataLengthChangeEvent
    | MalformedHciPacket
    | None
):
    if not payload:
        return MalformedHciPacket(len(packet), "empty_le_meta_event")
    subevent, body = payload[0], payload[1:]
    if subevent in (_LE_CONNECTION_COMPLETE, _LE_ENHANCED_CONNECTION_COMPLETE):
        return _parse_connection(body, packet, enhanced=subevent == _LE_ENHANCED_CONNECTION_COMPLETE)
    subevent_parsers: dict[
        int,
        Callable[
            [bytes, bytes],
            PhyEvent
            | ConnectionParameterUpdateEvent
            | ConnectionParameterRequestEvent
            | DataLengthChangeEvent
            | MalformedHciPacket,
        ],
    ] = {
        _LE_CONNECTION_UPDATE_COMPLETE: _parse_connection_update,
        _LE_REMOTE_CONNECTION_PARAMETER_REQUEST: _parse_connection_parameter_request,
        _LE_DATA_LENGTH_CHANGE: _parse_data_length_change,
        _LE_PHY_UPDATE_COMPLETE: _parse_phy_update,
    }
    parser = subevent_parsers.get(subevent)
    return parser(body, packet) if parser is not None else None


def _parse_data_length_change(body: bytes, packet: bytes) -> DataLengthChangeEvent | MalformedHciPacket:
    if len(body) != _DATA_LENGTH_CHANGE_BYTES:
        return MalformedHciPacket(len(packet), "malformed_data_length_change")
    return DataLengthChangeEvent(
        int.from_bytes(body[0:2], "little") & 0x0FFF,
        int.from_bytes(body[2:4], "little"),
        int.from_bytes(body[4:6], "little"),
        int.from_bytes(body[6:8], "little"),
        int.from_bytes(body[8:10], "little"),
    )


def _parse_phy_update(body: bytes, packet: bytes) -> PhyEvent | MalformedHciPacket:
    if len(body) < _PHY_UPDATE_BYTES:
        return MalformedHciPacket(len(packet), "truncated_phy_update_complete")
    status, handle = body[0], int.from_bytes(body[1:3], "little") & 0x0FFF
    return PhyEvent(handle, status, body[3], body[4]) if status == 0 else PhyEvent(handle, status, None, None)


def _parse_connection(body: bytes, packet: bytes, *, enhanced: bool) -> ConnectEvent | MalformedHciPacket | None:
    required = _ENHANCED_CONNECTION_BYTES if enhanced else _LEGACY_CONNECTION_BYTES
    if len(body) < required:
        detail = "truncated_enhanced_connection_complete" if enhanced else "truncated_legacy_connection_complete"
        return MalformedHciPacket(len(packet), detail)
    if body[0] != 0:
        return None
    base = 23 if enhanced else 11
    return ConnectEvent(
        handle=int.from_bytes(body[1:3], "little") & 0x0FFF,
        address=_format_address(body[5:11]),
        role=body[3],
        peer_address_type=body[4],
        interval=int.from_bytes(body[base : base + 2], "little"),
        latency=int.from_bytes(body[base + 2 : base + 4], "little"),
        supervision_timeout=int.from_bytes(body[base + 4 : base + 6], "little"),
    )


def _parse_connection_update(body: bytes, packet: bytes) -> ConnectionParameterUpdateEvent | MalformedHciPacket:
    if len(body) < _CONNECTION_UPDATE_BYTES:
        return MalformedHciPacket(len(packet), "truncated_connection_update_complete")
    return ConnectionParameterUpdateEvent(
        int.from_bytes(body[1:3], "little") & 0x0FFF,
        body[0],
        int.from_bytes(body[3:5], "little"),
        int.from_bytes(body[5:7], "little"),
        int.from_bytes(body[7:9], "little"),
    )


def _parse_connection_parameter_request(
    body: bytes, packet: bytes
) -> ConnectionParameterRequestEvent | MalformedHciPacket:
    if len(body) < _REMOTE_CONNECTION_PARAMETER_REQUEST_BYTES:
        return MalformedHciPacket(len(packet), "truncated_remote_connection_parameter_request")
    return ConnectionParameterRequestEvent(
        int.from_bytes(body[0:2], "little"),
        int.from_bytes(body[2:4], "little"),
        int.from_bytes(body[4:6], "little"),
        int.from_bytes(body[6:8], "little"),
        int.from_bytes(body[8:10], "little"),
    )


def _parse_disconnect(payload: bytes, packet: bytes) -> DisconnectEvent | MalformedHciPacket | None:
    if len(payload) < _DISCONNECT_BYTES:
        return MalformedHciPacket(len(packet), "truncated_disconnection_complete")
    return DisconnectEvent(int.from_bytes(payload[1:3], "little") & 0x0FFF, payload[3]) if payload[0] == 0 else None


def _parse_command_complete(
    payload: bytes, packet: bytes
) -> CommandCompleteEvent | RssiEvent | MalformedHciPacket | None:
    if len(payload) < _COMMAND_COMPLETE_HEADER_BYTES:
        return MalformedHciPacket(len(packet), "truncated_command_complete")
    opcode = int.from_bytes(payload[1:3], "little")
    if opcode not in {LE_READ_PHY_OPCODE, READ_RSSI_OPCODE}:
        return None
    params = payload[3:]
    if len(params) < 1:
        return MalformedHciPacket(len(packet), "truncated_command_complete_parameters")
    if opcode == READ_RSSI_OPCODE:
        return _parse_read_rssi_complete(params, packet)
    return _parse_read_phy_complete(params, packet)


def _parse_read_rssi_complete(params: bytes, packet: bytes) -> RssiEvent | MalformedHciPacket:
    if params[0] != 0:
        return RssiEvent(None, params[0], None)
    if len(params) != _READ_RSSI_PARAMS_BYTES:
        return MalformedHciPacket(len(packet), "malformed_read_rssi_complete")
    rssi_dbm = int.from_bytes(params[3:4], "little", signed=True)
    return RssiEvent(
        int.from_bytes(params[1:3], "little") & 0x0FFF,
        params[0],
        None if rssi_dbm == _RSSI_UNAVAILABLE else rssi_dbm,
    )


def _parse_read_phy_complete(params: bytes, packet: bytes) -> CommandCompleteEvent | MalformedHciPacket:
    if params[0] != 0:
        return CommandCompleteEvent(LE_READ_PHY_OPCODE, params[0], None, None, None)
    if len(params) != _READ_PHY_PARAMS_BYTES:
        return MalformedHciPacket(len(packet), "malformed_read_phy_complete")
    return CommandCompleteEvent(
        LE_READ_PHY_OPCODE, params[0], int.from_bytes(params[1:3], "little") & 0x0FFF, params[3], params[4]
    )


def phy_name(value: int) -> str | None:
    """Map an HCI PHY code to its human-readable name."""
    return {
        _PHY_1M: "1M",
        _PHY_2M: "2M",
        _PHY_CODED: "coded",
    }.get(value)


def _named_hci_value(value: int, names: dict[int, str]) -> tuple[str, str | None]:
    name = names.get(value)
    return (name, None) if name is not None else ("unknown", f"0x{value:02x}")


def role_name(value: int) -> tuple[str, str | None]:
    """Map an HCI connection role byte to its label and optional unknown hex."""
    return _named_hci_value(value, {_ROLE_CENTRAL: "central", _ROLE_PERIPHERAL: "peripheral"})


def peer_address_type_name(value: int) -> tuple[str, str | None]:
    """Map an HCI peer address type byte to its label and optional unknown hex."""
    return _named_hci_value(
        value,
        {
            _PEER_ADDRESS_PUBLIC: "public",
            _PEER_ADDRESS_RANDOM: "random",
            _PEER_ADDRESS_PUBLIC_IDENTITY: "public_identity",
            _PEER_ADDRESS_RANDOM_IDENTITY: "random_identity",
        },
    )


def connection_parameters(interval: int, latency: int, supervision_timeout: int) -> ConnectionParameters:
    """Convert raw HCI connection interval and supervision timeout units to milliseconds."""
    return ConnectionParameters(
        interval * _INTERVAL_UNIT_MS,
        latency,
        supervision_timeout * _SUPERVISION_TIMEOUT_UNIT_MS,
    )


def connection_parameter_request(
    min_interval: int, max_interval: int, latency: int, supervision_timeout: int
) -> ConnectionParameterRequest:
    """Convert raw HCI remote connection parameter request units to milliseconds."""
    return ConnectionParameterRequest(
        min_interval * _INTERVAL_UNIT_MS,
        max_interval * _INTERVAL_UNIT_MS,
        latency,
        supervision_timeout * _SUPERVISION_TIMEOUT_UNIT_MS,
    )


def hci_status_name(status: int) -> str:
    """Map common HCI controller status codes to stable snake-case names."""
    return {
        0x00: "success",
        0x01: "unknown_command",
        0x02: "unknown_connection_identifier",
        0x05: "authentication_failure",
        0x06: "pin_or_key_missing",
        0x07: "memory_capacity_exceeded",
        0x08: "connection_timeout",
        0x0C: "command_disallowed",
        0x0D: "connection_rejected_limited_resources",
        0x1A: "unsupported_remote_feature",
    }.get(status, "unknown")

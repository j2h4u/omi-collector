"""Read-only, best-effort BLE link telemetry from the Linux HCI event stream.

This module intentionally observes only HCI event packets.  It never opens an
ACL channel and never sees GATT or audio payloads.  Every failure is diagnostic
only: collection must remain usable when raw HCI access is unavailable.
"""

from __future__ import annotations

import asyncio
import logging
import os
import queue
import selectors
import socket
import threading
import time
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass
from typing import cast
from uuid import uuid4

from ...config import DEFAULT_CONFIG, BleConfig
from .debug_logging import debug_event, debug_exception
from .hci_link_protocol import (
    LE_READ_PHY_OPCODE,
    READ_RSSI_OPCODE,
    BleLinkSessionRecord,
    CommandCompleteEvent,
    ConnectEvent,
    ConnectionParameterRequest,
    ConnectionParameterRequestEvent,
    ConnectionParameters,
    ConnectionParameterUpdate,
    ConnectionParameterUpdateEvent,
    DataLengthChangeEvent,
    DataLengthTransition,
    DisconnectEvent,
    MalformedHciPacket,
    PhyEvent,
    PhyOutcome,
    PhyTransition,
    RssiEvent,
    connection_parameter_request,
    connection_parameters,
    hci_status_name,
    normalize_address,
    parse_hci_packet,
    peer_address_type_name,
    phy_name,
    role_name,
)
from .hci_socket import (
    AF_BLUETOOTH,
    BTPROTO_HCI,
    HCI_CHANNEL_RAW,
    HCI_FILTER_OPTION,
    HCI_SOL,
    HciBinder,
    HciSocket,
    SocketFactory,
    hci_adapter_index,
    hci_filter_bytes,
    native_hci_bind,
)

_DEBUG_LOGGER = logging.getLogger(DEFAULT_CONFIG.observability.debug_log.logger_name)
_WARNING_LOGGER = logging.getLogger("omi_collector.ble_link")
_HCI_COMMAND_PACKET = 0x01
_RSSI_POLL_SECONDS = 30.0

TerminalCallback = Callable[[dict[str, object]], object]


@dataclass(slots=True)
class _ActiveSession:
    handle: int
    interval: int
    latency: int
    supervision_timeout: int
    started: float
    initial_connection_parameters: ConnectionParameters
    role: int
    peer_address_type: int
    link_id: str = ""
    requests: list[ConnectionParameterRequest] | None = None
    updates: list[ConnectionParameterUpdate] | None = None
    tx_phy: str | None = None
    rx_phy: str | None = None
    transitions: list[PhyTransition] | None = None
    initial_phy_snapshot: PhyOutcome | None = None
    phy_update_outcomes: list[PhyOutcome] | None = None
    data_length: DataLengthTransition | None = None
    data_length_transitions: list[DataLengthTransition] | None = None


class BleLinkObserver:
    """Best-effort raw-HCI observer whose failures cannot fail collection."""

    def __init__(  # noqa: PLR0913
        self,
        address: str,
        *,
        adapter: str = DEFAULT_CONFIG.ble.adapter_name,
        phy_policy: str = "auto",
        config: BleConfig = DEFAULT_CONFIG.ble,
        socket_factory: SocketFactory | None = None,
        native_bind: HciBinder | None = None,
        clock: Callable[[], float] = time.monotonic,
        terminal_callback: TerminalCallback | None = None,
        debug_logger: logging.Logger | None = None,
        warning_logger: logging.Logger | None = None,
    ) -> None:
        if phy_policy not in {"auto", "force_1m"}:
            raise ValueError("phy_policy must be auto or force_1m")
        self.address = normalize_address(address)
        self.adapter = adapter
        self.phy_policy = phy_policy
        self.config = config
        self._socket_factory = socket_factory or socket.socket
        self._native_bind = native_bind or native_hci_bind
        self._clock = clock
        self._terminal_callback = terminal_callback
        self._debug_logger = debug_logger or _DEBUG_LOGGER
        self._warning_logger = warning_logger or _WARNING_LOGGER
        self._queue: queue.Queue[bytes | None] = queue.Queue(maxsize=config.observer_queue_max_packets)
        self._socket: HciSocket | None = None
        self._reader_wakeup: socket.socket | None = None
        self._reader_wakeup_writer: socket.socket | None = None
        self._reader: threading.Thread | None = None
        self._processor: threading.Thread | None = None
        self._shutdown_finalizer: threading.Thread | None = None
        self._stop = threading.Event()
        self._shutdown_sentinel_pending = threading.Event()
        self._lock = threading.Lock()
        self._active: _ActiveSession | None = None
        self._warning_emitted = False
        self._next_rssi_poll_at: float | None = None
        self.observer_status = "not_started"
        self.dropped_packets = 0

    async def start(self) -> None:
        """Open a nonblocking HCI raw event socket, degrading on all errors."""
        try:
            self._start_sync()
        except asyncio.CancelledError:
            raise
        except Exception as error:  # noqa: BLE001 - observer is diagnostic-only
            self.observer_status = "degraded"
            self._diagnostic_failure("ble_link_observer_start_failed", error)

    def _start_sync(self) -> None:
        if self._workers_are_still_running():
            return
        adapter_index = hci_adapter_index(self.adapter)
        sock = cast(HciSocket, self._socket_factory(AF_BLUETOOTH, socket.SOCK_RAW, BTPROTO_HCI))
        wakeup: socket.socket | None = None
        wakeup_writer: socket.socket | None = None
        try:
            self._native_bind(sock.fileno(), AF_BLUETOOTH, adapter_index, HCI_CHANNEL_RAW)
            sock.setblocking(False)
            sock.setsockopt(HCI_SOL, HCI_FILTER_OPTION, hci_filter_bytes())
            wakeup, wakeup_writer = socket.socketpair()
            wakeup.setblocking(False)
            wakeup_writer.setblocking(False)
        except BaseException:
            with suppress(BaseException):
                sock.close()
            if wakeup is not None:
                wakeup.close()
            if wakeup_writer is not None:
                wakeup_writer.close()
            raise
        assert wakeup is not None and wakeup_writer is not None
        self._socket = sock
        self._reader_wakeup = wakeup
        self._reader_wakeup_writer = wakeup_writer
        self.observer_status = "available"
        self._stop.clear()
        self._reader = threading.Thread(target=self._reader_loop, name="omi-ble-link-reader", daemon=True)
        self._processor = threading.Thread(target=self._processor_loop, name="omi-ble-link-parser", daemon=True)
        self._reader.start()
        self._processor.start()

    async def close(self) -> None:
        """Stop workers, finalize an active record, and swallow all observer errors."""
        try:
            await self._close_workers()
        except asyncio.CancelledError:
            raise
        except Exception as error:  # noqa: BLE001 - observer is diagnostic-only
            self._diagnostic_failure("ble_link_observer_shutdown_failed", error)

    async def _close_workers(self) -> None:
        """Stop workers within one bounded deadline without blocking the event loop."""
        deadline = time.monotonic() + self.config.observer_join_timeout_seconds
        self._stop.set()
        self._wake_reader()
        reader = self._reader
        if reader is not None:
            await self._wait_for_worker(reader, deadline, "ble_link_observer_reader_timeout")
        processor = self._processor
        if processor is not None:
            await self._enqueue_shutdown_sentinel(processor, deadline)
            await self._wait_for_worker(processor, deadline, "ble_link_observer_processor_timeout")
        reader_stopped = reader is None or not reader.is_alive()
        processor_stopped = processor is None or not processor.is_alive()
        if reader_stopped and processor_stopped:
            self._close_sockets()
        if reader_stopped:
            self._reader = None
        if processor_stopped:
            self._processor = None
        if processor is None:
            await self._finish_without_processor(deadline)

    def _workers_are_still_running(self) -> bool:
        workers = (self._reader, self._processor, self._shutdown_finalizer)
        if any(worker is not None and worker.is_alive() for worker in workers):
            return True
        self._close_sockets()
        self._discard_queued_packets()
        self._reader = None
        self._processor = None
        self._shutdown_finalizer = None
        return False

    def _discard_queued_packets(self) -> None:
        while True:
            try:
                self._queue.get_nowait()
            except queue.Empty:
                return

    def _start_shutdown_finalizer(self) -> None:
        with self._lock:
            finalizer = self._shutdown_finalizer
            if finalizer is not None and finalizer.is_alive():
                return
            self._shutdown_finalizer = threading.Thread(
                target=self._finish,
                args=(None,),
                name="omi-ble-link-finalizer",
                daemon=True,
            )
            finalizer = self._shutdown_finalizer
        finalizer.start()

    async def _finish_without_processor(self, deadline: float) -> None:
        with self._lock:
            active = self._active is not None
        if not active:
            return
        self._start_shutdown_finalizer()
        finalizer = self._shutdown_finalizer
        if finalizer is not None:
            await self._wait_for_worker(finalizer, deadline, "ble_link_observer_finalizer_timeout")

    async def _wait_for_worker(self, worker: threading.Thread, deadline: float, timeout_event: str) -> None:
        if worker.ident is None:
            return
        remaining = deadline - time.monotonic()
        if remaining > 0:
            await asyncio.to_thread(worker.join, remaining)
        if worker.is_alive():
            self._diagnostic(timeout_event)

    async def _enqueue_shutdown_sentinel(self, processor: threading.Thread, deadline: float) -> None:
        if not processor.is_alive():
            if not self._queue.empty():
                self._diagnostic("ble_link_observer_processor_stopped")
            return
        self._shutdown_sentinel_pending.set()
        try:
            try:
                self._queue.put_nowait(None)
                return
            except queue.Full:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    self._diagnostic("ble_link_observer_processor_timeout")
                    return
                try:
                    await asyncio.to_thread(self._queue.put, None, True, remaining)
                except queue.Full:
                    self._diagnostic("ble_link_observer_processor_timeout")
                return
        finally:
            self._shutdown_sentinel_pending.clear()

    def _reader_loop(self) -> None:
        sock, wakeup = self._socket, self._reader_wakeup
        if sock is None or wakeup is None:
            return
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(sock, selectors.EVENT_READ, "hci")
                selector.register(wakeup, selectors.EVENT_READ, "shutdown")
                while not self._stop.is_set():
                    for key, _ in selector.select():
                        if cast(str, key.data) == "shutdown":
                            with suppress(BlockingIOError):
                                wakeup.recv(64)
                            if self._stop.is_set():
                                return
                            continue
                        if not self._read_hci_packets(sock):
                            if not self._stop.is_set():
                                self._diagnostic_failure(
                                    "ble_link_observer_receive_failed",
                                    EOFError("HCI observer socket closed unexpectedly"),
                                )
                                # Keep already received packets ordered ahead of the terminal marker.
                                self._queue.put(None)
                            return
        except OSError as error:
            if not self._stop.is_set():
                self._diagnostic_failure("ble_link_observer_receive_failed", error)

    def _read_hci_packets(self, sock: HciSocket) -> bool:
        while not self._stop.is_set():
            try:
                packet = sock.recv(self.config.observer_receive_bytes)
            except BlockingIOError:
                return True
            if not packet:
                return False
            try:
                self._queue.put_nowait(bytes(packet))
            except queue.Full:
                self.dropped_packets += 1
                self._diagnostic("ble_link_observer_queue_overflow", dropped_packets=self.dropped_packets)
                self._warn_once()
        return True

    def _processor_loop(self) -> None:
        try:
            while True:
                try:
                    if self._stop.is_set() and (self._reader is None or not self._reader.is_alive()):
                        packet = (
                            self._queue.get() if self._shutdown_sentinel_pending.is_set() else self._queue.get_nowait()
                        )
                    else:
                        packet = self._queue.get(timeout=self._next_rssi_timeout())
                except queue.Empty:
                    if self._stop.is_set() and (self._reader is None or not self._reader.is_alive()):
                        return
                    self._poll_rssi()
                    continue
                if packet is None:
                    return
                try:
                    self.handle_packet(packet)
                except BaseException as error:  # noqa: BLE001 - malformed vendor packets are nonfatal
                    self._diagnostic_failure("ble_link_observer_parser_failed", error)
                self._poll_rssi()
        finally:
            self._finish(None)

    def _next_rssi_timeout(self) -> float | None:
        with self._lock:
            deadline = self._next_rssi_poll_at
            active = self._active
        if active is None or deadline is None:
            return None
        return max(0.0, deadline - self._clock())

    def _wake_reader(self) -> None:
        wakeup = self._reader_wakeup_writer
        if wakeup is not None:
            with suppress(BlockingIOError, OSError):
                wakeup.send(b"\x00")

    def _close_sockets(self) -> None:
        sock, self._socket = self._socket, None
        wakeup, self._reader_wakeup = self._reader_wakeup, None
        wakeup_writer, self._reader_wakeup_writer = self._reader_wakeup_writer, None
        for owned_socket in (sock, wakeup, wakeup_writer):
            if owned_socket is None:
                continue
            try:
                owned_socket.close()
            except BaseException as error:  # noqa: BLE001
                self._diagnostic_failure("ble_link_observer_socket_close_failed", error)

    def handle_packet(self, packet: bytes | bytearray) -> None:
        """Parse one packet synchronously; useful for deterministic tests."""
        event = parse_hci_packet(packet)
        if event is None:
            return
        if isinstance(event, MalformedHciPacket):
            debug_event(
                "ble_link_malformed_packet",
                logger=self._debug_logger,
                packet_bytes=event.packet_bytes,
                detail=event.detail,
            )
            return
        if isinstance(event, ConnectEvent):
            self._handle_connect(event)
            return
        with self._lock:
            active = self._active
        event_handle = getattr(event, "handle", None)
        snapshot_without_handle = isinstance(event, CommandCompleteEvent | RssiEvent) and event_handle is None
        if active is None or (event_handle != active.handle and not snapshot_without_handle):
            return
        self._handle_active_event(event)

    def _handle_active_event(
        self,
        event: (
            PhyEvent
            | ConnectionParameterUpdateEvent
            | ConnectionParameterRequestEvent
            | DataLengthChangeEvent
            | CommandCompleteEvent
            | RssiEvent
            | DisconnectEvent
        ),
    ) -> None:
        if isinstance(event, ConnectionParameterRequestEvent):
            self._record_connection_parameter_request(event)
        elif isinstance(event, ConnectionParameterUpdateEvent):
            self._record_connection_parameter_update(event)
        elif isinstance(event, DataLengthChangeEvent):
            self._record_data_length(event)
        elif isinstance(event, PhyEvent):
            self._record_phy_update(event)
        elif isinstance(event, CommandCompleteEvent):
            self._record_phy_snapshot(event)
        elif isinstance(event, RssiEvent):
            self._record_rssi(event)
        elif isinstance(event, DisconnectEvent):
            self._finish(event.reason)

    def _handle_connect(self, event: ConnectEvent) -> None:
        if event.address != self.address:
            self._diagnostic("ble_link_address_mismatch")
            return
        with self._lock:
            if self._active is not None:
                self._diagnostic("ble_link_duplicate_connect", handle=event.handle)
                return
            self._active = _ActiveSession(
                event.handle,
                event.interval,
                event.latency,
                event.supervision_timeout,
                self._clock(),
                connection_parameters(event.interval, event.latency, event.supervision_timeout),
                event.role,
                event.peer_address_type,
                link_id=uuid4().hex,
                requests=[],
                updates=[],
                transitions=[],
                phy_update_outcomes=[],
                data_length_transitions=[],
            )
            if self.observer_status == "available":
                self._warning_emitted = False
            link_id = self._active.link_id
        self._report_link_status(link_id, "connected")
        self._request_phy(event.handle)
        self._request_rssi(event.handle)

    def _poll_rssi(self) -> None:
        now = self._clock()
        with self._lock:
            active = self._active
            due = self._next_rssi_poll_at
        if active is None or due is None or now < due:
            return
        self._request_rssi(active.handle)

    def _request_rssi(self, handle: int) -> None:
        self._send_handle_command(
            READ_RSSI_OPCODE,
            handle,
            failure_event="ble_link_read_rssi_send_failed",
        )
        self._next_rssi_poll_at = self._clock() + _RSSI_POLL_SECONDS

    def _record_connection_parameter_request(self, event: ConnectionParameterRequestEvent) -> None:
        request = connection_parameter_request(
            event.min_interval,
            event.max_interval,
            event.latency,
            event.supervision_timeout,
        )
        with self._lock:
            active = self._active
            requests = active.requests if active is not None else None
            if requests is None:
                return
            if len(requests) < self.config.observer_max_connection_parameter_requests:
                requests.append(request)
            else:
                self._diagnostic("ble_link_connection_parameter_request_overflow")

    def _record_connection_parameter_update(self, event: ConnectionParameterUpdateEvent) -> None:
        effective_parameters = (
            connection_parameters(event.interval, event.latency, event.supervision_timeout)
            if event.status == 0
            else None
        )
        update = ConnectionParameterUpdate(
            f"0x{event.status:02x}",
            hci_status_name(event.status),
            effective_parameters,
        )
        with self._lock:
            active = self._active
            updates = active.updates if active is not None else None
            if active is None or updates is None:
                return
            if len(updates) < self.config.observer_max_connection_parameter_updates:
                updates.append(update)
            else:
                self._diagnostic("ble_link_connection_parameter_update_overflow")
            if event.status == 0:
                active.interval = event.interval
                active.latency = event.latency
                active.supervision_timeout = event.supervision_timeout

    def _request_phy(self, handle: int) -> None:
        self._send_handle_command(
            LE_READ_PHY_OPCODE,
            handle,
            failure_event="ble_link_read_phy_send_failed",
        )

    def _send_handle_command(self, opcode: int, handle: int, *, failure_event: str) -> None:
        sock = self._socket
        if sock is None:
            return
        command = bytes(
            (
                _HCI_COMMAND_PACKET,
                opcode & 0xFF,
                (opcode >> 8) & 0xFF,
                2,
                handle & 0xFF,
                (handle >> 8) & 0xFF,
            )
        )
        try:
            sock.send(command)
        except BaseException as error:  # noqa: BLE001
            self._diagnostic_failure(failure_event, error, handle=handle)

    def _record_rssi(self, event: RssiEvent) -> None:
        with self._lock:
            active = self._active
            if active is None or (event.handle is not None and event.handle != active.handle):
                return
        debug_event(
            "ble_link_rssi_observed",
            logger=self._debug_logger,
            handle=active.handle,
            status_hex=f"0x{event.status:02x}",
            status_name=hci_status_name(event.status),
            rssi_dbm=event.rssi_dbm,
        )

    def _record_phy_snapshot(self, event: CommandCompleteEvent) -> None:
        with self._lock:
            active = self._active
            if active is None or (event.handle is not None and event.handle != active.handle):
                return
            effective = (
                PhyTransition(phy_name(event.tx_phy), phy_name(event.rx_phy))
                if event.status == 0 and event.tx_phy is not None and event.rx_phy is not None
                else None
            )
            active.initial_phy_snapshot = PhyOutcome(f"0x{event.status:02x}", hci_status_name(event.status), effective)
            if effective is not None:
                active.tx_phy, active.rx_phy = effective.tx_phy, effective.rx_phy
            link_id = active.link_id
        if effective is not None and effective.tx_phy is not None and effective.rx_phy is not None:
            self._report_link_status(link_id, "observed", effective, "read_phy")
        else:
            reason = f"0x{event.status:02x}" if event.status else "unknown_phy"
            self._report_link_status(link_id, "unavailable", reason=reason)

    def _record_phy_update(self, event: PhyEvent) -> None:
        effective = (
            PhyTransition(phy_name(event.tx_phy), phy_name(event.rx_phy))
            if event.status == 0 and event.tx_phy is not None and event.rx_phy is not None
            else None
        )
        outcome = PhyOutcome(f"0x{event.status:02x}", hci_status_name(event.status), effective)
        self._diagnostic(
            "ble_link_phy_update",
            handle=event.handle,
            status_hex=outcome.status_hex,
            status_name=outcome.status_name,
            effective_phy=effective.as_dict() if effective is not None else None,
        )
        with self._lock:
            active = self._active
            if active is None:
                return
            outcomes = active.phy_update_outcomes
            if outcomes is not None:
                if len(outcomes) < self.config.observer_max_phy_update_outcomes:
                    outcomes.append(outcome)
                else:
                    self._diagnostic("ble_link_phy_update_outcome_overflow")
            if effective is None:
                return
            tx_phy, rx_phy = effective.tx_phy, effective.rx_phy
            if active.tx_phy == tx_phy and active.rx_phy == rx_phy:
                return
            active.tx_phy, active.rx_phy = tx_phy, rx_phy
            link_id = active.link_id
            transitions = active.transitions
            if transitions is None:
                return
            if len(transitions) < self.config.observer_max_phy_transitions:
                transitions.append(PhyTransition(tx_phy, rx_phy))
            else:
                self._diagnostic("ble_link_transition_overflow")
        if tx_phy is not None and rx_phy is not None:
            self._report_link_status(link_id, "observed", effective, "phy_update")

    def _record_data_length(self, event: DataLengthChangeEvent) -> None:
        transition = DataLengthTransition(
            event.max_tx_octets, event.max_tx_time, event.max_rx_octets, event.max_rx_time
        )
        self._diagnostic("ble_link_data_length_change", handle=event.handle, transition=transition.as_dict())
        with self._lock:
            active = self._active
            if active is None:
                return
            if active.data_length == transition:
                return
            active.data_length = transition
            transitions = active.data_length_transitions
            if transitions is None:
                return
            if len(transitions) < self.config.observer_max_data_length_transitions:
                transitions.append(transition)
            else:
                self._diagnostic("ble_link_data_length_transition_overflow")

    def _finish(self, reason: int | None) -> None:
        with self._lock:
            active, self._active = self._active, None
            self._next_rssi_poll_at = None
        if active is None:
            return
        if reason is None:
            self._report_link_status(active.link_id, "unavailable", reason="observer_stopped")
        else:
            self._report_link_status(active.link_id, "disconnected", reason=f"0x{reason:02x}")
        elapsed = max(0.0, self._clock() - active.started)
        record = BleLinkSessionRecord(
            self.address,
            active.handle,
            active.initial_connection_parameters,
            tuple(active.requests or ()),
            tuple(active.updates or ()),
            connection_parameters(active.interval, active.latency, active.supervision_timeout),
            self.phy_policy,
            active.tx_phy,
            active.rx_phy,
            tuple(active.transitions or ()),
            active.initial_phy_snapshot,
            tuple(active.phy_update_outcomes or ()),
            active.data_length,
            tuple(active.data_length_transitions or ()),
            *role_name(active.role),
            *peer_address_type_name(active.peer_address_type),
            elapsed,
            f"0x{reason:02x}" if reason is not None else None,
            _disconnect_reason_name(reason),
            _disconnect_class(reason),
            self.observer_status,
            self.dropped_packets,
        )
        payload = record.as_dict()
        try:
            if self._terminal_callback is not None:
                self._terminal_callback(payload)
        except BaseException as error:  # noqa: BLE001
            self._diagnostic_failure("ble_link_terminal_callback_failed", error)
        debug_event("ble_link_session", logger=self._debug_logger, record=payload)

    def _diagnostic(self, event: str, **fields: object) -> None:
        debug_event(event, logger=self._debug_logger, fields=fields)

    def _diagnostic_failure(self, event: str, error: BaseException, **fields: object) -> None:
        debug_exception(event, error, logger=self._debug_logger, fields=fields)
        self.observer_status = "degraded"
        active = self._active
        self._report_link_status(active.link_id if active else None, "unavailable", reason="observer_degraded")
        self._warn_once()

    def _report_link_status(
        self,
        link_id: str | None,
        state: str,
        phy: PhyTransition | None = None,
        source: str | None = None,
        reason: str | None = None,
    ) -> None:
        reason_name = (
            _disconnect_reason_name(int(reason, 16)) if state == "disconnected" and reason is not None else None
        )
        debug_event(
            "ble_link_status",
            logger=self._debug_logger,
            invocation_id=os.environ.get("INVOCATION_ID"),
            link_id=link_id,
            state=state,
            phy_policy=self.phy_policy,
            tx_phy=phy.tx_phy if phy else None,
            rx_phy=phy.rx_phy if phy else None,
            source=source,
            reason=reason,
            disconnect_reason_name=reason_name,
        )

    def _warn_once(self) -> None:
        if not self._warning_emitted:
            self._warning_emitted = True
            self._warning_logger.warning("BLE link observer unavailable")


def _disconnect_reason_name(reason: int | None) -> str | None:
    if reason is None:
        return None
    return {
        0x08: "supervision_timeout",
        0x13: "remote_user_terminated",
        0x14: "remote_low_resources",
        0x15: "remote_power_off",
        0x16: "local_host_terminated",
        0x3E: "connection_failed_to_be_established_or_synchronization_timeout",
    }.get(reason, "unknown")


def _disconnect_class(reason: int | None) -> str | None:
    if reason is None:
        return None
    return {
        0x08: "timeout",
        0x13: "remote_requested",
        0x14: "remote_requested",
        0x15: "remote_requested",
        0x16: "local_host",
    }.get(reason, "unknown")


async def close_observer(observer: BleLinkObserver | None) -> None:
    """Close an optional observer without allowing it to affect collection."""
    if observer is None:
        return
    task = asyncio.create_task(observer.close())
    try:
        await asyncio.shield(task)
    except asyncio.CancelledError:
        try:
            await task
        except Exception as error:  # noqa: BLE001 - observer is diagnostic-only
            observer._diagnostic_failure("ble_link_observer_close_failed", error)
        raise
    except Exception as error:  # noqa: BLE001 - observer is diagnostic-only
        observer._diagnostic_failure("ble_link_observer_close_failed", error)

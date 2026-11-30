"""QUIC endpoints for the migration drill (aioquic based).

Both endpoints speak a tiny application protocol on one client-initiated
bidirectional stream ("上传流"):

    client -> server:  "<json header>\n" + raw file body, then FIN
    server -> client:  "<json receipt>" then FIN            (the 回执)

A second, short client-initiated stream carries the client's confirmation
after it has *received and verified* the receipt within the upload deadline:

    client -> server:  "<json receipt_ack>\n", then FIN

The server publishes the product for this drill only after that confirmation
arrives in time.  A receipt sent late (or an acknowledgement that arrives
after the deadline) never publishes anything.

Connection migration across the two UDP relay paths uses aioquic's native
RFC 9000 machinery:

* the client registers the backup path as an extra network path, which makes
  aioquic probe it with PATH_CHALLENGE while application data keeps flowing
  on the original path (探测备用路时原路照传);
* once the backup path is validated (PATH_RESPONSE), the client promotes it
  to the active path, so subsequent body bytes and the server's ACKs/receipt
  all move onto the backup path — same QUIC connection, same stream.

aioquic has no public API for client-initiated migration, so the drill uses
the documented-internal `_network_paths` list (marked in the code).  This is
exactly the mechanic a real collector/egress pair would rely on.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time

from aioquic.asyncio.protocol import QuicConnectionProtocol
from aioquic.quic.connection import QuicNetworkPath
from aioquic.quic.events import (
    ConnectionTerminated,
    HandshakeCompleted,
    StreamDataReceived,
)

logger = logging.getLogger("drill.quic")

ALPN = ["drill/1"]


def norm_addr(addr: tuple) -> tuple[str, int]:
    """Normalize a network address to (host, port), folding IPv4-mapped IPv6."""
    host, port = addr[0], addr[1]
    if host.startswith("::ffff:"):
        host = host[len("::ffff:") :]
    return (host, port)


def v6_addr(naddr: tuple[str, int]) -> tuple:
    """Expand (ipv4, port) to the IPv4-mapped IPv6 form the client socket uses."""
    host, port = naddr
    return ("::ffff:" + host, port, 0, 0)


class DrillServerProtocol(QuicConnectionProtocol):
    """QUIC server side: receives the uploaded file, drives the drill session."""

    def __init__(self, *args, core=None, **kwargs):
        super().__init__(*args, **kwargs)
        self._core = core
        self._streams: dict[int, dict] = {}
        # path name of the datagram currently being processed (set below)
        self._rx_path: str | None = None

    def datagram_received(self, data, addr) -> None:
        session = self._core.session
        path = self._core.path_name_for(norm_addr(addr))
        if session is not None:
            session.count_server_rx(path)
        self._rx_path = path
        try:
            super().datagram_received(data, addr)
        finally:
            self._rx_path = None

    def quic_event_received(self, event) -> None:
        session = self._core.session
        if isinstance(event, HandshakeCompleted):
            self._core.server_protocol = self
            if session is not None:
                session.server_odcid = (
                    self._quic.original_destination_connection_id.hex()
                )
                session.log("QUIC handshake completed (client reached us via path A)")
        if session is None:
            return
        if isinstance(event, StreamDataReceived):
            st = self._streams.setdefault(
                event.stream_id,
                {
                    "buf": bytearray(),
                    "kind": None,
                    "header": None,
                    "receipt_sent": False,
                },
            )
            st["buf"] += event.data
            self._pump(event.stream_id, st, event.end_stream, session)

    # -- application protocol ----------------------------------------------

    def _pump(self, stream_id: int, st: dict, end_stream: bool, session) -> None:
        buf: bytearray = st["buf"]
        if st["header"] is None:
            idx = buf.find(b"\n")
            if idx < 0:
                return
            header = json.loads(bytes(buf[:idx]).decode("utf-8"))
            del buf[: idx + 1]
            st["header"] = header
            st["kind"] = header.get("type", "put")
            if st["kind"] == "receipt_ack":
                # confirmation that the client received + verified the receipt
                self._handle_receipt_ack(header, session)
                buf.clear()
                return
            session.log(
                f"upload started on stream {stream_id}: "
                f"{header['name']} ({header['size']} bytes)"
            )
        if buf:
            session.on_body_bytes(bytes(buf), self._rx_path)
            buf.clear()
        if session.completed.is_set() and not st["receipt_sent"]:
            st["receipt_sent"] = True
            delay = session.params.receipt_delay_ms / 1000
            if delay > 0:
                task = asyncio.create_task(
                    self._delayed_receipt(stream_id, session, delay)
                )
                session.add_task(task)
                session.log(
                    f"file complete on server; receipt will be sent after "
                    f"{session.params.receipt_delay_ms} ms (demo: late receipt)"
                )
            else:
                self._send_receipt(stream_id, session)
        elif end_stream and not session.completed.is_set():
            session.log("WARNING: client stream ended before the file was complete")

    def _handle_receipt_ack(self, ack: dict, session) -> None:
        session.on_receipt_confirmation(ack)

    async def _delayed_receipt(self, stream_id: int, session, delay: float) -> None:
        try:
            await asyncio.sleep(delay)
        except asyncio.CancelledError:
            return
        if self._core.session is session:
            self._send_receipt(stream_id, session)

    def _send_receipt(self, stream_id: int, session) -> None:
        if self._core.session is not session:
            return
        active = self._core.path_name_for(norm_addr(self._quic._network_paths[0].addr))
        receipt = session.build_receipt(server_active_path=active)
        try:
            self._quic.send_stream_data(stream_id, receipt, end_stream=True)
            self.transmit()
        except Exception as exc:  # noqa: BLE001 - connection may be gone
            session.log(f"receipt could not be sent on stream {stream_id}: {exc!r}")
            return
        session.note_receipt_sent()
        session.log(
            f"receipt sent back on stream {stream_id} "
            f"(server active path: {active}, within deadline: "
            f"{session.receipt_sent_in_time})"
        )


class DrillClientProtocol(QuicConnectionProtocol):
    """QUIC client side: uploads the file and performs the path switch."""

    def __init__(self, *args, core=None, **kwargs):
        super().__init__(*args, **kwargs)
        self._core = core
        self.upload_stream_id: int | None = None
        self._receipt = bytearray()
        self.receipt_stream_id: int | None = None
        self.receipt_arrived_at: float | None = None
        self.receipt_done: asyncio.Future = self._loop.create_future()
        self.terminated: asyncio.Future = self._loop.create_future()

    # -- transport hooks -----------------------------------------------------

    def datagram_received(self, data, addr) -> None:
        session = self._core.session
        if session is not None:
            session.count_client_rx(self._core.path_name_for(norm_addr(addr)))
        super().datagram_received(data, addr)

    def quic_event_received(self, event) -> None:
        if isinstance(event, StreamDataReceived):
            # The receipt must come from the original upload stream; anything
            # else on the connection is not a receipt and must not be trusted.
            if event.stream_id != self.upload_stream_id:
                return
            self.receipt_stream_id = event.stream_id
            self._receipt += event.data
            if event.end_stream and not self.receipt_done.done():
                self.receipt_arrived_at = time.monotonic()
                self.receipt_done.set_result(bytes(self._receipt))
        elif isinstance(event, ConnectionTerminated):
            if not self.receipt_done.done():
                self.receipt_done.set_exception(
                    ConnectionError(f"connection terminated: {event.reason_phrase}")
                )
            if not self.terminated.done():
                self.terminated.set_result(True)

    # -- application protocol ------------------------------------------------

    def send_confirmation(self, payload: dict) -> int:
        """Send the receipt confirmation on a short, new client-initiated
        stream (the upload stream's send side is already closed by FIN)."""
        stream_id = self._quic.get_next_available_stream_id()
        body = json.dumps(payload).encode() + b"\n"
        self._quic.send_stream_data(stream_id, body, end_stream=True)
        self.transmit()
        return stream_id

    # -- path management (aioquic internals, see module docstring) -----------

    def find_path(self, naddr: tuple[str, int]) -> QuicNetworkPath | None:
        for path in self._quic._network_paths:
            if norm_addr(path.addr) == naddr:
                return path
        return None

    def add_backup_path(self, naddr: tuple[str, int]) -> None:
        """Register the backup path; aioquic then probes it with PATH_CHALLENGE
        while application data keeps flowing on the current (original) path."""
        assert self.find_path(naddr) is None
        self._quic._add_network_path(QuicNetworkPath(v6_addr(naddr)))
        self.transmit()  # kick the probe immediately

    def promote_path(self, naddr: tuple[str, int]) -> None:
        """Make the given path the active one: all new datagrams go via it."""
        paths = self._quic._network_paths
        path = self.find_path(naddr)
        assert path is not None, f"path {naddr} unknown"
        if paths[0] is not path:
            paths.remove(path)
            paths.insert(0, path)
        self.transmit()

    def drop_path(self, naddr: tuple[str, int]) -> None:
        """Forget a non-active path (used to abandon a failed backup probe)."""
        path = self.find_path(naddr)
        if path is not None and self._quic._network_paths[0] is not path:
            self._quic._network_paths.remove(path)

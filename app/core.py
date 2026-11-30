"""Drill orchestration: one QUIC connection, two local UDP relay paths.

Scenario (collector upload, operator verifies the backup egress can take over):

1. client connects to the QUIC server through relay A (original path) and
   starts uploading a sample diagnostic file on a single bidirectional stream;
2. when the server has received half of the file, the backup path B is probed
   (RFC 9000 PATH_CHALLENGE) — optionally with one direction of B cut;
   the original path keeps carrying the upload during the probe;
3. on success: the client promotes B, subsequent body bytes go via B and
   receipts (ACKs, then the final receipt) come back via B; the original
   path A is then closed before the file completes; the rest arrives via B;
4. on failure (B cut): the probe times out, the drill reports failure and
   the upload simply finishes on path A.

Both outcomes use the same QUIC connection and the same upload stream.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import random
import ssl
import tempfile
import time
import uuid
from dataclasses import dataclass
from functools import partial

from aioquic.asyncio import connect, serve
from aioquic.quic.configuration import QuicConfiguration

from .certs import generate_selfsigned_cert
from .quic_parts import ALPN, DrillClientProtocol, DrillServerProtocol, norm_addr
from .relay import UdpRelay

logger = logging.getLogger("drill.core")

MAX_FLOW = 1 << 26  # 64 MiB connection / stream flow-control limits


class DrillBusyError(Exception):
    pass


@dataclass
class DrillParams:
    size: int = 2_000_000           # sample file size in bytes
    chunk_size: int = 16_000        # bytes per stream write
    pace_ms: int = 20               # delay between chunks (sets the drill tempo)
    backup_cut: str = "none"        # none | up | down  (one-way cut on path B)
    probe_timeout_ms: int = 600     # how long to wait for backup path validation
    settle_ms: int = 100            # let traffic flow via B before closing path A
    seed: int | None = None         # sample file content seed (reproducible)
    overall_timeout_s: float = 30.0


class DrillSession:
    """State of one drill run, shared between the server protocol and the
    orchestrator (all on one event loop)."""

    def __init__(self, core: DrillCore, params: DrillParams) -> None:
        self.core = core
        self.params = params
        self.drill_id = uuid.uuid4().hex[:12]
        self.t0 = time.monotonic()
        self.timeline: list[dict] = []

        # upload state (server side)
        self.size = params.size
        self.file_name = f"drill-{self.drill_id}.bin"
        self.body = bytearray()
        self.body_received = 0
        self.body_via = {"A": 0, "B": 0}
        self.sha = hashlib.sha256()
        self.half_reached = asyncio.Event()
        self.completed = asyncio.Event()
        self.receipt_payload: dict | None = None
        self.saved_to: str | None = None

        # packet counters, endpoints' own view
        self.server_rx = {"A": 0, "B": 0}
        self.client_rx = {"A": 0, "B": 0}

        # migration outcome
        self.switch_result: str | None = None
        self.switch_reason: str | None = None
        self.client_migrated = False
        self.path_a_closed = False
        self.bytes_when_a_closed: int | None = None

        # connection / file evidence
        self.stream_id: int | None = None
        self.client_odcid: str | None = None
        self.server_odcid: str | None = None
        self.client_active_path_end: str | None = None
        self.server_active_path_end: str | None = None
        self.expected_sha256: str | None = None
        self.receipt: dict | None = None
        self.error: str | None = None

    # -- helpers ------------------------------------------------------------

    def log(self, msg: str) -> None:
        t = (time.monotonic() - self.t0) * 1000
        self.timeline.append({"t_ms": round(t, 1), "event": msg})
        logger.info("drill %s +%.1fms %s", self.drill_id, t, msg)

    def count_server_rx(self, path: str | None) -> None:
        if path in self.server_rx:
            self.server_rx[path] += 1

    def count_client_rx(self, path: str | None) -> None:
        if path in self.client_rx:
            self.client_rx[path] += 1

    # -- called by the server protocol ---------------------------------------

    def on_body_bytes(self, data: bytes, path: str | None) -> None:
        self.body += data
        self.sha.update(data)
        self.body_received += len(data)
        if path in self.body_via:
            self.body_via[path] += len(data)
        if not self.half_reached.is_set() and self.body_received >= self.size // 2:
            self.half_reached.set()
            self.log(
                f"server received half of the file "
                f"({self.body_received}/{self.size} bytes)"
            )
        if self.body_received >= self.size and not self.completed.is_set():
            self.completed.set()

    def build_receipt(self, server_active_path: str | None) -> bytes:
        """Finalize the received file and build the receipt (回执) payload."""
        os.makedirs(self.core.data_dir, exist_ok=True)
        self.saved_to = os.path.join(self.core.data_dir, self.file_name)
        with open(self.saved_to, "wb") as f:
            f.write(self.body)
        digest = self.sha.hexdigest()
        self.server_active_path_end = server_active_path
        self.receipt_payload = {
            "type": "receipt",
            "drill_id": self.drill_id,
            "name": self.file_name,
            "bytes": self.body_received,
            "sha256": digest,
            "sha256_match": digest == self.expected_sha256,
            "server_active_path": server_active_path,
            "server_body_bytes_via": {
                "path_a": self.body_via["A"],
                "path_b": self.body_via["B"],
            },
            "server_packets_received": dict(self.server_rx),
            "saved_to": self.saved_to,
        }
        return json.dumps(self.receipt_payload).encode()

    # -- final report ----------------------------------------------------------

    def result(self) -> dict:
        core = self.core
        receipt = self.receipt or self.receipt_payload or {}
        received_sha = receipt.get("sha256")
        return {
            "drill_id": self.drill_id,
            "switch_result": self.switch_result or "failed",
            "switch_reason": self.switch_reason or self.error,
            "backup_cut": self.params.backup_cut,
            "error": self.error,
            "same_quic_connection": True,
            "connection": {
                "original_destination_connection_id_client": self.client_odcid,
                "original_destination_connection_id_server": self.server_odcid,
                "upload_stream_id": self.stream_id,
                "client_migrated_to_backup_path": self.client_migrated,
                "client_active_path_at_end": self.client_active_path_end,
                "server_active_path_at_end": self.server_active_path_end,
            },
            "file": {
                "name": self.file_name,
                "size": self.size,
                "sha256_expected": self.expected_sha256,
                "sha256_received": received_sha,
                "sha256_match": (
                    received_sha == self.expected_sha256
                    if received_sha is not None
                    else False
                ),
                "saved_to": self.saved_to,
            },
            "bytes_received_when_path_a_closed": self.bytes_when_a_closed,
            "path_a_closed": self.path_a_closed,
            "body_bytes_via": {
                "path_a": self.body_via["A"],
                "path_b": self.body_via["B"],
            },
            "packets": {
                "path_a": core.relay_a.stats(),
                "path_b": core.relay_b.stats(),
            },
            "endpoint_packets_received": {
                "server": self.server_rx,
                "client": self.client_rx,
            },
            "receipt_from_server": receipt,
            "timeline": self.timeline,
            "duration_ms": round((time.monotonic() - self.t0) * 1000, 1),
        }


class DrillCore:
    """Owns the QUIC server, the two UDP relays and runs the drills."""

    def __init__(
        self,
        host: str,
        quic_port: int,
        relay_a_port: int,
        relay_b_port: int,
        data_dir: str,
    ) -> None:
        self.host = host
        self.quic_addr = (host, quic_port)
        self.relay_a_addr = (host, relay_a_port)
        self.relay_b_addr = (host, relay_b_port)
        self.data_dir = data_dir

        self.session: DrillSession | None = None
        self.server_protocol: DrillServerProtocol | None = None
        self.lock = asyncio.Lock()

        self.server = None
        self.relay_a: UdpRelay | None = None
        self.relay_b: UdpRelay | None = None
        self._relay_transports: list = []
        self._tmpdir: tempfile.TemporaryDirectory | None = None

    @classmethod
    def from_env(cls) -> DrillCore:
        return cls(
            host=os.environ.get("DRILL_HOST", "127.0.0.1"),
            quic_port=int(os.environ.get("DRILL_QUIC_PORT", "9100")),
            relay_a_port=int(os.environ.get("DRILL_RELAY_A_PORT", "9101")),
            relay_b_port=int(os.environ.get("DRILL_RELAY_B_PORT", "9102")),
            data_dir=os.environ.get("DRILL_DATA_DIR", "data"),
        )

    def path_name_for(self, naddr: tuple[str, int]) -> str | None:
        if naddr == self.relay_a_addr:
            return "A"
        if naddr == self.relay_b_addr:
            return "B"
        return None

    # -- lifecycle --------------------------------------------------------------

    async def start(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory(prefix="drill-tls-")
        cert_path, key_path = generate_selfsigned_cert(self._tmpdir.name)
        config = QuicConfiguration(
            is_client=False,
            alpn_protocols=ALPN,
            max_data=MAX_FLOW,
            max_stream_data=MAX_FLOW,
            idle_timeout=30,
        )
        config.load_cert_chain(cert_path, key_path)
        self.server = await serve(
            self.quic_addr[0],
            self.quic_addr[1],
            configuration=config,
            create_protocol=partial(DrillServerProtocol, core=self),
        )
        loop = asyncio.get_running_loop()
        self.relay_a = UdpRelay("A", self.quic_addr)
        self.relay_b = UdpRelay("B", self.quic_addr)
        for relay, addr in ((self.relay_a, self.relay_a_addr), (self.relay_b, self.relay_b_addr)):
            transport, _ = await loop.create_datagram_endpoint(
                lambda r=relay: r, local_addr=addr
            )
            self._relay_transports.append(transport)
        os.makedirs(self.data_dir, exist_ok=True)
        logger.info(
            "drill core started: quic=%s relayA=%s relayB=%s data=%s",
            self.quic_addr, self.relay_a_addr, self.relay_b_addr, self.data_dir,
        )

    async def stop(self) -> None:
        if self.server is not None:
            self.server.close()
        for transport in self._relay_transports:
            transport.close()
        if self._tmpdir is not None:
            self._tmpdir.cleanup()

    # -- the drill ---------------------------------------------------------------

    async def run_drill(self, params: DrillParams) -> dict:
        if self.lock.locked():
            raise DrillBusyError()
        async with self.lock:
            session = DrillSession(self, params)
            self.session = session
            try:
                await asyncio.wait_for(
                    self._run_inner(session), timeout=params.overall_timeout_s
                )
            except asyncio.TimeoutError:
                session.error = f"drill timed out after {params.overall_timeout_s}s"
                session.log(session.error)
            except Exception as exc:  # noqa: BLE001 - report anything as a drill error
                session.error = f"{type(exc).__name__}: {exc}"
                session.log(f"drill error: {session.error}")
                logger.exception("drill %s failed", session.drill_id)
            result = session.result()
            self.session = None
            self.server_protocol = None
            return result

    async def _run_inner(self, session: DrillSession) -> None:
        p = session.params
        assert self.relay_a is not None and self.relay_b is not None
        self.relay_a.reset()
        self.relay_b.reset()
        if p.backup_cut == "up":
            self.relay_b.cut_up = True
        elif p.backup_cut == "down":
            self.relay_b.cut_down = True
        session.log(f"relays reset; backup path one-way cut mode: {p.backup_cut}")

        if p.seed is not None:
            data = random.Random(p.seed).randbytes(p.size)
        else:
            data = os.urandom(p.size)
        session.expected_sha256 = hashlib.sha256(data).hexdigest()
        session.log(
            f"sample file generated: {session.file_name} ({p.size} bytes, "
            f"sha256 {session.expected_sha256[:16]}…)"
        )

        client_config = QuicConfiguration(
            is_client=True,
            alpn_protocols=ALPN,
            max_data=MAX_FLOW,
            max_stream_data=MAX_FLOW,
            idle_timeout=30,
        )
        client_config.verify_mode = ssl.CERT_NONE  # self-signed drill cert

        async with connect(
            self.relay_a_addr[0],
            self.relay_a_addr[1],
            configuration=client_config,
            create_protocol=partial(DrillClientProtocol, core=self),
        ) as client:
            session.client_odcid = client._quic.original_destination_connection_id.hex()
            stream_id = client._quic.get_next_available_stream_id()
            session.stream_id = stream_id
            header = json.dumps(
                {
                    "type": "put",
                    "name": session.file_name,
                    "size": p.size,
                    "sha256": session.expected_sha256,
                    "drill_id": session.drill_id,
                }
            ).encode() + b"\n"
            client._quic.send_stream_data(stream_id, header)
            client.transmit()

            sender = asyncio.create_task(self._send_body(client, stream_id, data, session))
            watcher = asyncio.create_task(self._migration_watcher(client, session))
            try:
                await sender
                receipt_raw = await asyncio.wait_for(client.receipt_done, timeout=15)
                session.receipt = json.loads(receipt_raw.decode())
                session.log("receipt (回执) received from server on the upload stream")
                if not watcher.done():
                    try:
                        await asyncio.wait_for(watcher, timeout=2)
                    except (asyncio.TimeoutError, asyncio.CancelledError):
                        pass
            finally:
                for task in (sender, watcher):
                    task.cancel()
                await asyncio.gather(sender, watcher, return_exceptions=True)
            session.client_active_path_end = self.path_name_for(
                norm_addr(client._quic._network_paths[0].addr)
            )

    async def _send_body(
        self, client: DrillClientProtocol, stream_id: int, data: bytes, session: DrillSession
    ) -> None:
        p = session.params
        sent = 0
        while sent < len(data):
            chunk = data[sent : sent + p.chunk_size]
            sent += len(chunk)
            client._quic.send_stream_data(
                stream_id, chunk, end_stream=sent >= len(data)
            )
            client.transmit()
            await asyncio.sleep(p.pace_ms / 1000)
        session.log(f"client sent all {sent} body bytes on stream {stream_id} (FIN sent)")

    async def _migration_watcher(
        self, client: DrillClientProtocol, session: DrillSession
    ) -> None:
        """Probe the backup path at half-file, then switch or report failure."""
        p = session.params
        assert self.relay_a is not None and self.relay_b is not None
        await session.half_reached.wait()
        if session.completed.is_set():
            session.switch_result = "skipped"
            session.switch_reason = (
                "transfer finished before the half-file probe could run; "
                "use a larger file or a slower pace_ms"
            )
            session.log(session.switch_reason)
            return
        session.log(f"half received -> probing backup path B (cut mode: {p.backup_cut})")

        # the PATH_CHALLENGE probe needs a spare server connection ID
        for _ in range(400):
            if client._quic._peer_cid_available:
                break
            await asyncio.sleep(0.005)
        client.add_backup_path(self.relay_b_addr)
        session.log(
            "PATH_CHALLENGE probe sent via path B; upload keeps flowing on path A"
        )

        validated = await self._wait_until(
            lambda: (client.find_path(self.relay_b_addr) is not None)
            and client.find_path(self.relay_b_addr).is_validated,
            timeout=p.probe_timeout_ms / 1000,
        )
        if not validated:
            client.drop_path(self.relay_b_addr)
            stats = self.relay_b.stats()
            session.switch_result = "failed"
            session.switch_reason = (
                f"backup path probe timed out after {p.probe_timeout_ms} ms "
                f"(backup_cut={p.backup_cut}; relay B forwarded "
                f"{stats['up_forwarded']} up / {stats['down_forwarded']} down, "
                f"dropped {stats['up_dropped']} up / {stats['down_dropped']} down); "
                "upload continued on path A to the end"
            )
            session.log("backup path unavailable -> " + session.switch_reason)
            return

        session.log("backup path validated (PATH_RESPONSE came back via B)")
        baseline = session.client_rx["B"]
        client.promote_path(self.relay_b_addr)
        session.client_migrated = True
        session.log("upload switched to backup path B (same connection, same stream)")

        # wait until the backup path actually delivers body bytes and brings
        # receipts back before touching the original path
        ok = await self._wait_until(
            lambda: session.body_via["B"] > 0 and session.client_rx["B"] > baseline,
            timeout=3.0,
        )
        if not ok:
            client.promote_path(self.relay_a_addr)
            session.client_migrated = False
            session.switch_result = "failed"
            session.switch_reason = (
                "backup path stalled right after the switch; failed back to path A"
            )
            session.log(session.switch_reason)
            return
        session.log(
            f"backup path delivering body ({session.body_via['B']} bytes via B) "
            f"and returning receipts ({session.client_rx['B']} packets from B)"
        )

        await asyncio.sleep(p.settle_ms / 1000)
        if session.body_received < session.size:
            self.relay_a.cut_up = True
            self.relay_a.cut_down = True
            session.path_a_closed = True
            session.bytes_when_a_closed = session.body_received
            session.log(
                f"original path A closed at {session.body_received}/{session.size} "
                "body bytes; the remainder flows via path B"
            )
        session.switch_result = "success"
        session.switch_reason = (
            "backup path validated, delivered subsequent body and returned receipts; "
            "original path closed before the file completed"
        )

    @staticmethod
    async def _wait_until(pred, timeout: float) -> bool:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            if pred():
                return True
            await asyncio.sleep(0.005)
        return pred()

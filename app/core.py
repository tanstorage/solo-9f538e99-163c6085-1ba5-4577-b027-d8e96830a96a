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

Upload deadline and publication
--------------------------------
``overall_timeout_s`` is the upload deadline, measured from the start of the
drill.  The client must receive the *complete* receipt on the original upload
stream before that deadline and verify the SHA-256 against the file it sent
(plus byte count and drill id).  Only then does it confirm the receipt to the
server.  The server publishes this round's product only when that confirmation
arrives (within a small confirmation grace for the final round trip).  A late
receipt is reported as a late receipt, but never publishes anything; files
already in the data volume are left untouched.  The response reports
``upload_result`` and ``switch_result`` independently, and the upload outcome
is frozen as soon as it is decided — later send pacing or path-switch teardown
cannot turn a confirmed upload into a timeout.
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
LATE_RECEIPT_WAIT_CAP_S = 30.0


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
    overall_timeout_s: float = 30.0  # upload deadline, from drill start
    confirm_grace_ms: int = 1_000    # extra time for the confirmation round trip
    receipt_delay_ms: int = 0        # demo knob: send the receipt this much later


class DrillSession:
    """State of one drill run, shared between the server protocol and the
    orchestrator (all on one event loop)."""

    def __init__(self, core: DrillCore, params: DrillParams) -> None:
        self.core = core
        self.params = params
        self.drill_id = uuid.uuid4().hex[:12]
        self.t0 = time.monotonic()
        self.deadline_at = self.t0 + params.overall_timeout_s
        self.confirm_deadline_at = self.deadline_at + params.confirm_grace_ms / 1000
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
        self.completed_at: float | None = None

        # receipt / confirmation / publication state
        self.receipt_payload: dict | None = None
        self.receipt_sent_at: float | None = None
        self.receipt_sent_in_time: bool | None = None
        self.confirmation_received = False
        self.confirmation_payload: dict | None = None
        self.confirmation_at: float | None = None
        self.confirmation_in_time: bool | None = None
        self.upload_decided = asyncio.Event()
        self.ack_seen = asyncio.Event()
        self.published = False
        self.published_at: float | None = None
        self.saved_to: str | None = None

        # client-side receipt view
        self.client_receipt: dict | None = None
        self.client_receipt_raw_bytes: int | None = None
        self.client_receipt_at: float | None = None
        self.client_receipt_in_time: bool | None = None
        self.client_receipt_verified: bool | None = None
        self.client_receipt_stream_id: int | None = None
        self.client_receipt_error: str | None = None
        self.confirmation_sent = False
        self.confirmation_stream_id: int | None = None

        # outcome
        self.upload_result: str | None = None   # success | timeout | error
        self.upload_reason: str | None = None
        self.decided_at: float | None = None

        # packet counters, endpoints' own view
        self.server_rx = {"A": 0, "B": 0}
        self.client_rx = {"A": 0, "B": 0}

        # migration outcome
        self.switch_result: str | None = None   # success | failed | skipped | aborted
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

        self._tasks: set[asyncio.Task] = set()

    # -- helpers ------------------------------------------------------------

    def log(self, msg: str) -> None:
        t = (time.monotonic() - self.t0) * 1000
        self.timeline.append({"t_ms": round(t, 1), "event": msg})
        logger.info("drill %s +%.1fms %s", self.drill_id, t, msg)

    def ms(self, when: float | None) -> float | None:
        return round((when - self.t0) * 1000, 1) if when is not None else None

    def count_server_rx(self, path: str | None) -> None:
        if path in self.server_rx:
            self.server_rx[path] += 1

    def count_client_rx(self, path: str | None) -> None:
        if path in self.client_rx:
            self.client_rx[path] += 1

    def add_task(self, task: asyncio.Task) -> None:
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def cancel_tasks(self) -> None:
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    # -- outcome decisions ---------------------------------------------------

    def _decide(self, result: str, reason: str) -> None:
        if self.upload_result is not None:
            self.log(f"ignoring later upload outcome {result!r}: already decided")
            return
        self.upload_result = result
        self.upload_reason = reason
        self.decided_at = time.monotonic()
        self.log(f"upload result decided: {result} ({reason})")
        self.upload_decided.set()

    def decide_timeout(self, reason: str) -> None:
        self._decide("timeout", reason)

    def decide_error(self, reason: str) -> None:
        self._decide("error", reason)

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
            self.completed_at = time.monotonic()
            self.completed.set()

    def build_receipt(self, server_active_path: str | None) -> bytes:
        """Build the receipt (回执) payload.  This only *describes* the upload;
        the product is not written until the client confirms the receipt."""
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
        }
        return json.dumps(self.receipt_payload).encode()

    def note_receipt_sent(self) -> None:
        self.receipt_sent_at = time.monotonic()
        self.receipt_sent_in_time = self.receipt_sent_at <= self.deadline_at

    def on_receipt_confirmation(self, ack: dict) -> None:
        """Server side: the client says it received + verified the receipt.

        Publication happens *only* here, and only when the whole chain is
        timely and consistent.
        """
        now = time.monotonic()
        self.confirmation_received = True
        self.confirmation_payload = ack
        self.confirmation_at = now
        self.ack_seen.set()

        confirmed = ack.get("confirmed") is True
        timely = now <= self.confirm_deadline_at
        self.confirmation_in_time = timely

        problems: list[str] = []
        if not confirmed:
            problems.append(f"client did not confirm ({ack.get('reason', 'unknown')})")
        if ack.get("drill_id") != self.drill_id:
            problems.append("drill id mismatch")
        if ack.get("receipt_within_deadline") is not True:
            problems.append("client received the receipt after the deadline")
        if ack.get("sha256") != self.expected_sha256:
            problems.append("client-verified SHA-256 does not match")
        if ack.get("bytes") != self.size:
            problems.append(f"client-verified size != {self.size}")
        if self.receipt_sent_in_time is not True:
            problems.append("server sent the receipt after the deadline")
        if not timely:
            problems.append(
                f"confirmation arrived after the confirmation grace "
                f"({self.params.confirm_grace_ms} ms)"
            )
        if self.body_received != self.size:
            problems.append(f"server has {self.body_received}/{self.size} bytes")
        if self.sha.hexdigest() != self.expected_sha256:
            problems.append("server-side SHA-256 does not match")
        if confirmed and not problems and not self.published:
            self.publish()
            if not self.published:
                problems.append("product could not be published")

        if self.published:
            self._decide(
                "success",
                "receipt received on the original upload stream and SHA-256 verified "
                "by the client within the drill deadline; product published",
            )
            return

        if confirmed:
            reason = "receipt could not be confirmed for publication: " + "; ".join(
                problems
            )
        else:
            reason = "receipt was not confirmed for publication: " + "; ".join(problems)
        self.log(reason)
        self.decide_timeout(reason)

    def publish(self) -> bool:
        """Atomically write this round's product into the data volume.

        Only called after a timely client confirmation.  Existing files in the
        volume (including previous rounds' products) are never touched.
        """
        if self.published:
            return True
        if self.body_received != self.size:
            self.log(
                f"not publishing: server has {self.body_received}/{self.size} bytes"
            )
            return False
        digest = self.sha.hexdigest()
        if digest != self.expected_sha256:
            self.log("not publishing: server-side SHA-256 mismatch")
            return False
        assert self.expected_sha256 is not None
        os.makedirs(self.core.data_dir, exist_ok=True)
        final_path = os.path.join(self.core.data_dir, self.file_name)
        tmp_path = f"{final_path}.tmp-{uuid.uuid4().hex[:8]}"
        try:
            with open(tmp_path, "wb") as f:
                f.write(self.body)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, final_path)
        except OSError as exc:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
            self.log(f"publishing failed: {exc!r}")
            return False
        self.published = True
        self.published_at = time.monotonic()
        self.saved_to = final_path
        self.log(
            f"product published for this round: {final_path} "
            f"({self.body_received} bytes, sha256 {digest[:16]}…)"
        )
        return True

    # -- final report ----------------------------------------------------------

    def result(self) -> dict:
        core = self.core
        receipt = self.client_receipt or self.receipt_payload or {}
        received_sha = receipt.get("sha256")
        upload_result = self.upload_result or ("error" if self.error else "timeout")
        upload_reason = self.upload_reason or self.error or "upload was not confirmed"
        if self.switch_result is None:
            self.switch_result = "aborted"
            self.switch_reason = (
                self.switch_reason or "drill ended before the path switch reached a decision"
            )
        return {
            "drill_id": self.drill_id,
            # the two independent outcomes requested by the operator
            "upload_result": upload_result,
            "switch_result": self.switch_result,
            "upload": {
                "result": upload_result,
                "reason": upload_reason,
                "deadline_ms": round(self.params.overall_timeout_s * 1000, 1),
                "confirm_grace_ms": self.params.confirm_grace_ms,
                "receipt_delay_ms": self.params.receipt_delay_ms,
                "receipt_received": self.client_receipt is not None,
                "receipt_received_ms": self.ms(self.client_receipt_at),
                "receipt_stream_id": self.client_receipt_stream_id,
                "receipt_within_deadline": self.client_receipt_in_time,
                "receipt_verified": self.client_receipt_verified,
                "receipt_error": self.client_receipt_error,
                "verification": {
                    "expected_sha256": self.expected_sha256,
                    "receipt_sha256": received_sha,
                    "sha256_match": (
                        received_sha == self.expected_sha256
                        if received_sha is not None
                        else False
                    ),
                    "bytes_expected": self.size,
                    "bytes_in_receipt": receipt.get("bytes"),
                },
                "confirmation_sent": self.confirmation_sent,
                "confirmation_stream_id": self.confirmation_stream_id,
                "confirmation_received_by_server": self.confirmation_received,
                "confirmation_at_ms": self.ms(self.confirmation_at),
                "confirmation_within_grace": self.confirmation_in_time,
                "decided_at_ms": self.ms(self.decided_at),
                "server_receipt_sent_ms": self.ms(self.receipt_sent_at),
                "server_receipt_sent_within_deadline": self.receipt_sent_in_time,
                "published": self.published,
                "published_at_ms": self.ms(self.published_at),
                "published_path": self.saved_to,
            },
            "switch": {
                "result": self.switch_result,
                "reason": self.switch_reason,
                "client_migrated_to_backup_path": self.client_migrated,
                "path_a_closed": self.path_a_closed,
                "bytes_received_when_path_a_closed": self.bytes_when_a_closed,
                "body_bytes_via": {
                    "path_a": self.body_via["A"],
                    "path_b": self.body_via["B"],
                },
            },
            "switch_reason": self.switch_reason,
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
                "published": self.published,
                "sha256_expected": self.expected_sha256,
                "sha256_received": received_sha,
                # a product exists only when published; a matching late receipt
                # is reported under upload.verification instead
                "sha256_match": (
                    self.published
                    and received_sha == self.expected_sha256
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
            # Hard watchdog only guards against a hung event loop; it is not the
            # upload deadline.  Results are decided by the session itself.
            hard_timeout = (
                params.overall_timeout_s
                + params.confirm_grace_ms / 1000
                + params.receipt_delay_ms / 1000
                + LATE_RECEIPT_WAIT_CAP_S
                + 10.0
            )
            try:
                await asyncio.wait_for(self._run_inner(session), timeout=hard_timeout)
            except asyncio.TimeoutError:
                session.error = f"drill hard watchdog fired after {hard_timeout:.1f}s"
                session.log(session.error)
                session.decide_timeout(session.error)
            except Exception as exc:  # noqa: BLE001 - report anything as a drill error
                session.error = f"{type(exc).__name__}: {exc}"
                session.log(f"drill error: {session.error}")
                session.decide_error(session.error)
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
        session.log(
            f"relays reset; backup path one-way cut mode: {p.backup_cut}; "
            f"upload deadline {p.overall_timeout_s:.1f}s "
            f"(+{p.confirm_grace_ms} ms confirmation grace)"
        )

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

        sender: asyncio.Task | None = None
        watcher: asyncio.Task | None = None
        receiver: asyncio.Task | None = None
        watcher_settled = False
        async with connect(
            self.relay_a_addr[0],
            self.relay_a_addr[1],
            configuration=client_config,
            create_protocol=partial(DrillClientProtocol, core=self),
        ) as client:
            session.client_odcid = client._quic.original_destination_connection_id.hex()
            stream_id = client._quic.get_next_available_stream_id()
            session.stream_id = stream_id
            client.upload_stream_id = stream_id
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

            sender = asyncio.create_task(
                self._send_body(client, stream_id, data, session)
            )
            watcher = asyncio.create_task(self._migration_watcher(client, session))
            receiver = asyncio.create_task(self._receive_receipt(client, session))
            try:
                await self._await_upload_decision(session)
            finally:
                # Stop producing new body bytes first; the upload outcome is
                # already decided and pacing is no longer meaningful.
                if sender is not None and not sender.done():
                    sender.cancel()
                    await asyncio.gather(sender, return_exceptions=True)
                # Let the watcher record its own final state (the switch result
                # is decided independently of the upload result).  The bound is
                # generous enough for a pending backup probe to time out.
                if watcher is not None:
                    try:
                        await asyncio.wait_for(
                            asyncio.shield(watcher),
                            timeout=p.settle_ms / 1000
                            + p.probe_timeout_ms / 1000
                            + 4.0,
                        )
                        watcher_settled = True
                    except (asyncio.TimeoutError, asyncio.CancelledError):
                        if not watcher.done():
                            watcher.cancel()
                            await asyncio.gather(watcher, return_exceptions=True)
                    except Exception:  # noqa: BLE001
                        watcher_settled = True
                # The upload outcome is already decided and must not move; the
                # late-receipt observation only enriches the report.
                if session.upload_result == "timeout":
                    await self._observe_late_receipt(session, receiver)
                if receiver is not None and not receiver.done():
                    receiver.cancel()
                if receiver is not None:
                    await asyncio.gather(receiver, return_exceptions=True)
                await session.cancel_tasks()
            if not watcher_settled and session.switch_result in (None, "aborted"):
                session.log(
                    "path switch did not reach a decision before the drill closed; "
                    "the backup path probe was still pending"
                )
            session.client_active_path_end = self.path_name_for(
                norm_addr(client._quic._network_paths[0].addr)
            )

    async def _await_upload_decision(self, session: DrillSession) -> None:
        """Wait for the confirmation (or for the upload deadline to pass).

        The deadline only governs the upload outcome.  Once a result is set it
        is never revisited by pacing, settlement or teardown.
        """
        remaining = session.confirm_deadline_at - time.monotonic()
        if remaining > 0:
            try:
                await asyncio.wait_for(session.upload_decided.wait(), timeout=remaining)
            except asyncio.TimeoutError:
                pass
        if session.upload_result is None:
            session.decide_timeout(
                f"upload timed out: no client-confirmed receipt within "
                f"{session.params.overall_timeout_s:.1f}s "
                f"(+{session.params.confirm_grace_ms} ms confirmation grace)"
            )

    async def _observe_late_receipt(
        self,
        session: DrillSession,
        receiver: asyncio.Task | None,
    ) -> None:
        """After a timeout decision, watch briefly for a late receipt so the
        report can state what would have been (but was not) published.

        This can only record evidence; it never changes ``upload_result`` and
        never publishes.
        """
        if receiver is None:
            return
        p = session.params
        if session.upload_result != "timeout":
            return
        # A receipt is only possible if the server has the whole file.  If the
        # server already finished at the deadline, the receipt is at most the
        # confirmation grace late (or a planned receipt_delay late); otherwise
        # the completion itself is late, so there is nothing to observe.
        if session.client_receipt is not None or not session.completed.is_set():
            return
        assert session.completed_at is not None
        completed_late = session.completed_at > session.deadline_at
        if completed_late:
            # The server only got the whole file after the deadline; the
            # receipt cannot be earlier than the completion.
            planned = session.completed_at + p.receipt_delay_ms / 1000
        else:
            # The receipt may still be in flight (a planned delay, or a little
            # network latency) and/or the confirmation round trip may run past
            # the grace window.
            planned = max(
                session.completed_at + p.receipt_delay_ms / 1000,
                session.confirm_deadline_at,
            )
        budget = max(0.0, planned + 0.5 - time.monotonic())
        budget = min(budget, LATE_RECEIPT_WAIT_CAP_S)
        session.log(
            f"upload already reported as timeout; observing for a late receipt "
            f"(up to {budget:.1f}s)"
        )
        try:
            await asyncio.wait_for(asyncio.shield(receiver), timeout=budget)
        except asyncio.TimeoutError:
            session.log("no late receipt observed before the observation window closed")
            return
        except Exception as exc:  # noqa: BLE001 - receiver already recorded it
            session.log(f"late-receipt observation ended: {type(exc).__name__}: {exc}")
            return
        # give the server a moment to see the client's late notice
        try:
            await asyncio.wait_for(session.ack_seen.wait(), timeout=0.5)
        except asyncio.TimeoutError:
            pass
        if session.client_receipt is not None:
            session.log("late receipt observed; it did NOT publish a product")

    async def _receive_receipt(
        self, client: DrillClientProtocol, session: DrillSession
    ) -> None:
        """Receive the receipt from the original upload stream and verify it."""
        try:
            raw = await client.receipt_done
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - connection closed early etc.
            session.client_receipt_error = f"{type(exc).__name__}: {exc}"
            session.log(f"no receipt received: {session.client_receipt_error}")
            # A timed-out upload with no receipt needs no confirmation; tell
            # the server so it does not keep the data around for publication.
            if session.completed.is_set() and not session.confirmation_sent:
                try:
                    ack = {
                        "type": "receipt_ack",
                        "drill_id": session.drill_id,
                        "confirmed": False,
                        "reason": "no_receipt",
                        "receipt_within_deadline": False,
                    }
                    session.confirmation_stream_id = client.send_confirmation(ack)
                    session.confirmation_sent = True
                    session.log(
                        "no receipt arrived; sent non-confirmation so nothing is "
                        "published"
                    )
                except Exception:  # noqa: BLE001 - connection already gone
                    pass
            return

        arrived_at = client.receipt_arrived_at or time.monotonic()
        session.client_receipt_at = arrived_at
        session.client_receipt_raw_bytes = len(raw)
        session.client_receipt_stream_id = client.receipt_stream_id
        session.client_receipt_in_time = arrived_at <= session.deadline_at

        parse_error: str | None = None
        payload: dict | None = None
        try:
            parsed = json.loads(raw.decode("utf-8"))
            if isinstance(parsed, dict):
                payload = parsed
            else:
                parse_error = "receipt is not a JSON object"
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            parse_error = f"receipt is not valid JSON: {exc}"

        checks: list[str] = []
        if payload is None:
            checks.append(parse_error or "receipt missing")
        else:
            if payload.get("type") != "receipt":
                checks.append("type != receipt")
            if payload.get("drill_id") != session.drill_id:
                checks.append("drill id mismatch")
            if payload.get("bytes") != session.size:
                checks.append(
                    f"bytes {payload.get('bytes')!r} != {session.size}"
                )
            if payload.get("sha256") != session.expected_sha256:
                checks.append("SHA-256 mismatch")
            if payload.get("sha256_match") is not True:
                checks.append("server did not confirm SHA-256 match")
        verified = not checks
        session.client_receipt = payload
        session.client_receipt_verified = verified
        if payload is None:
            session.client_receipt = {"type": "unparsed", "raw_bytes": len(raw)}

        if verified and session.client_receipt_in_time:
            session.log(
                "receipt received in full on the original upload stream "
                f"(stream {client.receipt_stream_id}) within the deadline; "
                "SHA-256 verified; confirming to the server"
            )
            ack = {
                "type": "receipt_ack",
                "drill_id": session.drill_id,
                "confirmed": True,
                "sha256": payload.get("sha256"),
                "bytes": payload.get("bytes"),
                "receipt_within_deadline": True,
                "verified": True,
                "receipt_arrived_ms": session.ms(arrived_at),
            }
        else:
            if not verified:
                why = "; ".join(checks) or "verification failed"
                session.log(
                    f"receipt failed verification ({why}); not confirming, "
                    "no product will be published"
                )
            else:
                session.log(
                    f"receipt arrived at +{session.ms(arrived_at)} ms, after the "
                    f"deadline (+{session.ms(session.deadline_at)} ms); "
                    "not confirming, no product will be published"
                )
            ack = {
                "type": "receipt_ack",
                "drill_id": session.drill_id,
                "confirmed": False,
                "reason": "late" if verified else "invalid",
                "verified": verified,
                "receipt_within_deadline": bool(session.client_receipt_in_time),
                "sha256": payload.get("sha256") if payload else None,
                "bytes": payload.get("bytes") if payload else None,
                "receipt_arrived_ms": session.ms(arrived_at),
            }
        session.confirmation_stream_id = client.send_confirmation(ack)
        session.confirmation_sent = True
        session.log(
            f"confirmation sent on stream {session.confirmation_stream_id} "
            f"(confirmed={ack['confirmed']})"
        )
        # A rejected receipt is reported as a timeout on "upload verification"
        # grounds (not because the deadline silently elapsed); the distinct
        # reason is preserved in upload.reason.  A timeout decided earlier
        # stays as it was.
        if not ack["confirmed"] and session.upload_result is None:
            session.decide_timeout(
                "receipt rejected by the client; no product published: "
                + "; ".join(checks)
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
        try:
            await session.half_reached.wait()
            if session.completed.is_set():
                session.switch_result = "skipped"
                session.switch_reason = (
                    "transfer finished before the half-file probe could run; "
                    "use a larger file or a slower pace_ms"
                )
                session.log(session.switch_reason)
                return
            session.log(
                f"half received -> probing backup path B (cut mode: {p.backup_cut})"
            )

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
                    + (
                        "upload had already finished on path A"
                        if session.completed.is_set()
                        else "upload continued on path A to the end"
                    )
                )
                session.log("backup path unavailable -> " + session.switch_reason)
                return

            session.log("backup path validated (PATH_RESPONSE came back via B)")
            if session.completed.is_set() and session.body_received >= session.size:
                session.switch_result = "failed"
                session.switch_reason = (
                    "backup path validated, but the upload had already finished on "
                    "path A; there was nothing left to switch (use a larger file or "
                    "a slower pace_ms)"
                )
                session.log(session.switch_reason)
                return
            baseline = session.client_rx["B"]
            client.promote_path(self.relay_b_addr)
            session.client_migrated = True
            session.log("upload switched to backup path B (same connection, same stream)")

            # wait until the backup path actually delivers body bytes and brings
            # receipts back before touching the original path; if the upload
            # finishes on path A first there is no traffic left to observe
            ok = await self._wait_until(
                lambda: (session.body_via["B"] > 0 and session.client_rx["B"] > baseline)
                or session.completed.is_set(),
                timeout=3.0,
            )
            if session.body_via["B"] <= 0:
                client.promote_path(self.relay_a_addr)
                session.client_migrated = False
                if session.completed.is_set():
                    session.switch_result = "failed"
                    session.switch_reason = (
                        "backup path validated, but the upload finished before any "
                        "body could be delivered via B; nothing was switched"
                    )
                elif not ok:
                    session.switch_result = "failed"
                    session.switch_reason = (
                        "backup path stalled right after the switch; failed back to path A"
                    )
                else:
                    session.switch_result = "failed"
                    session.switch_reason = (
                        "backup path brought no body bytes after the switch; failed "
                        "back to path A"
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
        except asyncio.CancelledError:
            if session.switch_result is None:
                session.switch_result = "aborted"
                session.switch_reason = (
                    "drill ended before the path switch reached a decision"
                )
                session.log(session.switch_reason)
            raise

    @staticmethod
    async def _wait_until(pred, timeout: float) -> bool:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            if pred():
                return True
            await asyncio.sleep(0.005)
        return pred()

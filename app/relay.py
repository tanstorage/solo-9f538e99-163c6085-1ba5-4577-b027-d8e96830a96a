"""UDP relay: one forwarding path between the drill client and the QUIC server.

Two relays are used in the drill:

    client <--UDP--> relay A <--UDP--> QUIC server      (original path)
    client <--UDP--> relay B <--UDP--> QUIC server      (backup path)

Each relay forwards datagrams in both directions and can simulate a one-way
cut ("断流") by dropping traffic in either direction.  All forwarded/dropped
datagrams are counted, which gives the per-path "实收包数" of the drill.
"""

from __future__ import annotations

import asyncio
import logging

logger = logging.getLogger("drill.relay")


class UdpRelay(asyncio.DatagramProtocol):
    def __init__(self, name: str, server_addr: tuple[str, int]) -> None:
        self.name = name
        self.server_addr = server_addr
        self.client_addr: tuple | None = None
        self.transport: asyncio.DatagramTransport | None = None
        # cut flags: up = client->server, down = server->client
        self.cut_up = False
        self.cut_down = False
        self.reset_counters()

    # -- state management -------------------------------------------------

    def reset_counters(self) -> None:
        self.up_forwarded = 0
        self.up_dropped = 0
        self.down_forwarded = 0
        self.down_dropped = 0

    def reset(self) -> None:
        """Reset counters and cuts for a new drill run."""
        self.reset_counters()
        self.cut_up = False
        self.cut_down = False
        self.client_addr = None

    def stats(self) -> dict:
        return {
            "up_forwarded": self.up_forwarded,
            "up_dropped": self.up_dropped,
            "down_forwarded": self.down_forwarded,
            "down_dropped": self.down_dropped,
            "cut_up": self.cut_up,
            "cut_down": self.cut_down,
        }

    # -- asyncio.DatagramProtocol ------------------------------------------

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = transport  # type: ignore[assignment]

    def datagram_received(self, data: bytes, addr: tuple) -> None:
        assert self.transport is not None
        if addr[0] == self.server_addr[0] and addr[1] == self.server_addr[1]:
            # server -> client ("down" direction)
            if self.client_addr is None:
                return
            if self.cut_down:
                self.down_dropped += 1
                return
            self.down_forwarded += 1
            self.transport.sendto(data, self.client_addr)
        else:
            # client -> server ("up" direction)
            self.client_addr = addr
            if self.cut_up:
                self.up_dropped += 1
                return
            self.up_forwarded += 1
            self.transport.sendto(data, self.server_addr)

    def error_received(self, exc: Exception) -> None:  # pragma: no cover
        logger.warning("relay %s error: %s", self.name, exc)

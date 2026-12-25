"""UDP socket wrapper (the single game-traffic socket of Section 4) with an optional
loss/duplication/reordering simulator for testing the reliability layer."""
from __future__ import annotations

import random
import select
import socket
import threading
from typing import Callable, Optional, Tuple

Addr = Tuple[str, int]


class Impairment:
    """Randomly drops, duplicates and delays (=> reorders) outgoing datagrams."""

    def __init__(self, loss: float = 0.0, dup: float = 0.0, reorder: float = 0.0,
                 max_delay: float = 0.15, seed: Optional[int] = None):
        self.loss, self.dup, self.reorder, self.max_delay = loss, dup, reorder, max_delay
        self._rnd = random.Random(seed)
        self._lock = threading.Lock()

    @property
    def active(self) -> bool:
        return bool(self.loss or self.dup or self.reorder)

    def transmit(self, send: Callable[[bytes, Addr], None], data: bytes, addr: Addr):
        with self._lock:
            if self._rnd.random() < self.loss:
                return
            copies = 2 if self._rnd.random() < self.dup else 1
            plan = [(self._rnd.random() < self.reorder, self._rnd.uniform(0.01, self.max_delay))
                    for _ in range(copies)]
        for delayed, delay in plan:
            if delayed:
                t = threading.Timer(delay, send, (data, addr))
                t.daemon = True
                t.start()
            else:
                send(data, addr)


class UdpSocket:
    """One UDP socket, bound to an (ephemeral by default) port, broadcast-capable.
    Used for all post-lobby channels AND as the source of lobby broadcasts, so that a lobby
    datagram's source address equals the host/port advertised in LOBBY_PRESENCE (Section 7.1)."""

    def __init__(self, bind_host: str = "0.0.0.0", port: int = 0,
                 impairment: Optional[Impairment] = None):
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        self._sock.bind((bind_host, port))
        if hasattr(socket, "SIO_UDP_CONNRESET"):  # Windows: ignore ICMP port-unreachable resets
            try:
                self._sock.ioctl(socket.SIO_UDP_CONNRESET, False)
            except OSError:
                pass
        self.local_port: int = self._sock.getsockname()[1]
        self.impairment = impairment
        self._closed = False

    def _raw_send(self, data: bytes, addr: Addr):
        if self._closed:
            return
        try:
            self._sock.sendto(data, addr)
        except OSError:
            pass  # network unreachable / socket closing: UDP is best-effort, ARQ layer recovers

    def sendto(self, data: bytes, addr: Addr):
        if self.impairment and self.impairment.active:
            self.impairment.transmit(self._raw_send, data, addr)
        else:
            self._raw_send(data, addr)

    def sendto_checked(self, data: bytes, addr: Addr):
        """Like sendto but lets OSError propagate (used by lobby to log broadcast failures)."""
        if self._closed:
            return
        if self.impairment and self.impairment.active:
            self.impairment.transmit(self._raw_send, data, addr)
        else:
            self._sock.sendto(data, addr)

    def recvfrom(self, timeout: float) -> Optional[Tuple[bytes, Addr]]:
        if self._closed:
            return None
        try:
            r, _, _ = select.select([self._sock], [], [], timeout)
            if not r:
                return None
            return self._sock.recvfrom(65535)
        except (OSError, ValueError):
            return None

    def close(self):
        self._closed = True
        try:
            self._sock.close()
        except OSError:
            pass

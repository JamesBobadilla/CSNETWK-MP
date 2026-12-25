"""Reliability layer (Section 6) and full-mesh channel management (Section 4).

One UDP socket, one Channel per remote peer. Each Channel is an independent ARQ session:
  * sequence numbers start at 1 per (sender, receiver) channel
  * sliding send window of up to SEND_WINDOW (4) unacknowledged messages
  * cumulative ACKs (Ack Number = highest sequence consumed in order), piggy-backed on outgoing
    traffic or sent as a bare ACK after T_ACK_DELAY
  * retransmission with RETRANSMIT flag, RTO doubling up to RTO_MAX, RETRY_MAX consecutive
    timeouts => the channel's SENDING direction is permanently failed (Section 6.3)
  * receiver reorder buffer + deduplication (Section 6.1 / 6.4)
  * PING/PONG are exempt from ARQ and seed the RTO estimate (Sections 8.1, 10)
"""
from __future__ import annotations

import queue
import threading
import collections
import time
from collections import OrderedDict, deque, namedtuple
from typing import Callable, Dict, List, Optional

from .bcast import COPY_TYPES, CopyChecker
from .config import RX_WINDOW, SEND_WINDOW, Timers
from .manifest import Manifest, PeerInfo
from .packet import (ARQ_EXEMPT_TYPES, BARE_ACK_TYPE, FLAG_ACK, FLAG_RETRANSMIT, LOBBY_TYPES,
                     MESSAGE_INFO, MalformedMessage, MsgType, Packet, PacketTooLarge, build,
                     decode_lenient, type_name, unpack_header)
from .transport import UdpSocket
from .verbose import VerboseLogger, log as default_log

Delivered = namedtuple("Delivered", "peer_id msg_type payload seq")


class _Outstanding:
    __slots__ = ("seq", "msg_type", "payload", "sent_at", "retransmitted")

    def __init__(self, seq, msg_type, payload, sent_at):
        self.seq, self.msg_type, self.payload = seq, msg_type, payload
        self.sent_at, self.retransmitted = sent_at, False


class Channel:
    """Reliable message channel to ONE remote peer (Section 4 / 6)."""

    def __init__(self, mesh: "PeerMesh", peer: PeerInfo):
        self.mesh = mesh
        self.peer = peer
        self.peer_id = peer.peer_id
        self.addr = peer.addr
        t = mesh.timers
        # sending side
        self.next_seq = 1
        self.highest_sent = 0
        self.acked = 0                      # highest cumulative ack received
        self.inflight: "OrderedDict[int, _Outstanding]" = OrderedDict()
        self.queue: deque = deque()         # (msg_type, payload) waiting for window space
        self.base_rto = t.rto_init          # RTO after a successful ACK (RTT-seeded when known)
        self.rto = t.rto_init
        self.timeouts = 0                   # consecutive timeouts without ACK progress
        self.deadline: Optional[float] = None
        self.failed = False
        # receiving side
        self.rx_next = 1                    # next in-order sequence expected
        self.rx_buf: Dict[int, tuple] = {}
        self.ack_due: Optional[float] = None
        # RTT estimate (RFC 6298 style)
        self.srtt: Optional[float] = None
        self.rttvar: Optional[float] = None
        self.last_ping = float("-inf")
        self.last_pong_rtt: Optional[float] = None
        self.pong_echoes = collections.deque(maxlen=64)   # echo_sent_at_ms of every PONG received (matching PING/PONG)
        self.last_heard = float("-inf")     # monotonic time of the last datagram received from this peer
        # counters
        self.stats = dict(sent=0, retransmits=0, dups=0, acks_sent=0, delivered=0)

    # ------------------------------------------------------------------ utils
    @property
    def label(self) -> str:
        return f"peer {self.peer_id} '{self.peer.display_name}' {self.addr[0]}:{self.addr[1]}"

    def _ack_fields(self):
        ack = self.rx_next - 1
        return ack, (FLAG_ACK if ack > 0 else 0)

    def _transmit(self, msg_type: int, seq: int, payload: Optional[dict], extra_flags: int = 0,
                  piggyback: bool = True, note: str = ""):
        ack, aflag = self._ack_fields() if piggyback else (0, 0)
        flags = extra_flags | aflag
        if payload is None:
            flags |= FLAG_ACK   # bare ACK
        data, pkt = build(msg_type, self.mesh.session_id, self.mesh.my_peer_id, payload,
                          seq=seq, ack=ack, flags=flags, validate=False)
        if piggyback and aflag:
            self.ack_due = None    # this datagram carries our pending ACK (Section 6.2)
        self.mesh.log.packet("SEND", pkt, self.label, note)
        self.mesh.sock.sendto(data, self.addr)

    # ---------------------------------------------------------------- sending
    def send_reliable(self, msg_type: int, payload: dict, now: float) -> bool:
        if self.failed:
            self.mesh.log.info("CHANNEL", f"DROPPED {type_name(msg_type)}: channel to {self.label} "
                                          f"has permanently failed (Section 6.3)")
            return False
        self.queue.append((msg_type, payload))
        self._fill_window(now)
        return True

    def send_unreliable(self, msg_type: int, payload: dict):
        """seq=0, never retransmitted or ACKed (PING/PONG/DISCONNECT)."""
        piggy = msg_type not in ARQ_EXEMPT_TYPES
        self._transmit(msg_type, 0, payload, piggyback=piggy)

    def _fill_window(self, now: float):
        while self.queue and len(self.inflight) < SEND_WINDOW and not self.failed:
            msg_type, payload = self.queue.popleft()
            seq = self.next_seq
            self.next_seq += 1
            self.highest_sent = seq
            self.inflight[seq] = _Outstanding(seq, msg_type, payload, now)
            if self.deadline is None:
                self.deadline = now + self.rto
            self.stats["sent"] += 1
            self._transmit(msg_type, seq, payload)

    def send_bare_ack(self):
        self.stats["acks_sent"] += 1
        self._transmit(BARE_ACK_TYPE, 0, None)
        self.ack_due = None

    # --------------------------------------------------------------- receiving
    def on_packet(self, hdr, payload: Optional[dict], err: Optional[MalformedMessage], now: float):
        self.last_heard = now
        if hdr.flags & FLAG_ACK:
            self._process_ack(hdr.ack, now)
        t = hdr.type
        if t == MsgType.PING:
            if err:
                return self.mesh._malformed(self.peer_id, err)
            self.send_unreliable(MsgType.PONG, {"echo_sent_at_ms": payload["sent_at_ms"]})
            return
        if t == MsgType.PONG:
            if err:
                return self.mesh._malformed(self.peer_id, err)
            self.pong_echoes.append(payload["echo_sent_at_ms"])
            rtt = (int(time.monotonic() * 1000) - payload["echo_sent_at_ms"]) / 1000.0
            if 0 <= rtt < 60:
                self.last_pong_rtt = rtt
                self._rtt_sample(rtt)
                self.mesh.log.info("CHANNEL", f"RTT to {self.label}: {rtt * 1000:.1f} ms "
                                              f"-> RTO {self.base_rto * 1000:.0f} ms")
            self.mesh._on_pong(self.peer_id, rtt)
            return
        if payload is None and err is None:
            return                      # bare ACK: nothing more to do
        if hdr.seq == 0:                # best-effort message (DISCONNECT): no ARQ bookkeeping
            if err:
                return self.mesh._malformed(self.peer_id, err)
            self.mesh.inbox.put(Delivered(self.peer_id, hdr.type, payload, 0))
            return
        # ---- reliable message -------------------------------------------------
        seq = hdr.seq
        if seq < self.rx_next or seq in self.rx_buf:
            self.stats["dups"] += 1     # Section 6.4: re-ACK but never deliver twice
            self.mesh.log.info("CHANNEL", f"duplicate seq={seq} from {self.label}: re-ACK, not delivered")
            self.send_bare_ack()
            return
        if seq >= self.rx_next + RX_WINDOW:
            self.mesh.log.info("WARN", f"seq={seq} from {self.label} outside receive window, dropped")
            return
        if err:
            self.mesh._malformed(self.peer_id, err)   # consume the seq so the sender does not stall
        self.rx_buf[seq] = (hdr.type, payload if not err else None)
        while self.rx_next in self.rx_buf:            # release strictly in sequence order
            typ, pl = self.rx_buf.pop(self.rx_next)
            if pl is not None:
                self.stats["delivered"] += 1
                self.mesh.copy_checker.note(self.peer_id, typ, pl, via_broadcast=False)
                self.mesh.inbox.put(Delivered(self.peer_id, typ, pl, self.rx_next))
            self.rx_next += 1
        if self.ack_due is None:
            self.ack_due = now + self.mesh.timers.t_ack_delay

    def _process_ack(self, ack: int, now: float):
        if ack <= self.acked or ack > self.highest_sent:
            return                      # duplicate or bogus ACK
        sample = None
        for s in [s for s in self.inflight if s <= ack]:
            o = self.inflight.pop(s)
            if not o.retransmitted:     # Karn's algorithm: never sample retransmitted segments
                sample = now - o.sent_at
        self.acked = ack
        self.timeouts = 0
        if sample is not None:
            self._rtt_sample(sample)
        self.rto = self.base_rto        # successful ACK resets the (backed-off) RTO
        self.deadline = (now + self.rto) if self.inflight else None
        self._fill_window(now)

    def _rtt_sample(self, r: float):
        t = self.mesh.timers
        if self.srtt is None:
            self.srtt, self.rttvar = r, r / 2
        else:
            self.rttvar = 0.75 * self.rttvar + 0.25 * abs(self.srtt - r)
            self.srtt = 0.875 * self.srtt + 0.125 * r
        est = self.srtt + max(4 * self.rttvar, 0.01) + t.t_ack_delay
        self.base_rto = min(max(est, t.rto_min), t.rto_max)   # RTT-seeded RTO (Section 10)
        if not self.inflight:
            self.rto = self.base_rto

    # ------------------------------------------------------------------ timers
    def tick(self, now: float):
        t = self.mesh.timers
        if self.ack_due is not None and now >= self.ack_due:
            self.send_bare_ack()
        if not self.failed:
            if t.ping_interval and now - self.last_ping >= t.ping_interval:
                self.ping(now)
            if self.inflight and self.deadline is not None and now >= self.deadline:
                self._on_timeout(now)

    def ping(self, now: Optional[float] = None):
        self.last_ping = time.monotonic() if now is None else now
        sent = int(time.monotonic() * 1000)
        self.send_unreliable(MsgType.PING, {"sent_at_ms": sent})
        return sent

    def _on_timeout(self, now: float):
        self.timeouts += 1
        if self.timeouts >= self.mesh.timers.retry_max:
            return self._fail()
        self.rto = min(self.rto * 2, self.mesh.timers.rto_max)     # exponential backoff
        for o in self.inflight.values():
            o.retransmitted = True
            self.stats["retransmits"] += 1
            self._transmit(o.msg_type, o.seq, o.payload, extra_flags=FLAG_RETRANSMIT,
                           note=f"[RETRANSMIT timeout#{self.timeouts} next-RTO={self.rto * 1000:.0f}ms]")
        self.deadline = now + self.rto

    def _fail(self):
        """RETRY_MAX consecutive timeouts: permanently stop sending on this channel (Section 6.3).
        This does NOT mark the remote peer DISCONNECTED; that needs Section 11.3 consensus."""
        self.failed = True
        self.inflight.clear()
        self.queue.clear()
        self.deadline = None
        self.mesh.log.info("CHANNEL", f"CHANNEL FAILED: {self.mesh.timers.retry_max} consecutive timeouts "
                                      f"to {self.label}; no further delivery attempts (Section 6.3)")
        self.mesh._on_channel_failed(self.peer_id)

    @property
    def idle(self) -> bool:
        return self.failed or (not self.inflight and not self.queue)


class PeerMesh:
    """Owns the receive loop for the single game socket and demultiplexes datagrams to Channels
    by (Session ID, Sender Peer ID)."""

    PENDING_LIMIT = 512

    def __init__(self, sock: UdpSocket, session_id: bytes, timers: Optional[Timers] = None,
                 logger: VerboseLogger = default_log,
                 on_channel_failed: Optional[Callable[[int], None]] = None,
                 on_protocol_error: Optional[Callable[[str, Optional[int], str], None]] = None):
        self.sock = sock
        self.session_id = session_id
        self.timers = timers or Timers()
        self.log = logger
        self.my_peer_id = 0
        self.channels: Dict[int, Channel] = {}
        self.inbox: "queue.Queue[Delivered]" = queue.Queue()
        self.on_channel_failed = on_channel_failed
        self.on_protocol_error = on_protocol_error      # (code, peer_id|None, detail)
        self.on_pong: Optional[Callable[[int, float], None]] = None
        self.bcast_to = None                            # (broadcast addr, LOBBY_PORT): enables the Section 4 broadcast copy
        self.equivocations: "collections.deque" = collections.deque()      # (peer_id, detail), drained by the engines
        self.copy_checker = CopyChecker(lambda pid, d: self.equivocations.append((pid, d)))
        self._pending: List[tuple] = []                 # datagrams that arrived before the manifest
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    # -------------------------------------------------------------- lifecycle
    def start(self):
        self._thread = threading.Thread(target=self._run, name="7wd-mesh", daemon=True)
        self._thread.start()

    def close(self):
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=1.0)

    def set_manifest(self, manifest: Manifest):
        """Create one Channel per other peer, then replay datagrams that arrived early."""
        with self._lock:
            self.my_peer_id = manifest.my_peer_id
            for p in manifest.others():
                self.channels[p.peer_id] = Channel(self, p)
            pending, self._pending = self._pending, []
            now = time.monotonic()
            for data, addr in pending:
                self._on_datagram(data, addr, now)

    def remove_peer(self, peer_id: int):
        """Forget a peer (used once it is globally DISCONNECTED, Section 11.3)."""
        with self._lock:
            self.channels.pop(peer_id, None)

    # ------------------------------------------------------------------ I/O
    def _run(self):
        while not self._stop.is_set():
            item = self.sock.recvfrom(0.01)
            with self._lock:
                now = time.monotonic()
                if item:
                    self._on_datagram(item[0], item[1], now)
                for ch in list(self.channels.values()):
                    ch.tick(now)

    def _on_datagram(self, data: bytes, addr, now: float):
        try:
            hdr, payload, err = decode_lenient(data)
        except MalformedMessage as e:
            self.log.info("RECV", f"MALFORMED datagram from {addr[0]}:{addr[1]} ({len(data)} bytes): {e.detail}")
            return self._malformed(None, e)
        if hdr.session_id != self.session_id:
            self.log.info("RECV", f"ignored {type_name(hdr.type)} from {addr[0]}:{addr[1]}: other session")
            return
        if hdr.type in LOBBY_TYPES:
            return                                   # lobby traffic never belongs on a game channel
        if not self.channels:                        # manifest not installed yet: hold it
            if len(self._pending) < self.PENDING_LIMIT:
                self._pending.append((data, addr))
            return
        ch = self.channels.get(hdr.sender_id)
        if ch is None:
            self.log.info("RECV", f"ignored {type_name(hdr.type)} from unknown sender "
                                  f"0x{hdr.sender_id:04X} @ {addr[0]}:{addr[1]}")
            return
        self.log.packet("RECV", Packet(hdr, payload), ch.label,
                        note=("[RETRANSMIT]" if hdr.flags & FLAG_RETRANSMIT else "") +
                             (f" [INVALID PAYLOAD: {err.detail}]" if err else ""))
        ch.on_packet(hdr, payload, err, now)

    def _malformed(self, peer_id: Optional[int], err: MalformedMessage):
        self.log.info("ERROR", f"MALFORMED_MESSAGE from peer {peer_id}: {err.detail}")
        if self.on_protocol_error:
            self.on_protocol_error("MALFORMED_MESSAGE", peer_id, err.detail)

    def _on_channel_failed(self, peer_id: int):
        if self.on_channel_failed:
            self.on_channel_failed(peer_id)

    def _on_pong(self, peer_id: int, rtt: float):
        if self.on_pong:
            self.on_pong(peer_id, rtt)

    # ------------------------------------------------------------------- API
    def send(self, peer_id: int, msg_type: int, payload: dict) -> bool:
        """Directed send over one channel. Uses ARQ for reliable types, seq=0 otherwise."""
        if msg_type in LOBBY_TYPES:
            raise ValueError("LOBBY_* messages are not sent over game channels")
        from .packet import validate_payload
        validate_payload(msg_type, payload)           # never put a malformed message on the wire
        self._check_size(msg_type, payload)
        with self._lock:
            ch = self.channels.get(peer_id)
            if ch is None:
                return False
            if MESSAGE_INFO[msg_type][1] == "yes":
                return ch.send_reliable(msg_type, payload, time.monotonic())
            if ch.failed and msg_type not in ARQ_EXEMPT_TYPES:
                return False
            ch.send_unreliable(msg_type, payload)
            return True

    def broadcast(self, msg_type: int, payload: dict, exclude=()) -> List[int]:
        """Broadcast = N-1 individually addressed sends (Section 4). Returns peers sent to."""
        sent = []
        for pid in sorted(self.channels):
            if pid in exclude:
                continue
            if self.send(pid, msg_type, payload):
                sent.append(pid)
        if sent and self.bcast_to and msg_type in COPY_TYPES:
            self._send_copy(msg_type, payload)
        return sent

    def _send_copy(self, msg_type: int, payload: dict):
        """Section 4: the same message once, byte-identical, to the local broadcast address (equivocation check)."""
        try:
            data, pkt = build(msg_type, self.session_id, self.my_peer_id, payload, 0, 0, 0)
            self.log.packet("SEND", pkt, "BROADCAST COPY %s:%d" % self.bcast_to, "(Section 4 / 12.7 cross-check copy)")
            self.sock.sendto(data, self.bcast_to)
        except (PacketTooLarge, OSError):
            pass

    def on_broadcast_copy(self, peer_id: int, msg_type: int, payload: dict):
        if peer_id in self.channels:
            self.log.info("RECV", "BROADCAST COPY of %s from peer %d (Section 4 cross-check)" % (MsgType(msg_type).name, peer_id))
            self.copy_checker.note(peer_id, msg_type, payload, via_broadcast=True)

    def send_best_effort(self, msg_type: int, payload: dict, copies: int = 2) -> None:
        """Best-effort broadcast (DISCONNECT, Section 8.1): no ARQ; duplicated for loss resilience."""
        with self._lock:
            for ch in self.channels.values():
                for _ in range(copies):
                    ch.send_unreliable(msg_type, payload)

    def _check_size(self, msg_type, payload):
        try:
            build(msg_type, self.session_id, max(self.my_peer_id, 1), payload, validate=False)
        except PacketTooLarge:
            raise

    def recv(self, timeout: Optional[float] = None) -> Optional[Delivered]:
        try:
            return self.inbox.get(timeout=timeout)
        except queue.Empty:
            return None

    def ping(self, peer_id: int) -> bool:
        with self._lock:
            ch = self.channels.get(peer_id)
            if ch is None:
                return False
            ch.ping()
            return True

    def ping_ms(self, peer_id: int) -> Optional[int]:
        """PING a peer and return the sent_at_ms stamp its matching PONG will echo (None: no such channel)."""
        with self._lock:
            ch = self.channels.get(peer_id)
            return None if ch is None else ch.ping()

    def pong_received(self, peer_id: int, sent_at_ms: int) -> bool:
        ch = self.channels.get(peer_id)
        return ch is not None and sent_at_ms in ch.pong_echoes

    def drain(self, timeout: float = 5.0) -> bool:
        """Block until every channel has nothing unacknowledged or queued (or has failed)."""
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            with self._lock:
                if all(ch.idle for ch in self.channels.values()):
                    return True
            time.sleep(0.01)
        return False

    def status(self) -> List[str]:
        out = []
        with self._lock:
            for pid in sorted(self.channels):
                ch = self.channels[pid]
                rtt = f"{ch.srtt * 1000:.1f}ms" if ch.srtt is not None else "n/a"
                out.append(f"peer {pid} '{ch.peer.display_name}' {ch.addr[0]}:{ch.addr[1]} "
                           f"{'FAILED' if ch.failed else 'ok'} srtt={rtt} rto={ch.rto * 1000:.0f}ms "
                           f"inflight={len(ch.inflight)} queued={len(ch.queue)} "
                           f"sent={ch.stats['sent']} rtx={ch.stats['retransmits']} "
                           f"dups={ch.stats['dups']} delivered={ch.stats['delivered']}")
        return out

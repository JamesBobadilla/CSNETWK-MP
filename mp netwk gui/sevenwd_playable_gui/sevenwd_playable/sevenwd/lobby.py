"""Lobby Phase (RFC 7WD-1 Sections 7.1 - 7.4).

Peers find each other by broadcasting LOBBY_PRESENCE on LOBBY_PORT, converge on identical
Lobby Rosters, agree to start through LOBBY_START_VOTE / LOBBY_START_ACK, and each locally derives
the same Session Manifest. No peer is a matchmaker.

Lobby datagrams are UNRELIABLE (Section 8.1): no sequence numbers (seq=0), Sender Peer ID = 0xFFFF.
They are SENT from the peer's game socket (so the datagram's source address == the host/port in its
LOBBY_PRESENCE; that is how an anonymous LOBBY_START_ACK is attributed to a lobby_peer_id) and
RECEIVED on a separate socket bound to LOBBY_PORT.
"""
from __future__ import annotations

import hashlib
import secrets
import select
import socket
import threading
import time
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Set

from .config import (DEFAULT_BROADCAST, LOBBY_PORT, LOBBY_SENDER_ID, MAX_PLAYERS, MIN_PLAYERS,
                     Timers)
from .manifest import Manifest, PeerInfo
from .packet import (LOBBY_TYPES, MalformedMessage, MsgType, Packet, build, decode_lenient,
                     type_name)
from .verbose import VerboseLogger, log as default_log

IDLE, LISTENING, SEARCHING, CLOSED = "IDLE", "LISTENING", "LOBBY_SEARCHING", "CLOSED"
MAX_ROSTER_ENTRIES = 64     # flood guard (Section 12.5 mitigation, MAY)


class RoomFullError(Exception):
    """The room already has max_players peers; pick a different room code (Section 7.4)."""


def lobby_id_from_room(room_code: str) -> bytes:
    """lobby_id = SHA256(room_code)[0:16] (Section 7.2). Doubles as session_id."""
    return hashlib.sha256(room_code.encode("utf-8")).digest()[:16]


def participants_hash(participants: List[str]) -> str:
    """participants_hash = SHA256 of the (sorted) participants list (Section 8.3, 0x04).
    DECISION: SHA-256 over the concatenation of each lobby_peer_id's 16 raw bytes, ascending."""
    return hashlib.sha256(b"".join(bytes.fromhex(p) for p in sorted(participants))).hexdigest()


@dataclass
class RosterEntry:
    lobby_peer_id: str
    display_name: str
    host: str
    port: int
    last_seen: float


class Lobby:
    def __init__(self, room_code: str, display_name: str, host: str, tx_socket, game_port: int,
                 timers: Optional[Timers] = None, logger: VerboseLogger = default_log,
                 lobby_port: int = LOBBY_PORT, broadcast_addr: str = DEFAULT_BROADCAST,
                 local_ips: Optional[Set[str]] = None,
                 min_players: int = MIN_PLAYERS, max_players: int = MAX_PLAYERS):
        self.room_code = room_code
        self.lobby_id = lobby_id_from_room(room_code)
        self.my_id = secrets.token_hex(16)           # random 128-bit lobby_peer_id (Section 7.3)
        self.display_name = display_name
        self.host, self.game_port = host, game_port
        self.timers = timers or Timers()
        self.log = logger
        self.lobby_port, self.broadcast_addr = lobby_port, broadcast_addr
        self.min_players, self.max_players = min_players, max_players
        self._tx = tx_socket
        self._local_ips = set(local_ips or ()) | {host, "127.0.0.1"}

        self.state = IDLE
        self.roster: Dict[str, RosterEntry] = {
            self.my_id: RosterEntry(self.my_id, display_name, host, game_port, float("inf"))}
        self.addr_map: Dict[tuple, str] = {}         # observed source addr -> lobby_peer_id
        self.acks: Dict[str, Dict[str, float]] = {}  # participants_hash -> {lobby_peer_id: last ack time}
        self.acked: Dict[str, float] = {}            # participants_hash -> when WE last acked/proposed it
        self.roster_changed_at = 0.0
        self.start_time = 0.0
        self.last_vote_at = -1e9
        self.proposed_hash: Optional[str] = None
        self.forced = False
        self.forced_deadline: Optional[float] = None
        self.closed_hash: Optional[str] = None
        self.linger_until = 0.0
        self.manifest: Optional[Manifest] = None
        self.failure_reason: Optional[str] = None
        self.on_closed: Optional[Callable[[Manifest], None]] = None
        self.on_failed: Optional[Callable[[str], None]] = None

        self._sock: Optional[socket.socket] = None
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._done = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._next_presence = 0.0

    # ------------------------------------------------------------ console output
    def _note(self, tag: str, text: str):
        """Lobby events are always visible; verbose mode additionally prints the full log line."""
        if self.log.enabled:
            self.log.info(tag, text)
        else:
            print(f"[{tag}] {text}", flush=True)

    def _show(self, direction: str, name: str, payload: dict, remote: str):
        """Short always-on line for each lobby message (verbose mode prints the full packet instead)."""
        if self.log.enabled:
            return
        if name == "LOBBY_PRESENCE":
            d = f"{payload.get('display_name')} {payload.get('host')}:{payload.get('port')}"
        elif name == "LOBBY_START_VOTE":
            d = f"{len(payload.get('participants', []))} participants"
        elif name == "LOBBY_START_ACK":
            d = f"hash {str(payload.get('participants_hash'))[:12]}.."
        else:
            d = str(payload.get("lobby_peer_id", ""))[:8] + ".."
        arrow = "->" if direction == "SENT" else "<-"
        print(f"[LOBBY] {direction} {name} {arrow} {remote} | {d}", flush=True)

    # ------------------------------------------------------------ public API
    @property
    def ack_fresh(self) -> float:
        return max(self.timers.t_lobby_stale, 2 * self.timers.t_lobby_quiet)

    def start(self, on_closed=None, on_failed=None, precheck: bool = True):
        """Begin seeking (IDLE -> LOBBY_SEARCHING). Raises RoomFullError if the room is full."""
        self.on_closed, self.on_failed = on_closed, on_failed
        self._open_socket()
        try:
            if precheck:
                self._precheck()
        except BaseException:
            self._close_socket()
            raise
        with self._lock:
            now = time.monotonic()
            self.state = SEARCHING
            self.start_time = self.roster_changed_at = now
            self._note("LOBBY", f"seeking room '{self.room_code}' as lobby_peer_id {self.my_id} "
                                   f"({self.host}:{self.game_port}); T_LOBBY_TIMEOUT={self.timers.t_lobby_timeout}s")
        self._thread = threading.Thread(target=self._run, name="7wd-lobby", daemon=True)
        self._thread.start()

    def cancel(self):
        """User cancels: broadcast LOBBY_LEAVE once (best-effort) and return to IDLE."""
        with self._lock:
            if self.state in (SEARCHING, LISTENING):
                self._bcast(MsgType.LOBBY_LEAVE, {"lobby_peer_id": self.my_id})
                self.state = IDLE
        self._stop.set()
        self._done.set()
        if self._thread and self._thread is not threading.current_thread():
            self._thread.join(timeout=1.0)
        self._close_socket()

    def wait(self, timeout: Optional[float] = None) -> Optional[Manifest]:
        """Block until the lobby closes (returns the Manifest) or gives up (returns None)."""
        self._done.wait(timeout)
        return self.manifest

    def snapshot(self) -> List[RosterEntry]:
        with self._lock:
            return [self.roster[i] for i in sorted(self.roster)]

    def shutdown(self):
        self._stop.set()
        if self._thread and self._thread is not threading.current_thread():
            self._thread.join(timeout=1.0)
        self._close_socket()

    # --------------------------------------------------------------- sockets
    def _open_socket(self):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, "SO_REUSEPORT"):
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        s.bind(("", self.lobby_port))
        s.setblocking(False)
        self._sock = s

    def _close_socket(self):
        if self._sock:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None

    def _bcast(self, msg_type: int, payload: dict):
        data, pkt = build(msg_type, self.lobby_id, LOBBY_SENDER_ID, payload)
        self.log.packet("SEND", pkt, f"BROADCAST {self.broadcast_addr}:{self.lobby_port}")
        self._show("SENT", pkt.name, payload, f"BROADCAST {self.broadcast_addr}:{self.lobby_port}")
        try:
            self._tx.sendto_checked(data, (self.broadcast_addr, self.lobby_port))
        except OSError as e:
            self.log.info("WARN", f"broadcast send failed: {e}")

    def _drain_socket(self, now: float):
        for _ in range(200):
            try:
                data, addr = self._sock.recvfrom(65535)
            except (BlockingIOError, OSError):
                return
            self._handle(data, addr, now)

    # ----------------------------------------------------------------- loops
    def _precheck(self):
        """Section 7.4: a peer SHOULD NOT begin seeking under a lobby_id that already holds
        max_players entries. Listen for one announce interval first."""
        self.state = LISTENING
        end = time.monotonic() + self.timers.t_lobby_announce_interval + 0.3
        while time.monotonic() < end:
            select.select([self._sock], [], [], 0.05)
            with self._lock:
                self._drain_socket(time.monotonic())
        others = len(self.roster) - 1
        if others >= self.max_players:
            raise RoomFullError(f"room '{self.room_code}' already has {others} peers "
                                f"(max {self.max_players}); choose a different room code")

    def _run(self):
        while not self._stop.is_set():
            try:
                select.select([self._sock], [], [], 0.05)
            except (OSError, ValueError):
                break
            with self._lock:
                if self._sock is None:
                    break
                now = time.monotonic()
                self._drain_socket(now)
                if self.state in (SEARCHING, CLOSED) and now >= self._next_presence:
                    self._bcast(MsgType.LOBBY_PRESENCE, {
                        "lobby_peer_id": self.my_id, "display_name": self.display_name,
                        "host": self.host, "port": self.game_port})
                    self._next_presence = now + self.timers.t_lobby_announce_interval
                if self.state == SEARCHING:
                    self._prune(now)
                    self._maybe_propose(now)
                    self._check_timeout(now)
                    if self.state == SEARCHING:
                        self._check_closed(now)
                elif self.state == CLOSED and now >= self.linger_until:
                    break
                elif self.state == IDLE:
                    break
        self._close_socket()

    # ----------------------------------------------------------- roster logic
    def _roster_ids(self) -> List[str]:
        return sorted(self.roster)

    def _touch_roster(self, now: float):
        self.roster_changed_at = now

    def _prune(self, now: float):
        for lid in [l for l, e in self.roster.items()
                    if l != self.my_id and now - e.last_seen > self.timers.t_lobby_stale]:
            self._note("LOBBY", f"pruned stale roster entry {lid[:8]}.. "
                                   f"('{self.roster[lid].display_name}', T_LOBBY_STALE)")
            self._drop(lid, now)

    def _drop(self, lid: str, now: float):
        self.roster.pop(lid, None)
        for a in [a for a, l in self.addr_map.items() if l == lid]:
            del self.addr_map[a]
        self._touch_roster(now)

    def _is_self(self, addr) -> bool:
        return addr[1] == self.game_port and addr[0] in self._local_ips

    def _who(self, addr) -> Optional[str]:
        """Attribute an anonymous (0xFFFF) lobby datagram to a lobby_peer_id by source address."""
        lid = self.addr_map.get(addr)
        if lid in self.roster:
            return lid
        for e in self.roster.values():
            if e.lobby_peer_id != self.my_id and (e.host, e.port) == addr:
                return e.lobby_peer_id
        same_port = [e.lobby_peer_id for e in self.roster.values()
                     if e.lobby_peer_id != self.my_id and e.port == addr[1]]
        return same_port[0] if len(same_port) == 1 else None

    # ------------------------------------------------------------- receiving
    def _handle(self, data: bytes, addr, now: float):
        if self._is_self(addr):
            return                                    # echo of our own broadcast
        try:
            hdr, payload, err = decode_lenient(data)
        except MalformedMessage as e:
            self.log.info("RECV", f"MALFORMED lobby datagram from {addr[0]}:{addr[1]}: {e.detail}")
            return
        if hdr.session_id != self.lobby_id:
            return                                    # different lobby_id: not our room
        if hdr.type not in LOBBY_TYPES:
            return
        if err is not None:
            self.log.info("RECV", f"MALFORMED {type_name(hdr.type)} from {addr[0]}:{addr[1]}: {err.detail}")
            return
        if hdr.sender_id != LOBBY_SENDER_ID:
            self.log.info("RECV", f"MALFORMED {type_name(hdr.type)}: lobby traffic must carry sender 0xFFFF")
            return
        self.log.packet("RECV", Packet(hdr, payload), f"{addr[0]}:{addr[1]}")
        self._show("RECEIVED", type_name(hdr.type), payload, f"{addr[0]}:{addr[1]}")
        t = hdr.type
        if t == MsgType.LOBBY_PRESENCE:
            self._on_presence(payload, addr, now)
        elif t == MsgType.LOBBY_LEAVE:
            self._on_leave(payload, now)
        elif t == MsgType.LOBBY_START_VOTE:
            self._on_vote(payload, addr, now)
        elif t == MsgType.LOBBY_START_ACK:
            self._on_ack(payload, addr, now)

    def _on_presence(self, p: dict, addr, now: float):
        if self.state == CLOSED:
            return
        lid = p["lobby_peer_id"]
        if lid == self.my_id:
            return
        old = self.roster.get(lid)
        if old is None and len(self.roster) >= MAX_ROSTER_ENTRIES:
            return
        self.addr_map[addr] = lid
        if old is None or (old.display_name, old.host, old.port) != (p["display_name"], p["host"], p["port"]):
            self._touch_roster(now)
            self._note("LOBBY", f"roster {'+' if old is None else '~'} {lid[:8]}.. "
                                   f"'{p['display_name']}' {p['host']}:{p['port']} "
                                   f"(roster size now {len(self.roster) + (1 if old is None else 0)})")
        self.roster[lid] = RosterEntry(lid, p["display_name"], p["host"], p["port"], now)

    def _on_leave(self, p: dict, now: float):
        lid = p["lobby_peer_id"]
        if self.state != CLOSED and lid != self.my_id and lid in self.roster:
            self._note("LOBBY", f"roster - {lid[:8]}.. left (LOBBY_LEAVE)")
            self._drop(lid, now)

    def _on_vote(self, p: dict, addr, now: float):
        parts = p["participants"]
        h = participants_hash(parts)
        sender = self._who(addr)
        if sender:                                    # a proposal implies the proposer agrees with it
            self.acks.setdefault(h, {})[sender] = now
        if self.state == CLOSED:
            if h == self.closed_hash:
                self._send_ack(h, now)                # help late peers finish (re-ACK each matching vote)
            return
        if self.state != SEARCHING:
            return
        if parts == self._roster_ids() and self.min_players <= len(parts) <= self.max_players:
            self._send_ack(h, now)
        else:
            self._note("LOBBY", "LOBBY_START_VOTE roster differs from mine: NOT acking, "
                                   "continuing to gossip LOBBY_PRESENCE")
        self._check_closed(now)

    def _on_ack(self, p: dict, addr, now: float):
        if self.state not in (SEARCHING, CLOSED):
            return
        sender = self._who(addr)
        if sender is None:
            self._note("LOBBY", f"cannot attribute LOBBY_START_ACK from {addr[0]}:{addr[1]} to a roster entry")
            return
        self.acks.setdefault(p["participants_hash"], {})[sender] = now
        if self.state == SEARCHING:
            self._check_closed(now)

    # --------------------------------------------------------------- sending
    def _send_ack(self, h: str, now: float):
        self._bcast(MsgType.LOBBY_START_ACK, {"participants_hash": h})
        self.acked[h] = now

    def _send_vote(self, ids: List[str], now: float, why: str):
        h = participants_hash(ids)
        self._note("LOBBY", f"proposing start ({why}) with {len(ids)} participants, hash {h[:12]}..")
        self._bcast(MsgType.LOBBY_START_VOTE, {"participants": ids})
        self.last_vote_at, self.proposed_hash = now, h
        self._send_ack(h, now)       # the proposer also acks its own proposal explicitly

    def _maybe_propose(self, now: float):
        ids = self._roster_ids()
        if not (self.min_players <= len(ids) <= self.max_players):
            return
        if now - self.roster_changed_at < self.timers.t_lobby_quiet:
            return                                    # roster not stable for T_LOBBY_QUIET yet
        h = participants_hash(ids)
        if self.proposed_hash == h and now - self.last_vote_at < self.timers.t_lobby_quiet:
            return
        self._send_vote(ids, now, "re-proposal" if self.proposed_hash == h else "roster stable")

    def _check_timeout(self, now: float):
        """T_LOBBY_TIMEOUT is per-peer, local, and MUST be enforced (Section 7.4)."""
        t = self.timers.t_lobby_timeout
        if not self.forced and now - self.start_time >= t:
            self.forced = True
            ids = self._roster_ids()
            if self.min_players <= len(ids) <= self.max_players:
                self._send_vote(ids, now, "FORCED final proposal at T_LOBBY_TIMEOUT")
                self.forced_deadline = self.start_time + 2 * t     # one round only
            else:
                return self._give_up(f"T_LOBBY_TIMEOUT reached with {len(ids)} peer(s); need "
                                     f"{self.min_players}-{self.max_players}. Not enough players found")
        elif self.forced and self.forced_deadline is not None and now >= self.forced_deadline:
            self._give_up("forced proposal did not reach full LOBBY_START_ACK agreement")

    def _give_up(self, reason: str):
        self._note("LOBBY", f"giving up: {reason}")
        self._bcast(MsgType.LOBBY_LEAVE, {"lobby_peer_id": self.my_id})
        self.state = IDLE                              # LOBBY_SEARCHING -> IDLE (normal exit)
        self.failure_reason = reason
        self._done.set()
        if self.on_failed:
            self.on_failed(reason)

    def _check_closed(self, now: float):
        ids = self._roster_ids()
        if not (self.min_players <= len(ids) <= self.max_players):
            return
        h = participants_hash(ids)
        mine = self.acked.get(h)
        if mine is None or now - mine > self.ack_fresh:
            return                                     # we have not (recently) acked this exact roster
        fresh = {l for l, ts in self.acks.get(h, {}).items() if now - ts <= self.ack_fresh}
        fresh.add(self.my_id)
        if set(ids) <= fresh:
            self._close(ids, h, now)

    def _close(self, ids: List[str], h: str, now: float):
        """Every lobby_peer_id acked: derive the manifest locally (Section 7.4)."""
        peers = [PeerInfo(peer_id=i + 1, lobby_peer_id=lid, display_name=self.roster[lid].display_name,
                          host=self.roster[lid].host, port=self.roster[lid].port)
                 for i, lid in enumerate(ids)]
        my_peer_id = ids.index(self.my_id) + 1
        self.manifest = Manifest(session_id=self.lobby_id, my_peer_id=my_peer_id, peers=peers)
        self.state, self.closed_hash = CLOSED, h
        # keep answering matching votes / presence briefly so slower peers can also close
        self.linger_until = now + 2 * self.timers.t_lobby_quiet + self.timers.t_lobby_announce_interval
        self._note("LOBBY", f"lobby CLOSED with {len(ids)} peers; I am manifest peer_id {my_peer_id}: " +
                      ", ".join(f"{p.peer_id}={p.display_name}" for p in peers))
        self._done.set()
        if self.on_closed:
            self.on_closed(self.manifest)

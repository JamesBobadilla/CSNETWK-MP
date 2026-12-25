"""Part 4 on top of Parts 1-3: liveness (Section 7.5) and the randomness ceremony (Section 7.6).

Uses the Part 2 PeerMesh for every message (so all of it rides the Section 6 reliability layer and shows
up in verbose mode) and the Part 3 Manifest as its input:

    INIT -> DISCOVERING (HELLO / HELLO_ACK) -> SEEDING (SEED_COMMIT -> SEED_REVEAL -> RING_CONFIRM) -> DEALT

Messages that belong to later phases (CARD_COMMIT, ...) are kept in `engine.deferred` for Part 5.
"""
from __future__ import annotations

import os
import time
from collections import deque
from typing import Callable, Deque, Dict, List, Optional

from .cards import CardDB, load_database
from .chat import ChatService
from .config import MIN_PLAYERS, Timers
from .derive import Setup, compute_seed, derive_setup, seed_commitment
from .manifest import Manifest
from .mesh import Delivered, PeerMesh
from .packet import MsgType
from .verbose import VerboseLogger, log as default_log

INIT, DISCOVERING, SEEDING, DEALT, ABORTED = "INIT", "DISCOVERING", "SEEDING", "DEALT", "ABORTED"


class SessionAborted(Exception):
    """Section 9: INIT-onward -> ABORTED (quorum lost / unrecoverable protocol violation)."""


class CeremonyEngine:
    def __init__(self, mesh: PeerMesh, manifest: Manifest, timers: Optional[Timers] = None,
                 db: Optional[CardDB] = None, logger: VerboseLogger = default_log, both_sides: bool = True,
                 out: Callable[[str], None] = print):
        self.mesh, self.manifest = mesh, manifest
        self.timers = timers or mesh.timers
        self.db = db or load_database()
        self.log, self.out, self.both_sides = logger, out, both_sides
        self.me = manifest.my_peer_id
        self.all_ids: List[int] = sorted(p.peer_id for p in manifest.peers)
        self.others = [p for p in self.all_ids if p != self.me]
        self.live = set(self.all_ids)
        self.dropped: Dict[int, str] = {}
        self.state = INIT
        self.hello_seen, self.hello_ack = set(), set()
        self.commits: Dict[int, dict] = {}
        self.reveals: Dict[int, dict] = {}
        self.confirms: Dict[int, dict] = {}
        self.errors: List[tuple] = []                  # ERRORs received from other peers
        self.raised: List[tuple] = []                  # (code, offending peer) ERRORs this peer broadcast
        self.deferred: Deque[Delivered] = deque()      # messages for later phases, in arrival order
        self.failed_channels = set()
        # chat (Section 7.12) is available from Section 7.5 onward: it is owned here so it works during the ceremony too
        self.chat = ChatService(self.me, lambda pid, t, pl: self.mesh.send(pid, MsgType(t), pl),
                                lambda t, pl: self.mesh.broadcast(MsgType(t), pl, exclude=self.dropped),
                                display_names={p.peer_id: p.display_name for p in manifest.peers},
                                on_malformed=lambda pid, d: self.raise_error("MALFORMED_MESSAGE", pid, d))
        self.setup: Optional[Setup] = None
        self.result: Optional[dict] = None
        # chain onto the mesh hooks that run_peer.py / later parts may already use
        prev_err, prev_fail = mesh.on_protocol_error, mesh.on_channel_failed
        mesh.on_protocol_error = lambda c, p, d: (prev_err and prev_err(c, p, d), self._on_protocol_error(c, p, d))
        mesh.on_channel_failed = lambda p: (prev_fail and prev_fail(p), self.failed_channels.add(p))

    # ------------------------------------------------------------------ helpers
    def say(self, msg: str):
        self.out(f"[peer {self.me}] {msg}")
        self.log.info("CEREMONY", msg)

    def _offender(self, peer_id: int) -> int:
        """ERROR.offending_peer is a <seat> (Section 8.3); before the Ring exists only the peer_id is known."""
        return self.setup.seat_of(peer_id) if self.setup and peer_id in self.setup.ring else peer_id

    def _on_protocol_error(self, code: str, peer_id: Optional[int], detail: str):
        if peer_id is not None and peer_id in self.live:
            self.raise_error(code, peer_id, detail)

    def raise_error(self, code: str, peer_id: int, detail: str):
        """Section 11.2: broadcast ERROR so every peer can log it."""
        self.raised.append((code, peer_id))
        self.say(f"ERROR {code} (offending peer {peer_id}): {detail}")
        self.mesh.broadcast(MsgType.ERROR, {"code": code, "offending_peer": self._offender(peer_id),
                                            "detail": detail[:300]}, exclude=self.dropped)

    def drop(self, peer_id: int, reason: str, why: str, announce: bool = True):
        """Mark DISCONNECTED: broadcast-observable misses / failed verification are decided independently by
        every peer (Section 11.3). A barrier timeout is also reported with ERROR TIMEOUT (Section 11.2)."""
        if peer_id in self.live and peer_id != self.me:
            if announce and reason == "TIMEOUT":
                self.raise_error("TIMEOUT", peer_id, why)
            self.chat.mark_gone(peer_id)
            self.live.discard(peer_id)
            self.dropped[peer_id] = reason
            self.say(f"peer {peer_id} marked DISCONNECTED ({reason}): {why}")
            self.mesh.remove_peer(peer_id)
            if reason != "USER_QUIT":                      # a voluntary quitter already sent its own DISCONNECT
                self.mesh.send_best_effort(MsgType.DISCONNECT,
                                           {"reason": reason, "offending_peer": self._offender(peer_id)})
        if len(self.live) < MIN_PLAYERS:
            self.mesh.send_best_effort(MsgType.DISCONNECT, {"reason": "QUORUM_LOST"})
            raise SessionAborted(f"only {len(self.live)} live peer(s), min_players={MIN_PLAYERS} (Section 11.1)")

    def live_others(self) -> List[int]:
        return [p for p in self.others if p in self.live]

    # ---------------------------------------------------------------- message intake
    def ingest(self, d: Delivered):
        pid, t, p = d.peer_id, d.msg_type, d.payload
        if pid not in self.live:
            return
        if t == MsgType.HELLO:
            self.hello_seen.add(pid)
            self.chat.mark_established(pid)
            self.mesh.send(pid, MsgType.HELLO_ACK, {})      # Section 7.5: ack every HELLO received
        elif t == MsgType.HELLO_ACK:
            self.hello_ack.add(pid)
            self.chat.mark_established(pid)
        elif t in (MsgType.DIRECT_MESSAGE, MsgType.GROUP_MESSAGE):
            self.chat.handle_message(pid, int(t), p)
        elif t in (MsgType.SEED_COMMIT, MsgType.SEED_REVEAL, MsgType.RING_CONFIRM):
            store = {MsgType.SEED_COMMIT: self.commits, MsgType.SEED_REVEAL: self.reveals,
                     MsgType.RING_CONFIRM: self.confirms}[t]
            if pid in store and store[pid] != p:
                self.raise_error("OUT_OF_PHASE", pid, f"conflicting duplicate {MsgType(t).name}")
                return
            if t == MsgType.SEED_REVEAL and pid not in self.commits:
                self.raise_error("OUT_OF_PHASE", pid, "SEED_REVEAL without a preceding SEED_COMMIT")
                return
            store.setdefault(pid, p)
        elif t == MsgType.ERROR:
            self.errors.append((pid, p))
            self.say(f"received ERROR from peer {pid}: {p}")
        elif t == MsgType.DISCONNECT:
            self.say(f"received DISCONNECT from peer {pid}: {p['reason']} offending_peer={p.get('offending_peer')}")
            if p.get("offending_peer", pid) != pid:
                pass                                        # third-party report: decided locally, never unilaterally
            elif p["reason"] == "USER_QUIT":
                self.drop(pid, "USER_QUIT", "peer left voluntarily")
        else:
            self.deferred.append(d)                         # Part 5+ traffic that arrived early

    def wait(self, cond: Callable[[], bool], timeout: float) -> bool:
        end = time.monotonic() + timeout
        while True:
            if cond():
                return True
            left = end - time.monotonic()
            if left <= 0:
                return False
            d = self.mesh.recv(min(left, 0.05))
            if d:
                self.ingest(d)
            self.check_equivocation()

    def check_equivocation(self, drop=None):
        """Section 12.7: a broadcast copy that disagrees with the unicast copy => the sender equivocated."""
        while self.mesh.equivocations:
            pid, detail = self.mesh.equivocations.popleft()
            if pid in self.live and pid != self.me:
                self.raise_error("MALFORMED_MESSAGE", pid, detail)
                (drop or self.drop)(pid, "PROTOCOL_VIOLATION", detail)

    # ------------------------------------------------------------- Section 7.5
    def discover(self):
        self.state = DISCOVERING
        self.say(f"DISCOVERING: HELLO -> peers {self.others}")
        for p in self.others:
            self.mesh.send(p, MsgType.HELLO, {})
        self.wait(lambda: all(p in self.hello_ack for p in self.others), self.timers.t_join_timeout)
        for p in self.others:
            if p not in self.hello_ack and p not in self.hello_seen:
                self.drop(p, "TIMEOUT", "never heard from within T_JOIN_TIMEOUT")
        self.say(f"DISCOVERING done: live = {sorted(self.live)}")

    # ------------------------------------------------------------- Section 7.6
    def seed_ceremony(self):
        self.state = SEEDING
        nonce = os.urandom(32).hex()
        commitment = seed_commitment(nonce)
        self.commits[self.me] = {"commitment": commitment}
        self.say("SEEDING: broadcasting SEED_COMMIT")
        self.mesh.broadcast(MsgType.SEED_COMMIT, {"commitment": commitment}, exclude=self.dropped)
        self.wait(lambda: all(p in self.commits for p in self.live_others()), self.timers.t_seed_timeout)
        for p in self.live_others():
            if p not in self.commits:
                self.drop(p, "TIMEOUT", "no SEED_COMMIT within T_SEED_TIMEOUT")

        reveal = nonce
        self.reveals[self.me] = {"nonce": reveal}
        self.say("every SEED_COMMIT collected: broadcasting SEED_REVEAL")
        self.mesh.broadcast(MsgType.SEED_REVEAL, {"nonce": reveal}, exclude=self.dropped)
        self.wait(lambda: all(p in self.reveals for p in self.live_others()), self.timers.t_seed_timeout)
        for p in self.live_others():
            if p not in self.reveals:
                self.drop(p, "TIMEOUT", "no SEED_REVEAL within T_SEED_TIMEOUT")
        for p in self.live_others():
            if seed_commitment(self.reveals[p]["nonce"]) != self.commits[p]["commitment"]:
                self.raise_error("COMMITMENT_MISMATCH", p, "SHA256(SEED_REVEAL.nonce) != SEED_COMMIT.commitment")
                self.drop(p, "PROTOCOL_VIOLATION", "SEED_REVEAL failed verification (excluded from the seed)")
        live = sorted(self.live)
        seed = compute_seed({p: self.reveals[p]["nonce"] for p in live})
        self.setup = derive_setup(seed, live, self.db, self.both_sides)
        self.say(f"seed = {seed.hex()}  (k = {len(live)} live peers)")

    def ring_confirm(self):
        s = self.setup
        seat = s.seat_of(self.me)
        board, side = s.boards[seat]
        mine = {"seat": seat, "wonder_board": board, "wonder_side": side}
        self.confirms[self.me] = mine
        self.say(f"RING: seat {seat}, wonder {board} side {side} -> broadcasting RING_CONFIRM")
        self.mesh.broadcast(MsgType.RING_CONFIRM, mine, exclude=self.dropped)
        self.wait(lambda: all(p in self.confirms for p in self.live_others()), self.timers.t_seed_timeout)
        for p in self.live_others():
            if p not in self.confirms:
                self.drop(p, "TIMEOUT", "no RING_CONFIRM within T_SEED_TIMEOUT")
        for p in self.live_others():
            ps = s.seat_of(p)
            expect = {"seat": ps, "wonder_board": s.boards[ps][0], "wonder_side": s.boards[ps][1]}
            got = {k: self.confirms[p][k] for k in expect}
            if got != expect:
                self.raise_error("RING_MISMATCH", p, f"peer {p} sent {got}, my derivation says {expect}")
                raise SessionAborted(f"RING_MISMATCH with peer {p}: not every peer derived the same seed")

    # ---------------------------------------------------------------------- run
    def run(self) -> dict:
        try:
            self.discover()
            self.seed_ceremony()
            self.ring_confirm()
        except SessionAborted as e:
            self.state = ABORTED
            self.say(f"ABORTED: {e}")
            self.result = {"ok": False, "peer": self.me, "reason": str(e), "dropped": dict(self.dropped)}
            return self.result
        self.state = DEALT
        s = self.setup
        seat = s.seat_of(self.me)
        self.result = {"ok": True, "peer": self.me, "seat": seat, "seed": s.seed.hex(), "ring": s.ring,
                       "boards": s.boards, "wonder": s.boards[seat], "guilds": s.guilds,
                       "hand_age1": s.hand(1, seat), "digest": s.digest(), "dropped": dict(self.dropped),
                       "deck_hashes": {a: s.deck_hash(a) for a in (1, 2, 3)}}
        self.say("DEALT: Ring, Wonders, Guilds and Age decks derived and cross-checked with every live peer")
        self.say(f"  ring (peer ids by Seat): {s.ring}")
        self.say(f"  wonders by Seat: {[f'{n}/{sd}' for n, sd in s.boards]}")
        self.say(f"  guilds in Age III deck ({len(s.guilds)}): {s.guilds}")
        self.say(f"  my Age I hand (Seat {seat}): {self.result['hand_age1']}")
        self.say(f"  STATE DIGEST: {self.result['digest']}")
        return self.result

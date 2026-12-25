"""Part 5: the Draft Turn engine (RFC Sections 7.7 and 7.8), on top of Parts 1-4.

Runs after Part 4 has finished (CeremonyEngine.state == DEALT) and re-uses its PeerMesh, live-peer set,
dropped-peer map, derived `Setup` (Ring / Wonders / decks) and its `deferred` message queue:

    DEALT(Age=I) -> 6 Draft Turns -> AGE_END(Age=I) -> DEALT(Age=II) -> ... -> AGE_END(Age=III)

One Draft Turn:
    1 COMMIT   CARD_COMMIT {age, turn, SHA256(card_id || action || nonce)}            (broadcast)
    2 Barrier  one CARD_COMMIT from every live peer, bounded by T_TURN_TIMEOUT
    3 REVEAL   CARD_REVEAL {age, turn, action, nonce, card_id only if BUILD}          (broadcast, verified)
    4 RESOLVE  the card leaves the hand
    5 ANNOUNCE ACTION_ANNOUNCE (BUILD / WONDER_STAGE / DISCARD) -> every peer appends it to its Public Log
    6 PASS     HAND_PASS to the Age-appropriate neighbour (Ages I/III left, Age II right);
               Turn 6: 2 cards held, one played, the other silently set aside, HAND_PASS carries []

Scope (see README_PART5.md): no Resource Trading (Part 6: RESOURCE_*), no AGE_END message / military
resolution / scoring (Part 7), no disconnect *consensus* (Part 8; only the broadcast-observable
two-missed-barriers rule of Section 11.3 is applied here).
"""
from __future__ import annotations

import os
import queue
import re
import time
from collections import Counter, namedtuple
from typing import Callable, Dict, List, Optional, Tuple

import hashlib
import json
import threading

from .cards import Board, Card, CardDB, Cost, Producer, Stage
from .config import DISCARD_COINS, STARTING_COINS
from .ceremony import DEALT, CeremonyEngine, SessionAborted
from .derive import card_commitment
from .mesh import Delivered
from .packet import MsgType
from .disconnect import MeshDisconnectManager
from .scoring import AgeEndScoring, LogView, ScoreDB
from .trading import (DISCOUNTS_BY_SOURCE, LEFT, OLYMPIA_B_STAGE_1, RIGHT, ResourceSeller, ResourceTrader,
                      build_cost_paid, plan_payment, price_per_unit, verify_cost_paid)

ROMAN = {1: "I", 2: "II", 3: "III"}
ACTIONS = ("BUILD", "WONDER_STAGE", "DISCARD")

DRAFT_TYPES = {MsgType.CARD_COMMIT: "commits", MsgType.CARD_REVEAL: "reveals",
               MsgType.ACTION_ANNOUNCE: "announces", MsgType.HAND_PASS: "passes"}


# =============================================================================================
# Resource cover (own production only in Part 5; Part 6 extends this with neighbour purchases)
# =============================================================================================
def can_cover(req: Counter, producers: List[Producer]) -> bool:
    """Can the producers (each unit = any ONE of its options) supply every unit in `req`? (bipartite matching)"""
    slots = [p.options for p in producers for _ in range(p.qty)]
    need = [r for r, n in req.items() for _ in range(n)]
    if len(need) > len(slots):
        return False
    match = [-1] * len(slots)

    def augment(i: int, seen: set) -> bool:
        for j, opts in enumerate(slots):
            if need[i] in opts and j not in seen:
                seen.add(j)
                if match[j] == -1 or augment(match[j], seen):
                    match[j] = i
                    return True
        return False
    return all(augment(i, set()) for i in range(len(need)))


# "Gain 2 coins [and 1 Victory Point] for each Grey card on your own board, your left neighbor's board, ..."
_PER_COIN = re.compile(r"Gain (\d+) coins?(?: and \d+ Victory Points?)? for each (.+?)\s*$")


def per_coin_rule(effect_text: str) -> Optional[Tuple[int, str, Tuple[str, ...]]]:
    """-> (coins per item, 'WONDER_STAGE' | COLOR, scopes ⊆ {'LEFT','SELF','RIGHT'}) or None."""
    m = _PER_COIN.search(effect_text or "")
    if not m:
        return None
    each, tail = int(m.group(1)), m.group(2)
    if tail.startswith("built Wonder stage"):
        what = "WONDER_STAGE"
    else:
        mc = re.match(r"([A-Za-z]+) card", tail)
        if not mc:
            return None
        what = mc.group(1).upper()
    scopes = tuple(s for s, key in (("LEFT", "left neighbor"), ("SELF", "your own"), ("RIGHT", "right neighbor"))
                   if key in tail)
    return each, what, scopes


# =============================================================================================
# Tableau (public information about one peer, Section 2)
# =============================================================================================
class Tableau:
    def __init__(self, peer_id: int, seat: int, board: Board):
        self.peer_id, self.seat, self.board = peer_id, seat, board
        self.coins = STARTING_COINS
        self.stages = 0
        self.built: List[str] = []
        self.colors: Counter = Counter()
        self.producers: List[Producer] = [Producer(frozenset({board.start_resource}), 1, True)]
        self.shields = 0
        self.free_used: set = set()          # Ages in which Olympia A's once-per-Age free build was used
        self.halik_pending = 0               # Halikarnassus stages completed whose free build is still owed

    # ---- queries
    def has(self, name: str) -> bool:
        return name in self.built

    def chained(self, card: Card) -> bool:
        return any(c in self.built for c in card.chain_from)

    def covers(self, cost: Cost) -> bool:
        return can_cover(cost.counter(), self.producers)

    def can_pay(self, cost: Cost) -> bool:
        return self.coins >= cost.coins and self.covers(cost)

    def next_stage(self) -> Optional[Stage]:
        return self.board.stages[self.stages] if self.stages < len(self.board.stages) else None

    def olympia_free(self, age: int) -> bool:
        """Olympia (side A) stage 2: once per Age, build one card ignoring its cost (stage index 2 built)."""
        return (self.board.name == "Olympia" and self.board.side == "A" and self.stages >= 2
                and age not in self.free_used)

    def babylon_free(self) -> bool:
        """Babylon side B stage 2: at the end of an Age the final unplayed card may be built for free."""
        return self.board.name == "Babylon" and self.board.side == "B" and self.stages >= 2

    def count(self, what: str) -> int:
        return self.stages if what == "WONDER_STAGE" else self.colors[what]

    # ---- mutation (only ever called with already-verified public information)
    def add_card(self, card: Card):
        self.built.append(card.name)
        self.colors[card.color] += 1
        self.producers += list(card.eff.producers)
        self.shields += card.eff.shields
        self.coins += card.eff.coins

    def add_stage(self, stage: Stage):
        self.stages = stage.index
        if "discard pile" in stage.effect_text:
            self.halik_pending += 1
        self.producers += list(stage.eff.producers)
        self.shields += stage.eff.shields
        self.coins += stage.eff.coins

    def summary(self) -> dict:
        return {"coins": self.coins, "stages": self.stages, "shields": self.shields, "built": sorted(self.built)}


# =============================================================================================
# Build legality: ONE definition used both to choose a play and to verify everyone else's
# =============================================================================================
def classify_build(tab: Tableau, card: Card, age: int, coins: int) -> Optional[str]:
    """How a BUILD announced with cost_paid.coins == `coins` is paid for, or None if it is not legal.
    'chain' (chain_from built earlier), 'paid' (own coins + own production), 'olympia' (once-per-Age free build)."""
    if tab.has(card.name):
        return None                                    # a structure may be built only once
    if coins == 0 and tab.chained(card):
        return "chain"
    if coins == card.cost.coins and tab.can_pay(card.cost):
        return "paid"
    if coins == 0 and tab.olympia_free(age):
        return "olympia"
    return None


def discounts_of(tab: Tableau) -> list:
    """Buyer-side 1-coin prices (Section 7.9) derived from the public Tableau."""
    d = [DISCOUNTS_BY_SOURCE[n] for n in tab.built if n in DISCOUNTS_BY_SOURCE]
    if tab.board.name == "Olympia" and tab.board.side == "B" and tab.stages >= 1:
        d.append(OLYMPIA_B_STAGE_1)
    return d


def trade_plan(tab: Tableau, cost: Cost, nb) -> Optional[object]:
    """Cheapest Plan that pays `cost` with purchases from the neighbours `nb` = (left Tableau, right Tableau)."""
    if nb is None or not cost.resources:
        return None
    plan = plan_payment(cost.counter(), tab.producers, nb[0].producers, nb[1].producers, discounts_of(tab),
                        tab.coins, cost.coins)
    return plan if plan is not None and plan.purchases else None


def choose_trade(tab: Tableau, card: Card, nb) -> Optional[object]:
    """Cheapest Plan that builds `card` with purchases from the neighbours."""
    return None if tab.has(card.name) else trade_plan(tab, card.cost, nb)


def choose_payment(tab: Tableau, card: Card, age: int) -> Optional[Tuple[int, str]]:
    """Cheapest legal way for ME to build `card` now -> (cost_paid.coins, path) or None. Section 7.9: affordability
    is decided from the Public Log and own coins BEFORE CARD_COMMIT."""
    for coins in sorted({0, card.cost.coins}):
        path = classify_build(tab, card, age, coins)
        if path:
            return coins, path
    return None


def legal_options(tab: Tableau, hand: List[str], db: CardDB, age: int, nb=None) -> List[Tuple[str, str]]:
    opts: List[Tuple[str, str]] = []
    stage = tab.next_stage()
    for name in sorted(set(hand)):
        card = db.cards[name]
        if choose_payment(tab, card, age) or choose_trade(tab, card, nb):
            opts.append((name, "BUILD"))
        if stage is not None and (tab.can_pay(stage.cost) or trade_plan(tab, stage.cost, nb)):
            opts.append((name, "WONDER_STAGE"))
        opts.append((name, "DISCARD"))
    return opts


# =============================================================================================
# Public Log (Section 2)
# =============================================================================================
class PublicLog:
    def __init__(self):
        self.events: List[dict] = []

    def add(self, ev: dict):
        self.events.append(ev)

    def sorted_events(self) -> List[dict]:
        return sorted(self.events, key=lambda e: (e["age"], e["turn"], e["seat"]))

    def digest(self, tabs: Dict[int, Tableau]) -> str:
        state = {str(t.seat): t.summary() for t in tabs.values()}
        blob = json.dumps({"log": self.sorted_events(), "tableaus": state}, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(blob.encode()).hexdigest()


# =============================================================================================
# Human strategy: the player decides each turn's card + action
# =============================================================================================
View = namedtuple("View", "age turn hand tab tabs db options")


class HumanStrategy:
    """Prompts through `out` and waits for an option number on `answers` (run_peer feeds it from `/play N`)."""

    pump = None                      # set by DraftEngine: incoming traffic is processed while the human decides

    def choose_bonus(self, options: List[str]) -> Optional[str]:
        if not options:
            return None
        self.out("--- FREE BUILD: pick a card to build for free")
        for i, c in enumerate(options):
            self.out(f"  [{i}] {c}")
        self.out("choose with:  /play <number>")
        while True:
            try:
                n = self.answers.get(timeout=0.05)
            except queue.Empty:
                if self.pump:
                    self.pump()
                continue
            if isinstance(n, int) and 0 <= n < len(options):
                return options[n]
            self.out(f"invalid choice {n!r}; pick 0..{len(options) - 1}")

    def __init__(self, answers: Optional["queue.Queue[int]"] = None, out: Callable[[str], None] = print):
        self.answers = answers if answers is not None else queue.Queue()
        self.out = out
        self.last: Optional[View] = None

    def describe(self, v: View) -> str:
        t = v.tab
        lines = [f"--- Age {ROMAN[v.age]} Turn {v.turn} | coins {t.coins} | wonder {t.board.name}/{t.board.side} "
                 f"stages {t.stages}/{len(t.board.stages)} | built: {', '.join(t.built) or '-'}"]
        for i, (c, a) in enumerate(v.options):
            card = v.db.cards[c]
            lines.append(f"  [{i}] {a:<12} {c} ({card.color.lower()})")
        lines.append("choose with:  /play <number>")
        return "\n".join(lines)

    def choose(self, v: View) -> Tuple[str, str]:
        self.last = v
        self.out(self.describe(v))
        while True:
            try:
                n = self.answers.get(timeout=0.05)
            except queue.Empty:
                if self.pump:
                    self.pump()          # chat, resource queries from neighbours, ACKs of the game state ... keep flowing
                continue
            if isinstance(n, int) and 0 <= n < len(v.options):
                return v.options[n]
            self.out(f"invalid choice {n!r}; pick 0..{len(v.options) - 1}")


# =============================================================================================
# Engine
# =============================================================================================
class DraftEngine:
    def __init__(self, ceremony: CeremonyEngine, strategy=None, out: Optional[Callable[[str], None]] = None,
                 print_log: bool = False):
        if ceremony.setup is None or ceremony.state != DEALT:
            raise ValueError("DraftEngine needs a finished (DEALT) CeremonyEngine")
        self.cer = ceremony
        self.mesh, self.me, self.db = ceremony.mesh, ceremony.me, ceremony.db
        self.setup, self.timers, self.log = ceremony.setup, ceremony.timers, ceremony.log
        self.live, self.dropped = ceremony.live, ceremony.dropped      # shared with Part 4 (one source of truth)
        self.out = out or ceremony.out
        self.strategy = strategy or HumanStrategy()
        self.print_log = print_log
        self.others = [p for p in ceremony.others]
        self.misses: Dict[int, int] = {}
        self.commits: Dict[tuple, dict] = {}
        self.reveals: Dict[tuple, dict] = {}
        self.announces: Dict[tuple, dict] = {}
        self.passes: Dict[tuple, dict] = {}
        self.raised: List[tuple] = []
        self.pile: List[str] = []                  # public discard pile: DISCARD reveals that voluntarily disclose card_id (7.8 step 3)
        self.pile_public = False                   # True when some peer holds Halikarnassus: everyone then discloses discards
        self.bonus: Dict[tuple, dict] = {}         # free-build announcements (Halikarnassus / Babylon B)
        self.cur: tuple = (0, 0)                   # (age, turn) currently being played
        self.public_log = PublicLog()
        self.tabs: Dict[int, Tableau] = {
            pid: Tableau(pid, seat, self.db.board(*self.setup.boards[seat])) for seat, pid in enumerate(self.setup.ring)}
        self.hand: List[str] = []
        self.abort: Optional[str] = None
        self._failed_events: List[int] = []
        self.game_end: Optional[dict] = None
        self.trader: Optional[ResourceTrader] = None
        self.pile_public = any(t.board.name == "Halikarnassus" for t in self.tabs.values())
        self.seller = ResourceSeller(self.me, lambda: self.tabs[self.me].producers, self._resolve_buyer,
                                     lambda peer, t, pl: self.mesh.send(peer, MsgType(t), pl))
        ring, me_seat = self.setup.ring, self.setup.seat_of(self.me)
        self.dm = MeshDisconnectManager(
            me_seat, len(ring), self._bcast, lambda seat, t, pl: self.mesh.send(ring[seat], MsgType(t), pl),
            on_disconnect=self._on_dm_disconnect, on_abort=self._on_abort, logger=lambda m: self.log.info("DM", m),
            probe=self._probe_seat, t_resource_timeout=self.timers.t_resource_timeout)
        self.scoring = AgeEndScoring(
            me_seat, list(self.setup.boards), ScoreDB(self.db), LogView(self.public_log), self._bcast,
            on_disconnect=lambda seat, r: (ring[seat] in self.live) and self._on_dm_disconnect(seat, r),
            own_coins=lambda: self.tabs[self.me].coins, logger=lambda m: self.log.info("SCORE", m))
        self.chat = ceremony.chat                    # one ChatService for the whole session (available since 7.5)
        self.strategy.pump = self.pump
        prev_fail = self.mesh.on_channel_failed
        self.mesh.on_channel_failed = lambda p: (prev_fail and prev_fail(p), self._failed_events.append(p))
        self.hand_history: Dict[tuple, List[str]] = {}
        self.last_sent: Optional[dict] = None
        self.state = DEALT
        self.result: Optional[dict] = None

    # ---------------------------------------------------------------- helpers
    def say(self, msg: str):
        self.out(f"[peer {self.me}] {msg}")
        self.log.info("DRAFT", msg)

    def seat(self, pid: int) -> int:
        return self.setup.seat_of(pid)

    def raise_error(self, code: str, pid: int, detail: str):
        self.raised.append((code, pid))
        self.cer.raise_error(code, pid, detail)

    def _bcast(self, t: int, payload: dict):
        if t == MsgType.DISCONNECT:
            self.mesh.send_best_effort(MsgType.DISCONNECT, payload)
        else:
            self.mesh.broadcast(MsgType(t), payload, exclude=self.dropped)

    def _on_abort(self, reason: str):
        self.abort = reason

    def pump(self):
        """Read and process the mesh inbox for a moment (used while a strategy waits for a human / think time)."""
        self.wait(lambda: False, 0.05)

    def idle(self, stop: threading.Event):
        """After GAME_END keep serving the mesh (chat, late ACKs, slower peers) until `stop` is set."""
        while not stop.is_set():
            try:
                self.wait(lambda: False, 0.1)
            except SessionAborted:
                break

    def _on_dm_disconnect(self, seat: int, reason: str):
        pid = self.setup.ring[seat]
        if pid == self.me or pid not in self.live:
            return
        try:
            self.drop(pid, reason, "Part 8 consensus / DISCONNECT", announce=False)
        except SessionAborted as e:
            self.abort = str(e)

    def _probe_seat(self, seat: int, timeout: float) -> bool:
        """Section 7.9 corroboration test, usable from any thread (never touches the mesh inbox): PING the peer and
        wait up to `timeout` (T_RESOURCE_TIMEOUT) for the MATCHING PONG (the caller re-sends once)."""
        pid = self.setup.ring[seat]
        sent = self.mesh.ping_ms(pid)
        if sent is None:
            return False
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if self.mesh.pong_received(pid, sent):
                return True
            time.sleep(0.02)
        return False

    def discounts(self, tab: Tableau) -> list:
        return discounts_of(tab)

    def nb(self):
        l, r = self.neighbors_of(self.me)
        return self.tabs[l], self.tabs[r]

    def _resolve_buyer(self, buyer: int):
        left, _ = self.neighbors_of(buyer)
        return discounts_of(self.tabs[buyer]), (LEFT if left == self.me else RIGHT)

    def blocking(self, fn):
        """Run a blocking call (trader / scoring) on a helper thread while this thread keeps pumping the mesh."""
        box: dict = {}

        def run():
            try:
                box["v"] = fn()
            except BaseException as e:      # re-raised on the pumping thread
                box["e"] = e
            finally:
                box["done"] = True
        threading.Thread(target=run, daemon=True).start()
        while not box.get("done"):
            self.wait(lambda: box.get("done"), 0.05)
        if "e" in box:
            raise box["e"]
        return box.get("v")

    def drop(self, pid: int, reason: str, why: str, announce: bool = True):
        seat = self.seat(pid)
        try:
            self.cer.drop(pid, reason, why, announce=announce)   # raises SessionAborted when quorum is lost (11.1)
        finally:
            self.dm.sync(seat, reason)
            self.scoring.mark_disconnected(seat, reason)
            self.chat.mark_gone(pid)
        ls = self.last_sent
        if ls and ls["to"] == pid:                      # my last hand went to a peer that is gone: its Seat is
            self.send_pass(ls["age"], ls["turn"], ls["cards"])        # skipped, so hand it to the new neighbour

    def probe(self, peers: List[int]) -> set:
        """Transport-level liveness check: PING each peer (twice, spaced) and return those from which ANY datagram
        (PONG, ACK, game message) arrived. A peer that merely lags behind - e.g. it is waiting for a hand from a crashed
        neighbour - still answers; a crashed or partitioned one does not. PING/PONG are exempt from ARQ (Section 10)."""
        peers = [p for p in peers if p in self.live]
        if not peers:
            return set()
        t0 = time.monotonic()
        window = max(0.2, min(1.0, self.timers.t_turn_timeout / 3))

        def heard(p: int) -> bool:
            ch = self.mesh.channels.get(p)
            return ch is not None and ch.last_heard >= t0

        for p in peers:
            self.mesh.ping(p)
        self.wait(lambda: all(heard(p) for p in peers), window / 2)
        for p in [p for p in peers if not heard(p)]:
            self.mesh.ping(p)
        self.wait(lambda: all(heard(p) for p in peers), window / 2)
        return {p for p in peers if heard(p)}

    def miss(self, pid: int, what: str):
        """Consecutive barrier misses; two in a row => DISCONNECTED (Section 11.3, broadcast-observable)."""
        self.misses[pid] = self.misses.get(pid, 0) + 1
        self.say(f"barrier miss #{self.misses[pid]} for peer {pid}: {what}")
        self.raise_error("TIMEOUT", pid, f"barrier miss #{self.misses[pid]}: {what}")
        if self.misses[pid] >= 2:
            self.drop(pid, "TIMEOUT", f"missed two consecutive barriers ({what})", announce=False)

    def live_others(self) -> List[int]:
        return [p for p in self.others if p in self.live]

    def live_ring(self) -> List[int]:
        """The Ring is never recomputed; a disconnected Seat is simply skipped (Section 11.3)."""
        return [p for p in self.setup.ring if p in self.live]

    def neighbors_of(self, pid: int) -> Tuple[int, int]:
        ring = self.live_ring()
        i = ring.index(pid)
        return ring[(i - 1) % len(ring)], ring[(i + 1) % len(ring)]          # (left, right)

    def neighbors(self, age: int) -> Tuple[int, int]:
        """(outbound, inbound): Ages I/III pass LEFT and receive from the RIGHT; Age II is the reverse."""
        left, right = self.neighbors_of(self.me)
        return (left, right) if age in (1, 3) else (right, left)

    # ---------------------------------------------------------------- intake
    def ingest(self, d: Delivered):
        pid, t, p = d.peer_id, d.msg_type, d.payload
        if pid not in self.live:
            return
        if t in DRAFT_TYPES:
            key = (p["age"], p["turn"])
            if t == MsgType.ACTION_ANNOUNCE and "via" in p:      # free-build announcement (R4)
                slot = self.bonus.setdefault(key, {})
                if pid in slot and slot[pid] != p:
                    self.raise_error("OUT_OF_PHASE", pid, f"conflicting duplicate free-build announce for {key}")
                else:
                    slot.setdefault(pid, p)
                return
            if key < self.cur:                                   # a turn that is already finished for me
                self.raise_error("OUT_OF_PHASE", pid, f"{MsgType(t).name} for age {key[0]} turn {key[1]} arrived after "
                                                       f"that turn ended (now at age {self.cur[0]} turn {self.cur[1]})")
                return
            store = getattr(self, DRAFT_TYPES[t])
            slot = store.setdefault(key, {})
            if pid in slot and slot[pid] != p:
                self.raise_error("OUT_OF_PHASE", pid,
                                 f"conflicting duplicate {MsgType(t).name} for age {p['age']} turn {p['turn']}")
            else:
                slot.setdefault(pid, p)
        elif t in (MsgType.RESOURCE_QUERY, MsgType.RESOURCE_BUY):
            v = self.seller.on_message(pid, int(t), p)
            if v:
                self.raise_error(v.code, v.peer, v.detail)
        elif t == MsgType.RESOURCE_OFFER:
            tr = self.trader
            v = tr.deliver(pid, int(t), p) if tr else None
            if v:
                self.raise_error(v.code, v.peer, v.detail)
        elif t in (MsgType.AGE_END, MsgType.SCORE_REPORT, MsgType.GAME_END):
            self.scoring.handle_message(self.seat(pid), int(t), p)
        elif t == MsgType.ERROR:
            self.dm.handle_message(self.seat(pid), int(t), p)
            self.scoring.handle_message(self.seat(pid), int(t), p)
            self.cer.ingest(d)
        elif t == MsgType.DISCONNECT:
            self.dm.handle_message(self.seat(pid), int(t), p)
        elif t in (MsgType.DIRECT_MESSAGE, MsgType.GROUP_MESSAGE):
            self.chat.handle_message(pid, int(t), p)
        else:
            self.cer.ingest(d)                           # HELLO re-acks, deferred traffic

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
            self.cer.check_equivocation(self.drop)
            while self._failed_events:
                p = self._failed_events.pop(0)
                if p in self.live:
                    self.dm.channel_failed(self.seat(p))
            if self.abort:
                raise SessionAborted(self.abort)

    def send_pass(self, age: int, turn: int, cards: List[str]):
        out_n, _ = self.neighbors(age)
        self.mesh.send(out_n, MsgType.HAND_PASS, {"age": age, "turn": turn, "cards": cards})
        self.last_sent = {"age": age, "turn": turn, "cards": cards, "to": out_n}

    # ---------------------------------------------------------------- verification / application
    def verify(self, pid: int, key: tuple, rev: dict, ann: dict) -> Optional[Tuple[str, str]]:
        """Check another peer's reveal + announcement. -> (ERROR code, detail) or None."""
        commit = self.commits[key].get(pid)
        if commit is None:
            return "OUT_OF_PHASE", "CARD_REVEAL without a CARD_COMMIT"
        if "card_id" in rev and card_commitment(rev["card_id"], rev["action"], rev["nonce"]) != commit["commitment"]:
            return "COMMITMENT_MISMATCH", "CARD_REVEAL does not match CARD_COMMIT"
        if "card_id" in rev and rev["card_id"] not in self.db.cards:
            return "MALFORMED_MESSAGE", f"unknown card {rev['card_id']!r} in CARD_REVEAL"
        # WONDER_STAGE / DISCARD omit card_id unless voluntarily disclosed (7.8 step 3); a disclosed one is verified above
        fallback = rev["action"] in ("BUILD", "WONDER_STAGE") and ann["action"] == "DISCARD"   # 7.9: no neighbour sold
        if not fallback and (ann["action"] != rev["action"] or
                             (rev["action"] == "BUILD" and ann["card_id"] != rev["card_id"])):
            return "COMMITMENT_MISMATCH", "ACTION_ANNOUNCE contradicts CARD_REVEAL"
        tab, age = self.tabs[pid], key[0]
        if ann["action"] == "BUILD":
            card = self.db.cards.get(ann["card_id"])
            if card is None:
                return "MALFORMED_MESSAGE", f"unknown card {ann['card_id']!r}"
            paid = ann["cost_paid"]
            if paid["resources_bought"]:
                if tab.has(card.name):
                    return "MALFORMED_MESSAGE", f"{card.name} was already built"
                l, r = self.neighbors_of(pid)
                nbs = {LEFT: (self.seat(l), self.tabs[l].producers), RIGHT: (self.seat(r), self.tabs[r].producers)}
                why = verify_cost_paid(paid, card.cost.counter(), card.cost.coins, tab.producers, nbs,
                                       self.discounts(tab), tab.coins)
                if why:
                    return "MALFORMED_MESSAGE", f"dishonest cost_paid for {card.name}: {why} (7.9)"
            elif classify_build(tab, card, age, paid["coins"]) is None:
                return "MALFORMED_MESSAGE", (f"illegal BUILD of {card.name} with cost_paid.coins={paid['coins']}: "
                                             "already built / not affordable / not chained (7.8 step 5, 7.9)")
        elif ann["action"] == "WONDER_STAGE":
            stage = tab.next_stage()
            if stage is None or ann["stage_index"] != stage.index:
                return "MALFORMED_MESSAGE", f"illegal wonder stage {ann['stage_index']} (built {tab.stages})"
            paid = ann.get("cost_paid")
            if paid and paid["resources_bought"]:
                l, r = self.neighbors_of(pid)
                nbs = {LEFT: (self.seat(l), self.tabs[l].producers), RIGHT: (self.seat(r), self.tabs[r].producers)}
                why = verify_cost_paid(paid, stage.cost.counter(), stage.cost.coins, tab.producers, nbs,
                                       self.discounts(tab), tab.coins)
                if why:
                    return "MALFORMED_MESSAGE", f"dishonest cost_paid for wonder stage {stage.index}: {why} (7.9)"
            elif not tab.can_pay(stage.cost):
                return "MALFORMED_MESSAGE", f"wonder stage {stage.index} is unaffordable (7.9)"
        return None

    # ---- free builds: Halikarnassus (discard pile) and Babylon B stage 2 (the final unplayed card)  [R4]
    def bonus_owed(self, pid: int, turn: int) -> Optional[str]:
        tab = self.tabs[pid]
        if tab.halik_pending > 0:
            return "HALIKARNASSUS"
        if turn == 6 and tab.babylon_free():
            return "BABYLON"
        return None

    def bonus_options(self, via: str) -> List[str]:
        tab = self.tabs[self.me]
        pool = self.pile if via == "HALIKARNASSUS" else self.hand
        return [c for c in sorted(set(pool)) if not tab.has(c)]

    def verify_bonus(self, pid: int, age: int, via: str, a: dict) -> Optional[str]:
        if a.get("via") != via:
            return f"free-build announce via {a.get('via')} but peer is owed {via}"
        if a["action"] == "SKIP":
            return None
        card = self.db.cards.get(a["card_id"])
        if card is None:
            return f"unknown card {a['card_id']!r}"
        if self.tabs[pid].has(card.name):
            return f"{card.name} was already built"
        if via == "HALIKARNASSUS":
            return None if card.name in self.pile else f"{card.name} is not in the discard pile"
        in_deck = card.name in self.db.age_cards[age] or (age == 3 and card.name in self.db.guilds)
        if not in_deck:
            return f"{card.name} cannot come from the discard pile / final card of this Age"
        return None

    def bonus_phase(self, key: tuple, pids: List[int]):
        age, turn = key
        owed = {p: v for p in pids if p in self.live for v in [self.bonus_owed(p, turn)] if v}
        if not owed:
            return
        slot = self.bonus.setdefault(key, {})
        if self.me in owed:
            via = owed[self.me]
            pick = self.strategy.choose_bonus(self.bonus_options(via)) if hasattr(self.strategy, "choose_bonus") \
                else (self.bonus_options(via) or [None])[0]
            ann = {"action": "BUILD", "age": age, "turn": turn, "via": via, "card_id": pick} if pick else \
                  {"action": "SKIP", "age": age, "turn": turn, "via": via}
            slot[self.me] = ann
            self.mesh.broadcast(MsgType.ACTION_ANNOUNCE, ann, exclude=self.dropped)
            self.say(f"{via} free build: {pick or 'nothing available (SKIP)'}")
        self.wait(lambda: all(p in slot or p not in self.live for p in owed), self.timers.t_turn_timeout)
        jobs = []
        for pid in self.setup.ring:
            if pid not in owed or pid not in self.live:
                continue
            via, tab, a = owed[pid], self.tabs[pid], slot.get(pid)
            if a is None:
                self.miss(pid, f"no {via} free-build ACTION_ANNOUNCE")
                tab.halik_pending = 0
                continue
            if pid != self.me:
                why = self.verify_bonus(pid, age, via, a)
                if why:
                    self.raise_error("MALFORMED_MESSAGE", pid, why)
                    self.drop(pid, "PROTOCOL_VIOLATION", why)
                    continue
            if via == "HALIKARNASSUS":
                tab.halik_pending -= 1
            if a["action"] == "BUILD":
                card = self.db.cards[a["card_id"]]
                tab.add_card(card)
                self.public_log.add({"age": age, "turn": turn, "seat": tab.seat, "peer": pid, "action": "BUILD",
                                     "card_id": card.name, "via": via,
                                     "cost_paid": {"coins": 0, "resources_bought": []}})
                jobs.append((tab, card.effect_text))
                if via == "HALIKARNASSUS" and card.name in self.pile:
                    self.pile.remove(card.name)          # every peer removes it: the pile is public
                elif via == "BABYLON" and pid == self.me and card.name in self.hand:
                    self.hand.remove(card.name)
        self.settle_coins(jobs)

    def apply(self, pid: int, ann: dict) -> Optional[Tuple[Tableau, str]]:
        """Append a verified announcement to the Public Log and update that peer's Tableau. Returns a pending
        'coins per counted item' job (Bazar, Vineyard, Haven, ...) to settle once the whole turn is applied."""
        tab = self.tabs[pid]
        ev = {"age": ann["age"], "turn": ann["turn"], "seat": tab.seat, "peer": pid, "action": ann["action"]}
        job = None
        if ann["action"] == "BUILD":
            card = self.db.cards[ann["card_id"]]
            coins = ann["cost_paid"]["coins"]
            if classify_build(tab, card, ann["age"], coins) == "olympia":
                tab.free_used.add(ann["age"])
            tab.coins -= coins
            self.credit_sellers(pid, tab, ann["cost_paid"])
            tab.add_card(card)
            ev.update(card_id=card.name, cost_paid=ann["cost_paid"])
            job = (tab, card.effect_text)
        elif ann["action"] == "WONDER_STAGE":
            stage = tab.next_stage()
            paid = ann.get("cost_paid")
            if paid:                                             # stage paid with resources bought from neighbours (R3)
                tab.coins -= paid["coins"]
                self.credit_sellers(pid, tab, paid)
                ev["cost_paid"] = paid
            tab.add_stage(stage)
            ev["stage_index"] = stage.index
            job = (tab, stage.effect_text)
        else:
            tab.coins += DISCARD_COINS
        self.public_log.add(ev)
        return job

    def credit_sellers(self, pid: int, tab: Tableau, paid: dict):
        """Sellers earn what the buyer paid (Section 7.9)."""
        left, right = self.neighbors_of(pid)
        for b in paid["resources_bought"]:
            seller = self.setup.peer_at(b["from_seat"])
            side = LEFT if seller == left else RIGHT
            self.tabs[seller].coins += b["qty"] * price_per_unit(self.discounts(tab), b["resource"], side)

    def settle_coins(self, jobs: List[Tuple[Tableau, str]]):
        """Section 3 yellow/wonder 'gain N coins per card' effects, evaluated on the board state AFTER every
        BUILD/WONDER_STAGE of the turn was applied (all choices are simultaneous), so order never matters."""
        for tab, text in jobs:
            rule = per_coin_rule(text)
            if not rule:
                continue
            each, what, scopes = rule
            left, right = self.neighbors_of(tab.peer_id)
            boards = {"SELF": tab, "LEFT": self.tabs[left], "RIGHT": self.tabs[right]}
            tab.coins += each * sum(boards[s].count(what) for s in scopes)

    def trade(self, tab: Tableau, cost: Cost):
        """Section 7.9: buy what own production lacks from the neighbours. -> (TradeResult, {side: seat})."""
        l, r = self.neighbors_of(self.me)
        seats = {LEFT: self.seat(l), RIGHT: self.seat(r)}
        trader = self.trader = ResourceTrader({LEFT: l, RIGHT: r},
                                              lambda peer, t, pl: self.mesh.send(peer, MsgType(t), pl),
                                              self.timers.t_resource_timeout, self.seat, self.say)
        res = self.blocking(lambda: trader.acquire(cost.counter(), tab.producers, self.tabs[l].producers,
                                                   self.tabs[r].producers, discounts_of(tab), tab.coins,
                                                   cost.coins))
        for v in res.violations:
            self.raise_error(v.code, v.peer, v.detail)
        if res.incident:                                     # private failure: needs the Part 8 consensus
            self.dm.start_resource_incident(res.incident["offending_peer"], res.incident["detail"])
        return res, seats

    # ---------------------------------------------------------------- one Draft Turn (7.8)
    def commit_barrier(self, key: tuple):
        """Wait for every live peer's CARD_COMMIT. A peer whose commit has not arrived after T_TURN_TIMEOUT is charged one
        barrier miss immediately (RFC 11.3: two consecutive missed barriers => DISCONNECTED). A peer that still answers
        PINGs is merely late (typically it waits for a hand from a crashed neighbour): the miss stays on its record,
        but this turn keeps waiting for it (hard cap 2 more windows, RFC 12.4 stall guard) so that every peer applies
        the same set of actions and the Public Logs cannot diverge."""
        t_out = self.timers.t_turn_timeout
        age, turn = key
        self.wait(lambda: all(p in self.commits[key] for p in self.live_others()), t_out)
        missing = [p for p in self.live_others() if p not in self.commits[key]]
        alive = self.probe(missing)
        charged = set(missing)
        for p in missing:
            if p in self.live:
                self.miss(p, f"no CARD_COMMIT for age {age} turn {turn} within T_TURN_TIMEOUT")
        late = [p for p in missing if p in self.live and p in alive and p not in self.commits[key]]
        if late:
            self.say(f"peers {late} are late but still answering: waiting up to {2 * t_out}s more (RFC 12.4 stall guard)")
            self.wait(lambda: all(p in self.commits[key] or p not in self.live for p in late), 2 * t_out)
        for p in self.live_others():
            if p in self.commits[key] and p not in charged:
                self.misses[p] = 0

    def play_turn(self, age: int, turn: int):
        key, me, tab = (age, turn), self.me, self.tabs[self.me]
        self.cur = key
        for store in (self.commits, self.reveals, self.announces, self.passes):
            store.setdefault(key, {})
        self.hand_history[key] = list(self.hand)
        expect = 8 - turn
        if len(self.hand) != expect:
            self.say(f"WARNING: hand has {len(self.hand)} card(s), expected {expect} (a neighbour was disconnected?)")

        # 1. COMMIT
        self.seller.reset_turn()
        nb = self.nb()
        opts = legal_options(tab, self.hand, self.db, age, nb)
        card, action = self.strategy.choose(View(age, turn, list(self.hand), tab, self.tabs, self.db, opts))
        if (card, action) not in opts:
            raise ValueError(f"illegal choice {(card, action)}")
        nonce = os.urandom(32).hex()
        commit = {"age": age, "turn": turn, "commitment": card_commitment(card, action, nonce)}
        self.commits[key][me] = commit
        self.mesh.broadcast(MsgType.CARD_COMMIT, commit, exclude=self.dropped)

        # 2. Barrier: one CARD_COMMIT from every currently-live peer, or T_TURN_TIMEOUT
        self.commit_barrier(key)

        # 3. REVEAL (card_id only for BUILD)
        rev = {"age": age, "turn": turn, "action": action, "nonce": nonce}
        if action == "DISCARD" and self.pile_public:
            rev["card_id"] = card                  # voluntary disclosure (7.8 step 3): lets a Halikarnassus owner see the pile
        if action == "BUILD":
            rev["card_id"] = card
        self.reveals[key][me] = rev
        self.mesh.broadcast(MsgType.CARD_REVEAL, rev, exclude=self.dropped)

        # 4. RESOLVE (private): the committed card leaves my hand
        self.hand.remove(card)

        # 5. ANNOUNCE (public)
        ann = {"action": action, "age": age, "turn": turn}
        if action == "BUILD":
            pay = choose_payment(tab, self.db.cards[card], age)
            if pay:
                ann.update(card_id=card, cost_paid={"coins": pay[0], "resources_bought": []})
            else:
                res, seats = self.trade(tab, self.db.cards[card].cost)
                if res.ok:
                    ann.update(card_id=card, cost_paid=build_cost_paid(res.plan, seats))
                else:
                    self.say(f"could not obtain the resources for {card}: DISCARD instead (7.9)")
                    ann = {"action": "DISCARD", "age": age, "turn": turn}
                    action = "DISCARD"
        elif action == "WONDER_STAGE":
            stage = tab.next_stage()
            ann["stage_index"] = stage.index
            if not tab.can_pay(stage.cost):                      # buy the missing resources from a neighbour (R3)
                res, seats = self.trade(tab, stage.cost)
                if res.ok:
                    ann["cost_paid"] = build_cost_paid(res.plan, seats)
                else:
                    self.say(f"could not obtain the resources for wonder stage {stage.index}: DISCARD instead (7.9)")
                    ann = {"action": "DISCARD", "age": age, "turn": turn}
                    action = "DISCARD"
        self.announces[key][me] = ann
        self.mesh.broadcast(MsgType.ACTION_ANNOUNCE, ann, exclude=self.dropped)
        self.say(f"Age {ROMAN[age]} Turn {turn}: {action}" + (f" {card}" if action == "BUILD" else ""))

        # public-log barrier: reveal + announcement of everyone who committed
        parts = [p for p in self.live if p in self.commits[key]]
        self.wait(lambda: all(p not in self.live or (p in self.reveals[key] and p in self.announces[key])
                              for p in parts), self.timers.t_turn_timeout + 2 * self.timers.t_resource_timeout)
        jobs = []
        accepted = []
        for pid in self.setup.ring:                          # pass 1: verify everyone against the PRE-turn state
            if pid not in self.live or pid not in parts:
                continue
            r, a = self.reveals[key].get(pid), self.announces[key].get(pid)
            if r is None or a is None:
                self.miss(pid, f"no CARD_REVEAL/ACTION_ANNOUNCE for age {age} turn {turn}")
                continue
            if pid != me:                                    # my own record is trusted; everyone else is verified
                problem = self.verify(pid, key, r, a)
                if problem:
                    self.raise_error(problem[0], pid, problem[1])
                    if problem[0] != "OUT_OF_PHASE":                 # PROTOCOL_VIOLATION: excluded by every honest peer
                        self.drop(pid, "PROTOCOL_VIOLATION", problem[1])
                    continue
            accepted.append((pid, a))
        for pid, a in accepted:                              # pass 2: apply (identical order on every peer)
            job = self.apply(pid, a)
            if job:
                jobs.append(job)
        self.settle_coins(jobs)
        self.bonus_phase(key, [p for p, _ in accepted])
        for pid, a in accepted:                                 # this turn's disclosed discards join the pile afterwards
            r = self.reveals[key].get(pid)
            if self.pile_public and a["action"] == "DISCARD" and r and "card_id" in r:
                self.pile.append(r["card_id"])

        # 6. PASS: Turn 6 passes an empty array (the 2nd card is silently set aside, never announced)
        cards = list(self.hand) if turn < 6 else []
        if turn == 6:
            self.hand = []
        self.send_pass(age, turn, cards)
        stalls = 0
        while True:
            out_n, in_n = self.neighbors(age)
            if self.last_sent["to"] != out_n:                # my outbound neighbour was disconnected: re-route
                self.send_pass(age, turn, cards)
            if in_n in self.passes[key]:
                break
            if self.wait(lambda: in_n in self.passes[key] or in_n not in self.live or out_n not in self.live,
                         self.timers.t_turn_timeout):
                continue
            stalls += 1
            self.say(f"waiting for HAND_PASS from peer {in_n} (age {age} turn {turn}), stall #{stalls}")
            if in_n in self.cer.failed_channels:
                self.say(f"!! channel to peer {in_n} FAILED (RETRY_MAX): this turn cannot complete (RFC 12.4)")
            if in_n not in self.commits[key] or in_n not in self.probe([in_n]):
                self.miss(in_n, "HAND_PASS never arrived")
            if turn == 6 and in_n not in self.passes[key]:
                # the Turn-6 HAND_PASS carries an empty array: nothing is lost by moving on, and refusing to would
                # wedge the end of an Age behind a neighbour that crashed on its last turn
                self.say(f"proceeding without the (empty) Turn-6 HAND_PASS from peer {in_n}")
                return
            if stalls >= 3:      # RFC 12.4: a lost HAND_PASS stalls the turn; Part 8 owns real recovery
                raise SessionAborted(f"stalled {stalls} x T_TURN_TIMEOUT waiting for HAND_PASS from peer {in_n}")
        got = self.passes[key][in_n]["cards"]
        valid = [c for c in got if c in self.db.cards]
        expected = 7 - turn if turn < 6 else 0               # Turn 6: the pass MUST carry an empty cards array
        if len(got) != expected or len(valid) != len(got):
            self.raise_error("MALFORMED_MESSAGE", in_n, f"HAND_PASS has {len(got)} card(s) "
                             f"({len(valid)} known), expected {expected}")
        if turn < 6:
            self.hand = valid

    # ---------------------------------------------------------------- run
    def replay_deferred(self):
        """Part 4 queued every message it did not understand (a fast peer's CARD_COMMIT can arrive before this peer
        finished its own ceremony); feed them through the draft intake before the first turn."""
        pending = list(self.cer.deferred)
        self.cer.deferred.clear()
        for d in pending:
            self.ingest(d)

    def run(self) -> dict:
        try:
            self.replay_deferred()
            seat = self.seat(self.me)
            for age in (1, 2, 3):
                self.state = f"DEALT(Age={ROMAN[age]})"
                self.hand = list(self.setup.hand(age, seat))     # Section 7.7: local deal, never transmitted
                self.say(f"Age {ROMAN[age]} dealt: {self.hand}")
                for turn in range(1, 7):
                    self.play_turn(age, turn)
                self.state = f"AGE_END(Age={ROMAN[age]})"
                tokens = self.blocking(lambda a=age: self.scoring.run_age_end(a, self.timers.t_turn_timeout))
                self.say(f"Age {ROMAN[age]} complete; military tokens (by seat): {tokens}")
            self.state = "SCORING"
            self.game_end = self.blocking(lambda: self.scoring.run_scoring(self.timers.t_score_timeout))
            self.say(f"GAME_END: {self.game_end}")
        except SessionAborted as e:
            self.state = "ABORTED"
            self.say(f"ABORTED: {e}")
            self.result = {"ok": False, "peer": self.me, "reason": str(e), "dropped": dict(self.dropped)}
            return self.result
        self.result = {"ok": True, "peer": self.me, "digest": self.public_log.digest(self.tabs),
                       "dropped": dict(self.dropped), "events": len(self.public_log.events),
                       "tableaus": {t.seat: t.summary() for t in self.tabs.values()},
                       "raised": list(self.raised), "game_end": self.game_end,
                       "scores": {s: self.scoring.compute_scores(s) for s in sorted(self.scoring.live)}}
        self.state = "GAME_OVER"
        self.out(self.score_report())
        self.say(f"DRAFT COMPLETE: {self.result['events']} public-log events, "
                 f"PUBLIC LOG DIGEST {self.result['digest']}")
        if self.print_log:
            self.out(self.format_log())
        return self.result

    def score_report(self) -> str:
        cats = ("military", "treasury", "wonder", "civilian", "scientific", "commercial", "guilds", "total")
        lines = ["  seat  peer  " + "  ".join(f"{c[:5]:>5}" for c in cats)]
        for seat in sorted(self.scoring.live):
            sc = self.scoring.compute_scores(seat)
            lines.append(f"  {seat:>4}  {self.setup.ring[seat]:>4}  " + "  ".join(f"{sc[c]:>5}" for c in cats))
        if self.game_end:
            lines.append(f"  WINNER: seat {self.game_end['winner_seat']}")
        return "\n".join(lines)

    def format_log(self) -> str:
        lines = []
        for e in self.public_log.sorted_events():
            what = e.get("card_id", e.get("stage_index", ""))
            lines.append(f"  A{e['age']} T{e['turn']} seat {e['seat']} (peer {e['peer']}): {e['action']} {what}")
        return "\n".join(lines)

    def tableau_report(self) -> str:
        lines = []
        for pid in self.setup.ring:
            t = self.tabs[pid]
            lines.append(f"  seat {t.seat} peer {pid}{' (me)' if pid == self.me else ''}"
                         f"{' [DISCONNECTED]' if pid in self.dropped else ''}: "
                         f"{t.board.name}/{t.board.side} coins={t.coins} stages={t.stages}/{len(t.board.stages)} "
                         f"shields={t.shields} built={sorted(t.built)}")
        return "\n".join(lines)

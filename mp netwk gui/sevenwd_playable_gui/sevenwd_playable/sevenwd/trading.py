"""7WD Part 6 - Resource Trading (RFC 7WD-1 Sections 7.9 and 8.3: RESOURCE_QUERY, RESOURCE_OFFER, RESOURCE_BUY,
plus the TIMEOUT incident report of ERROR). Standard library only; talks to the mesh through plain callables."""
from __future__ import annotations

import json
import secrets
import threading
import time

from collections import Counter
from dataclasses import dataclass, field
from typing import Callable, Dict, FrozenSet, Iterable, List, Optional, Sequence, Tuple

from .cards import Producer                       # one Producer class for the whole project
from .config import Timers

# ----------------------------------------------------------------------------------------------------------------
# Constants
# ----------------------------------------------------------------------------------------------------------------
RESOURCE_QUERY, RESOURCE_OFFER, RESOURCE_BUY, ERROR = 0x0E, 0x0F, 0x10, 0x14
MSG_NAMES = {RESOURCE_QUERY: "RESOURCE_QUERY", RESOURCE_OFFER: "RESOURCE_OFFER", RESOURCE_BUY: "RESOURCE_BUY",
             ERROR: "ERROR"}
RAW = frozenset({"WOOD", "ORE", "STONE", "CLAY"})
MANUFACTURED = frozenset({"GLASS", "PAPYRUS", "TEXTILE"})
RESOURCES = RAW | MANUFACTURED
BASE_PRICE = 2                  # Section 7.9: base price per unit
DISCOUNT_PRICE = 1              # Section 7.9: discounted price per unit
LEFT, RIGHT = "LEFT", "RIGHT"   # direction of the SELLER as seen from the BUYER
T_RESOURCE_TIMEOUT = Timers().t_resource_timeout        # Section 10 default (seconds)


# ----------------------------------------------------------------------------------------------------------------
# Data model
# ----------------------------------------------------------------------------------------------------------------
@dataclass(frozen=True)
class Discount:
    """Buyer-side 1-coin price for `resources` when the seller is on one of `sides` (as seen from the buyer)."""
    resources: FrozenSet[str]
    sides: FrozenSet[str]


WEST_TRADING_POST = Discount(RAW, frozenset({LEFT}))
EAST_TRADING_POST = Discount(RAW, frozenset({RIGHT}))
MARKETPLACE = Discount(MANUFACTURED, frozenset({LEFT, RIGHT}))
OLYMPIA_B_STAGE_1 = Discount(RAW, frozenset({LEFT, RIGHT}))
DISCOUNTS_BY_SOURCE = {"West Trading Post": WEST_TRADING_POST, "East Trading Post": EAST_TRADING_POST,
                       "Marketplace": MARKETPLACE, "Olympia B stage 1": OLYMPIA_B_STAGE_1}


@dataclass(frozen=True)
class Purchase:
    side: str            # LEFT / RIGHT : which neighbour sells
    resource: str
    qty: int
    unit_price: int

    @property
    def coins(self) -> int:
        return self.qty * self.unit_price


@dataclass
class Plan:
    coin_cost: int                       # coins printed on the card (0 for resource-only costs)
    purchases: List[Purchase] = field(default_factory=list)

    @property
    def trade_coins(self) -> int:
        return sum(p.coins for p in self.purchases)

    @property
    def total_coins(self) -> int:
        return self.coin_cost + self.trade_coins


# ----------------------------------------------------------------------------------------------------------------
# Payload validation (Section 8.3) and a tiny message codec
# ----------------------------------------------------------------------------------------------------------------
class MalformedMessage(ValueError):
    pass


def _uint(v, lo=0, hi=10 ** 9) -> bool:
    return isinstance(v, int) and not isinstance(v, bool) and lo <= v <= hi


def validate_payload(msg_type: int, p) -> None:
    if not isinstance(p, dict):
        raise MalformedMessage("payload must be a JSON object")

    def need(fields: Dict[str, Callable[[object], bool]]):
        for k, ok in fields.items():
            if k not in p or not ok(p[k]):
                raise MalformedMessage(f"{MSG_NAMES.get(msg_type, hex(msg_type))}: bad or missing field {k!r}")
    is_res = lambda v: isinstance(v, str) and v in RESOURCES
    if msg_type == RESOURCE_QUERY:
        need({"resource": is_res, "qty": lambda v: _uint(v, 1)})
    elif msg_type == RESOURCE_OFFER:
        need({"resource": is_res, "qty_available": _uint, "price_per_unit": _uint})
    elif msg_type == RESOURCE_BUY:
        need({"resource": is_res, "qty": lambda v: _uint(v, 1), "coins": _uint})
    elif msg_type == ERROR:
        need({"code": lambda v: v == "TIMEOUT" or isinstance(v, str), "offending_peer": _uint,
              "detail": lambda v: isinstance(v, str) and len(v) <= 512})
        if p.get("code") == "TIMEOUT" and not (isinstance(p.get("incident_id"), str) and len(p["incident_id"]) == 16
                                                and all(c in "0123456789abcdef" for c in p["incident_id"])):
            raise MalformedMessage("ERROR TIMEOUT needs a 16-hex-char incident_id (Section 7.9)")
    else:
        raise MalformedMessage(f"phase 6 does not handle message type 0x{msg_type:02X}")


def encode_message(msg_type: int, payload: dict) -> bytes:
    validate_payload(msg_type, payload)
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def decode_message(msg_type: int, data: bytes) -> dict:
    try:
        payload = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        raise MalformedMessage(f"not valid UTF-8 JSON: {e}")
    validate_payload(msg_type, payload)
    return payload


# ----------------------------------------------------------------------------------------------------------------
# Pricing (Section 7.9)
# ----------------------------------------------------------------------------------------------------------------
def price_per_unit(buyer_discounts: Iterable[Discount], resource: str, seller_side: str) -> int:
    """1 coin if ANY of the buyer's discounts covers this resource and direction (several never stack), else 2.
    `seller_side` is where the seller sits relative to the BUYER (LEFT neighbour / RIGHT neighbour)."""
    for d in buyer_discounts:
        if resource in d.resources and seller_side in d.sides:
            return DISCOUNT_PRICE
    return BASE_PRICE


# ----------------------------------------------------------------------------------------------------------------
# Production arithmetic: matching (can these producers supply these units?) and cheapest payment (min-cost flow)
# ----------------------------------------------------------------------------------------------------------------
def _slots(producers: Iterable[Producer], sellable_only: bool = False) -> List[FrozenSet[str]]:
    return [p.options for p in producers if (p.sellable or not sellable_only) for _ in range(p.qty)]


def can_cover(req: Dict[str, int], producers: Iterable[Producer], sellable_only: bool = False) -> bool:
    """Bipartite matching: every required unit gets its own production slot that can make it."""
    slots = _slots(producers, sellable_only)
    need = [r for r, n in sorted(req.items()) for _ in range(n)]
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


def max_sellable(producers: Iterable[Producer], resource: str) -> int:
    """Most units of `resource` a neighbour can buy from these producers in one trade (sellable slots only)."""
    return sum(1 for opts in _slots(producers, sellable_only=True) if resource in opts)


class _MinCostFlow:
    def __init__(self, n: int):
        self.g: List[list] = [[] for _ in range(n)]

    def add(self, u: int, v: int, cap: int, cost: int) -> Tuple[int, int]:
        self.g[u].append([v, cap, cost, len(self.g[v])])
        self.g[v].append([u, 0, -cost, len(self.g[u]) - 1])
        return u, len(self.g[u]) - 1

    def run(self, s: int, t: int, need: int) -> Tuple[int, int]:
        n, flow, cost, INF = len(self.g), 0, 0, 10 ** 9
        while flow < need:
            dist, prev, inq = [INF] * n, [None] * n, [False] * n
            dist[s] = 0
            queue = [s]
            while queue:
                u = queue.pop(0)
                inq[u] = False
                for i, (v, cap, c, _) in enumerate(self.g[u]):
                    if cap > 0 and dist[u] + c < dist[v]:
                        dist[v], prev[v] = dist[u] + c, (u, i)
                        if not inq[v]:
                            inq[v] = True
                            queue.append(v)
            if dist[t] >= INF:
                break
            push, v = need - flow, t
            while v != s:
                u, i = prev[v]
                push = min(push, self.g[u][i][1])
                v = u
            v = t
            while v != s:
                u, i = prev[v]
                self.g[u][i][1] -= push
                self.g[v][self.g[u][i][3]][1] += push
                v = u
            flow += push
            cost += push * dist[t]
        return flow, cost


def plan_payment(cost_resources: Dict[str, int], own: Sequence[Producer], left: Optional[Sequence[Producer]],
                 right: Optional[Sequence[Producer]], discounts: Iterable[Discount], coins: int,
                 coin_cost: int = 0, exclude_sides: Iterable[str] = ()) -> Optional[Plan]:
    """Cheapest way to cover `cost_resources` from own production plus purchases from the two neighbours.

    Each production slot supplies at most one unit (so a choice card supplies ONE of its resources), neighbour slots
    count only if sellable, every unit costs 0 (own) or the buyer's 1/2-coin price. Returns None when the cost cannot
    be covered or the total (card coins + purchases) exceeds `coins`. Neighbours in `exclude_sides` are not used."""
    discounts = list(discounts)
    exclude = set(exclude_sides)
    demand = {r: n for r, n in cost_resources.items() if n > 0}
    if coin_cost > coins:
        return None
    if not demand:
        return Plan(coin_cost)
    srcs: List[Tuple[str, FrozenSet[str]]] = [("OWN", o) for o in _slots(own)]
    if left is not None and LEFT not in exclude:
        srcs += [(LEFT, o) for o in _slots(left, sellable_only=True)]
    if right is not None and RIGHT not in exclude:
        srcs += [(RIGHT, o) for o in _slots(right, sellable_only=True)]
    rnames = sorted(demand)
    S, T = 0, 1
    rnode = {r: 2 + i for i, r in enumerate(rnames)}
    base = 2 + len(rnames)
    mcf = _MinCostFlow(base + len(srcs))
    for r in rnames:
        mcf.add(S, rnode[r], demand[r], 0)
    edges = []
    for j, (src, opts) in enumerate(srcs):
        for r in rnames:
            if r in opts:
                c = 0 if src == "OWN" else price_per_unit(discounts, r, src)
                edges.append((mcf.add(rnode[r], base + j, 1, c), src, r))
        mcf.add(base + j, T, 1, 0)
    flow, _ = mcf.run(S, T, sum(demand.values()))
    if flow < sum(demand.values()):
        return None
    bought: Counter = Counter()
    for (u, i), src, r in edges:
        if mcf.g[u][i][1] == 0 and src != "OWN":          # unit edge saturated => this slot supplies r
            bought[(src, r)] += 1
    plan = Plan(coin_cost, [Purchase(side, r, n, price_per_unit(discounts, r, side))
                            for (side, r), n in sorted(bought.items())])
    return plan if plan.total_coins <= coins else None


# ----------------------------------------------------------------------------------------------------------------
# Seller side: answer QUERYs with OFFERs, accept matching BUYs (a valid purchase MUST NOT be declined)
# ----------------------------------------------------------------------------------------------------------------
@dataclass
class Sale:
    buyer: int
    resource: str
    qty: int
    coins: int


@dataclass
class Violation:
    code: str            # ERROR code to broadcast (Section 11.2)
    peer: int
    detail: str


class ResourceSeller:
    """`producers()` -> my current production (public Tableau); `resolve_buyer(peer_id)` -> (buyer's discounts,
    my direction as seen from that buyer) - both are public information (Section 7.9)."""

    def __init__(self, me: int, producers: Callable[[], Sequence[Producer]],
                 resolve_buyer: Callable[[int], Tuple[Sequence[Discount], str]],
                 send: Callable[[int, int, dict], object], on_sale: Optional[Callable[[Sale], None]] = None):
        self.me, self._producers, self._resolve, self._send, self._on_sale = me, producers, resolve_buyer, send, on_sale
        self.offers: Dict[Tuple[int, str], Tuple[int, int]] = {}      # (buyer, resource) -> (qty_available, price)
        self.sales: List[Sale] = []
        self._lock = threading.Lock()

    def reset_turn(self):
        with self._lock:
            self.offers.clear()

    def on_message(self, from_peer: int, msg_type: int, payload: dict) -> Optional[Violation]:
        try:
            validate_payload(msg_type, payload)
        except MalformedMessage as e:
            return Violation("MALFORMED_MESSAGE", from_peer, str(e))
        if msg_type == RESOURCE_QUERY:
            return self._query(from_peer, payload)
        if msg_type == RESOURCE_BUY:
            return self._buy(from_peer, payload)
        return Violation("OUT_OF_PHASE", from_peer, f"seller does not handle {MSG_NAMES.get(msg_type, msg_type)}")

    def _query(self, buyer: int, p: dict) -> Optional[Violation]:
        discounts, side = self._resolve(buyer)
        avail = max_sellable(self._producers(), p["resource"])
        price = price_per_unit(discounts, p["resource"], side)
        with self._lock:
            self.offers[(buyer, p["resource"])] = (avail, price)
        self._send(buyer, RESOURCE_OFFER, {"resource": p["resource"], "qty_available": avail,
                                           "price_per_unit": price})              # a query is ALWAYS answered
        return None

    def _buy(self, buyer: int, p: dict) -> Optional[Violation]:
        with self._lock:
            offer = self.offers.get((buyer, p["resource"]))
        if offer is None:
            return Violation("OUT_OF_PHASE", buyer, f"RESOURCE_BUY for {p['resource']} without a prior offer")
        avail, price = offer
        if p["qty"] > avail:
            return Violation("MALFORMED_MESSAGE", buyer, f"bought {p['qty']} {p['resource']}, offered {avail}")
        if p["coins"] != p["qty"] * price:
            return Violation("MALFORMED_MESSAGE", buyer,
                             f"paid {p['coins']} coins for {p['qty']} x {price}-coin {p['resource']}")
        sale = Sale(buyer, p["resource"], p["qty"], p["coins"])
        with self._lock:
            self.sales.append(sale)
        if self._on_sale:
            self._on_sale(sale)
        return None


# ----------------------------------------------------------------------------------------------------------------
# Buyer side
# ----------------------------------------------------------------------------------------------------------------
@dataclass
class TradeResult:
    ok: bool
    plan: Optional[Plan] = None                       # what was finally bought (None on fallback)
    fallback: Optional[str] = None                    # "DISCARD": no neighbour could supply it (Section 7.9)
    silent: List[str] = field(default_factory=list)   # sides that never answered
    refused: List[str] = field(default_factory=list)  # sides that offered too little / overcharged
    incident: Optional[dict] = None                   # ERROR{TIMEOUT} payload to broadcast, if someone was silent
    violations: List[Violation] = field(default_factory=list)

    @property
    def coins_spent(self) -> int:
        return self.plan.trade_coins if self.plan else 0


class ResourceTrader:
    """Buyer: query -> offer -> buy. `neighbors` maps LEFT/RIGHT to peer ids."""

    def __init__(self, neighbors: Dict[str, int], send: Callable[[int, int, dict], object],
                 t_resource_timeout: float = T_RESOURCE_TIMEOUT, seat_of: Callable[[int], int] = lambda p: p,
                 log: Callable[[str], None] = lambda m: None):
        self.neighbors, self._send, self.timeout, self.seat_of, self.log = neighbors, send, t_resource_timeout, seat_of, log
        self._offers: Dict[Tuple[int, str], dict] = {}
        self._cv = threading.Condition()

    def deliver(self, from_peer: int, msg_type: int, payload: dict) -> Optional[Violation]:
        """Feed every received RESOURCE_OFFER here."""
        if msg_type != RESOURCE_OFFER:
            return Violation("OUT_OF_PHASE", from_peer, f"buyer expects RESOURCE_OFFER, got {MSG_NAMES.get(msg_type, msg_type)}")
        try:
            validate_payload(msg_type, payload)
        except MalformedMessage as e:
            return Violation("MALFORMED_MESSAGE", from_peer, str(e))
        with self._cv:
            self._offers[(from_peer, payload["resource"])] = dict(payload)
            self._cv.notify_all()
        return None

    # ---- one attempt against a fixed plan: query everyone, wait (re-asking once), then buy only if ALL offers fit
    def _attempt(self, plan: Plan) -> Tuple[bool, List[str], List[str], List[Violation]]:
        wants = [(p, self.neighbors[p.side]) for p in plan.purchases]
        with self._cv:
            for _, peer in wants:
                for p, pp in wants:
                    self._offers.pop((pp, p.resource), None)
        def ask(subset):
            for p, peer in subset:
                self._send(peer, RESOURCE_QUERY, {"resource": p.resource, "qty": p.qty})

        def answered(p, peer) -> bool:
            return (peer, p.resource) in self._offers

        ask(wants)
        for attempt in (1, 2):
            end = time.monotonic() + self.timeout
            with self._cv:
                while not all(answered(p, peer) for p, peer in wants):
                    left = end - time.monotonic()
                    if left <= 0:
                        break
                    self._cv.wait(left)
            missing = [(p, peer) for p, peer in wants if not answered(p, peer)]
            if not missing:
                break
            if attempt == 1:
                self.log(f"no RESOURCE_OFFER within T_RESOURCE_TIMEOUT: re-sending RESOURCE_QUERY once to "
                         f"{sorted({peer for _, peer in missing})}")
                ask(missing)
        silent = sorted({p.side for p, peer in wants if not answered(p, peer)})
        if silent:
            return False, silent, [], []
        refused, violations = [], []
        for p, peer in wants:
            o = self._offers[(peer, p.resource)]
            if o["qty_available"] < p.qty:
                refused.append(p.side)
            elif o["price_per_unit"] > p.unit_price:
                refused.append(p.side)
                violations.append(Violation("MALFORMED_MESSAGE", peer, f"offered {p.resource} at "
                                            f"{o['price_per_unit']} coins/unit, I compute {p.unit_price}"))
        if refused:
            return False, [], sorted(set(refused)), violations
        for p, peer in wants:                                           # every offer fits: now BUY
            price = self._offers[(peer, p.resource)]["price_per_unit"]  # coins = qty x price MOST RECENTLY offered
            self._send(peer, RESOURCE_BUY, {"resource": p.resource, "qty": p.qty, "coins": p.qty * price})
        return True, [], [], []

    def acquire(self, cost_resources: Dict[str, int], own: Sequence[Producer], left: Optional[Sequence[Producer]],
                right: Optional[Sequence[Producer]], discounts: Iterable[Discount], coins: int,
                coin_cost: int = 0) -> TradeResult:
        """Obtain what own production cannot make. If no neighbour supplies it in time the result says
        fallback == "DISCARD": broadcast ACTION_ANNOUNCE DISCARD (+3 coins) instead of the BUILD (Section 7.9)."""
        discounts = list(discounts)
        result = TradeResult(False)
        excluded: set = set()
        while True:
            plan = plan_payment(cost_resources, own, left, right, discounts, coins, coin_cost, excluded)
            if plan is None:
                result.fallback = "DISCARD"
                break
            if not plan.purchases:                                      # own production is enough
                result.ok, result.plan = True, plan
                return result
            ok, silent, refused, violations = self._attempt(plan)
            result.violations += violations
            if ok:
                result.ok, result.plan = True, plan
                return result
            for s in silent:
                if s not in result.silent:
                    result.silent.append(s)
            for s in refused:
                if s not in result.refused:
                    result.refused.append(s)
            excluded |= set(silent) | set(refused)                      # try the other neighbour, if it produces it
        if result.silent:
            side = result.silent[0]
            peer = self.neighbors[side]
            result.incident = {"code": "TIMEOUT", "offending_peer": self.seat_of(peer),
                               "detail": f"no RESOURCE_OFFER from {side} neighbour (peer {peer}) after a re-query",
                               "incident_id": secrets.token_hex(8)}
        return result


# ----------------------------------------------------------------------------------------------------------------
# Public Log check for every other peer (Section 7.8 step 5 + 7.9): is an announced cost_paid honest?
# ----------------------------------------------------------------------------------------------------------------
def build_cost_paid(plan: Plan, seat_of_side: Dict[str, int]) -> dict:
    """ACTION_ANNOUNCE BUILD.cost_paid: coins = TOTAL coins the builder paid (card coins + purchases)."""
    return {"coins": plan.total_coins,
            "resources_bought": [{"from_seat": seat_of_side[p.side], "resource": p.resource, "qty": p.qty}
                                 for p in plan.purchases]}


def verify_cost_paid(cost_paid: dict, cost_resources: Dict[str, int], coin_cost: int, own: Sequence[Producer],
                     neighbors: Dict[str, Tuple[int, Sequence[Producer]]], discounts: Iterable[Discount],
                     coins_before: Optional[int] = None) -> Optional[str]:
    """None if honest, else the reason. `neighbors` maps LEFT/RIGHT -> (seat, producers) of the builder's neighbours."""
    discounts = list(discounts)
    side_of_seat = {seat: side for side, (seat, _) in neighbors.items()}
    per_side: Dict[str, Counter] = {LEFT: Counter(), RIGHT: Counter()}
    total = coin_cost
    for b in cost_paid.get("resources_bought", []):
        side = side_of_seat.get(b["from_seat"])
        if side is None:
            return f"resources bought from seat {b['from_seat']}, who is not a neighbour"
        per_side[side][b["resource"]] += b["qty"]
        total += b["qty"] * price_per_unit(discounts, b["resource"], side)
    if cost_paid["coins"] != total:
        return f"cost_paid.coins={cost_paid['coins']} but the purchases cost {total}"
    if coins_before is not None and coins_before < total:
        return f"builder had {coins_before} coins but paid {total}"
    for side, bought in per_side.items():
        if bought and not can_cover(dict(bought), neighbors[side][1], sellable_only=True):
            return f"{side} neighbour cannot sell {dict(bought)} (production / not sellable)"
    remaining = Counter(cost_resources)
    for bought in per_side.values():
        for r, n in bought.items():
            if n > remaining[r]:
                return f"bought {n} {r}, only {remaining[r]} needed"
            remaining[r] -= n
    if not can_cover({r: n for r, n in remaining.items() if n > 0}, own):
        return "own production does not cover the rest of the cost"
    return None



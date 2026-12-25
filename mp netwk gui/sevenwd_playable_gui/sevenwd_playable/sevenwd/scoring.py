"""7WD Part 7 - Age End & Scoring (RFC 7WD-1 Sections 7.10-7.11): AGE_END, SCORE_REPORT, GAME_END.
Works on the Public Log (seats) and a ScoreDB built from the package CardDB (no openpyxl needed)."""
import re
import threading
import time
from itertools import product

MSG_AGE_END, MSG_SCORE_REPORT, MSG_GAME_END, MSG_ERROR = 0x11, 0x12, 0x13, 0x14
from .config import DISCARD_COINS, STARTING_COINS, Timers
T_TURN_TIMEOUT = Timers().t_turn_timeout
T_SCORE_TIMEOUT = Timers().t_score_timeout
RAW = {"WOOD", "ORE", "STONE", "CLAY"}
MANUFACTURED = {"GLASS", "PAPYRUS", "TEXTILE"}
AGE_VICTORY = {1: 1, 2: 3, 3: 5}
DEFEAT_TOKEN = -1
START_COINS = STARTING_COINS
SCORE_CATEGORIES = ("military", "treasury", "wonder", "civilian", "scientific", "commercial", "guilds")
SCORE_FIELDS = SCORE_CATEGORIES + ("total",)


_EACH_COIN_RE = re.compile(
    r"Gain (\d+) coins? (?:and (\d+) Victory Points? )?for each (.+?) on (.+)$")
_EACH_VP_RE = re.compile(r"Gain (\d+) Victory Points? for each (.+?) on (.+)$")
_FIXED_VP_RE = re.compile(r"(\d+) Victory Points? \(fixed")
_SHIELD_RE = re.compile(r"(\d+) Military Shields?")
_COIN_NOW_RE = re.compile(r"Gain (\d+) coins? immediately")


def _parse_thing(text):
    text = text.strip()
    if "Wonder stage" in text:
        return ("stage", None)
    if "Defeat token" in text:
        return ("defeat", None)
    text = re.sub(r"\s+cards?$", "", text)
    return ("cards", frozenset(c.strip().upper() for c in text.split(",")))


def _parse_scope(text):
    return {"own": "own" in text, "left": "left" in text, "right": "right" in text}


class Effect:
    """Parsed, machine-usable view of one card / wonder-stage effect string."""

    def __init__(self, text):
        text = text or ""
        self.text = text
        m = _FIXED_VP_RE.search(text)
        self.vp = int(m.group(1)) if m else 0
        m = _SHIELD_RE.search(text)
        self.shields = int(m.group(1)) if m else 0
        m = _COIN_NOW_RE.search(text)
        self.coins = int(m.group(1)) if m else 0
        self.symbol = None
        m = re.search(r"Science symbol: (\w+)", text)
        if m:
            sym = m.group(1).upper()
            self.symbol = "WILD" if sym == "PLAYER" else sym
        self.each = None  # {"coins","vp","thing","scope"}
        m = _EACH_COIN_RE.search(text)
        if m:
            self.each = {"coins": int(m.group(1)),
                         "vp": int(m.group(2) or 0),
                         "thing": _parse_thing(m.group(3)),
                         "scope": _parse_scope(m.group(4))}
        else:
            m = _EACH_VP_RE.search(text)
            if m:
                self.each = {"coins": 0, "vp": int(m.group(1)),
                             "thing": _parse_thing(m.group(2)),
                             "scope": _parse_scope(m.group(3))}


class Card:
    def __init__(self, name, color, effect_text):
        self.name = name
        self.color = (color or "").upper()
        self.effect = Effect(effect_text)


class ScoreDB:
    """Card / wonder-stage effects parsed from the package CardDB."""

    def __init__(self, cdb):
        self.cards = {n: Card(n, c.color, c.effect_text) for n, c in cdb.cards.items()}
        self.stages = {(b.name, b.side): {s.index: Effect(s.effect_text) for s in b.stages}
                       for b in cdb.wonders.values()}

    def card(self, name):
        return self.cards.get(name)

    def stage(self, board, side, index):
        return self.stages.get((board, side), {}).get(int(index))


class LogView:
    """Read-only adapter over the draft's Public Log (events carry seat/age/turn/action/...)."""

    def __init__(self, public_log):
        self._log = public_log

    def of(self, seat):
        return [e for e in list(self._log.events) if e["seat"] == seat]

    def snapshot(self):
        return list(self._log.events)


# --------------------------------------------------------------------------
# Age End / Scoring engine
# --------------------------------------------------------------------------
class AgeEndScoring:
    """
    my_seat        : this peer's seat
    boards         : list indexed by seat of (board_name, side)
    db             : CardDatabase
    public_log     : PublicLog
    send_broadcast : callable(msg_type:int, payload:dict) -> None
    on_disconnect  : callable(seat:int, reason:str) -> None   (optional)
    own_coins      : callable() -> int, this peer's tracked coins (optional)
    logger         : callable(str) -> None  (verbose output)
    """

    def __init__(self, my_seat, boards, db, public_log, send_broadcast,
                 on_disconnect=None, own_coins=None, logger=print):
        self.my_seat = my_seat
        self.boards = boards
        self.k = len(boards)
        self.db = db
        self.log = public_log
        self._send_raw = send_broadcast
        self._on_disconnect = on_disconnect
        self._own_coins = own_coins
        self._print = logger

        self.live = set(range(self.k))
        self._cv = threading.Condition(threading.RLock())

        # Age end
        self._age_reports = {}      # age -> {seat: shields}
        self._age_ready = set()
        self._resolved = {}         # age -> {seat: delta}
        self.tokens = {s: [] for s in range(self.k)}
        self.defeats = {s: 0 for s in range(self.k)}

        # Scoring
        self._scoring_started = False
        self._score_reports = {}    # seat -> report dict
        self._mismatch = set()
        self._sent_errors = set()
        self._game_end_sent = False
        self.game_end_payload = None
        self._peer_game_end = {}

    # ------------------------------------------------------------------ util
    def _say(self, text):
        self._print("[AGE/SCORE] " + text)

    def _send(self, msg_type, payload):
        self._send_raw(msg_type, payload)

    def _error(self, code, offender, detail):
        key = (code, offender, detail)
        with self._cv:
            if key in self._sent_errors:
                return
            self._sent_errors.add(key)
        self._say("ERROR %s offending_peer=%s: %s" % (code, offender, detail))
        self._send(MSG_ERROR, {"code": code, "offending_peer": offender,
                               "detail": detail})

    def _neighbor(self, seat, step, live_only=True):
        pool = self.live if live_only else set(range(self.k))
        s = seat
        for _ in range(self.k):
            s = (s + step) % self.k
            if s in pool and s != seat:
                return s
        return seat

    def left(self, seat):
        return self._neighbor(seat, -1)

    def right(self, seat):
        return self._neighbor(seat, +1)

    def mark_disconnected(self, seat, reason="TIMEOUT"):
        with self._cv:
            if seat not in self.live or seat == self.my_seat:
                return
            self.live.discard(seat)
            self._say("seat %d marked DISCONNECTED (%s)" % (seat, reason))
            self._score_reports.pop(seat, None)
            self._mismatch.discard(seat)
            if self._scoring_started:
                for s in list(self._score_reports):
                    if s != self.my_seat:
                        self._verify_score(s)
            self._cv.notify_all()
        if self._on_disconnect:
            self._on_disconnect(seat, reason)

    # --------------------------------------------------- public log queries
    def _cards(self, seat, upto=None, before=False):
        out = []
        for e in self.log.of(seat):
            if e["action"] != "BUILD":
                continue
            k = (e["age"], e["turn"])
            if upto is None or (k < upto if before else k <= upto):
                out.append(e["card_id"])
        return out

    def _stages(self, seat, upto=None, before=False):
        out = []
        for e in self.log.of(seat):
            if e["action"] != "WONDER_STAGE":
                continue
            k = (e["age"], e["turn"])
            if upto is None or (k < upto if before else k <= upto):
                out.append((k, e["stage_index"]))
        return out

    def _stage_effect(self, seat, index):
        name, side = self.boards[seat]
        return self.db.stage(name, side, index)

    def _count(self, seat, thing, upto=None):
        kind, arg = thing
        if kind == "stage":
            return len(self._stages(seat, upto))
        if kind == "defeat":
            return self.defeats.get(seat, 0)
        n = 0
        for c in self._cards(seat, upto):
            card = self.db.card(c)
            if card and card.color in arg:
                n += 1
        return n

    def _scope_seats(self, seat, scope):
        out = []
        if scope["left"]:
            out.append(self.left(seat))
        if scope["own"]:
            out.append(seat)
        if scope["right"]:
            out.append(self.right(seat))
        return out

    def _each_total(self, seat, rule, upto=None):
        n = sum(self._count(s, rule["thing"], upto)
                for s in self._scope_seats(seat, rule["scope"]))
        return n * rule["vp"], n * rule["coins"]

    # ---------------------------------------------------------------- shields
    def shields_through(self, seat, age):
        total = 0
        for e in self.log.of(seat):
            if e["age"] > age:
                continue
            if e["action"] == "BUILD":
                card = self.db.card(e["card_id"])
                if card and card.color == "RED":
                    total += card.effect.shields
            elif e["action"] == "WONDER_STAGE":
                eff = self._stage_effect(seat, e["stage_index"])
                if eff:
                    total += eff.shields
        return total

    # ------------------------------------------------------------------ coins
    def _buy_price(self, buyer, from_seat, resource, key):
        cards = set(self._cards(buyer, key, before=True))
        name, side = self.boards[buyer]
        stages = {i for _, i in self._stages(buyer, key, before=True)}
        if resource in RAW:
            if self._neighbor(buyer, -1, False) == from_seat and "West Trading Post" in cards:
                return 1
            if self._neighbor(buyer, +1, False) == from_seat and "East Trading Post" in cards:
                return 1
            if name == "Olympia" and side == "B" and 1 in stages:
                return 1
        elif resource in MANUFACTURED and "Marketplace" in cards:
            return 1
        return 2

    def log_coins(self, seat):
        total = START_COINS
        for e in self.log.snapshot():
            key = (e["age"], e["turn"])
            if e["seat"] == seat:
                if e["action"] == "BUILD":
                    total -= int(e.get("cost_paid", {}).get("coins", 0))
                    card = self.db.card(e["card_id"])
                    if card:
                        total += card.effect.coins
                        if card.effect.each and card.effect.each["coins"]:
                            total += self._each_total(seat, card.effect.each, key)[1]
                elif e["action"] == "WONDER_STAGE":
                    total -= int(e.get("cost_paid", {}).get("coins", 0))
                    eff = self._stage_effect(seat, e["stage_index"])
                    if eff:
                        total += eff.coins
                else:
                    total += DISCARD_COINS
            elif e["action"] in ("BUILD", "WONDER_STAGE"):
                for b in e.get("cost_paid", {}).get("resources_bought", []):
                    if b.get("from_seat") == seat:
                        total += int(b["qty"]) * self._buy_price(
                            e["seat"], seat, b["resource"], key)
        return total

    def coins(self, seat):
        if seat == self.my_seat and self._own_coins:
            return int(self._own_coins())
        return self.log_coins(seat)

    # --------------------------------------------------------- 7.10 Age end
    def run_age_end(self, age, timeout=T_TURN_TIMEOUT):
        """Call once this peer holds every ACTION_ANNOUNCE of the Age's turn 6.
        Broadcasts AGE_END, verifies peers' values, applies military tokens."""
        mine = self.shields_through(self.my_seat, age)
        with self._cv:
            self._age_ready.add(age)
            reports = self._age_reports.setdefault(age, {})
            reports[self.my_seat] = mine
            self._say("AGE_END age=%d my shields=%d" % (age, mine))
            self._send(MSG_AGE_END, {"age": age, "shields": mine})
            for seat, val in list(reports.items()):
                if seat != self.my_seat:
                    self._verify_age_end(age, seat, val)
            deadline = time.monotonic() + timeout
            while not all(s in reports for s in self.live):
                rem = deadline - time.monotonic()
                if rem <= 0:
                    missing = sorted(s for s in self.live if s not in reports)
                    self._say("AGE_END age=%d missing from seats %s; "
                              "using local computation" % (age, missing))
                    break
                self._cv.wait(rem)
        return self.resolve_military(age)

    def _verify_age_end(self, age, seat, reported):
        expected = self.shields_through(seat, age)
        if expected != reported:
            self._error("AGE_MISMATCH", seat,
                        "age %d: reported %d shields, computed %d"
                        % (age, reported, expected))
            return False
        self._say("AGE_END age=%d seat %d verified (%d shields)" % (age, seat, reported))
        return True

    def resolve_military(self, age):
        with self._cv:
            if age in self._resolved:
                return self._resolved[age]
            win = AGE_VICTORY[age]
            shields = {s: self.shields_through(s, age) for s in self.live}
            result = {}
            for s in sorted(self.live):
                delta, losses = 0, 0
                for n in (self.left(s), self.right(s)):
                    if n == s:
                        continue
                    if shields[s] > shields[n]:
                        delta += win
                    elif shields[s] < shields[n]:
                        delta += DEFEAT_TOKEN
                        losses += 1
                self.tokens[s].append(delta)
                self.defeats[s] += losses
                result[s] = delta
            self._resolved[age] = result
            self._say("Military age %d: shields=%s tokens=%s" % (age, shields, result))
            return result

    # ------------------------------------------------------- 7.11 Scoring
    def _science(self, seat):
        t = c = g = w = 0
        syms = [self.db.card(x).effect.symbol for x in self._cards(seat)
                if self.db.card(x)]
        for _, idx in self._stages(seat):
            eff = self._stage_effect(seat, idx)
            if eff:
                syms.append(eff.symbol)
        for s in syms:
            if s == "TABLET":
                t += 1
            elif s == "COMPASS":
                c += 1
            elif s == "GEAR":
                g += 1
            elif s == "WILD":
                w += 1
        best = 0
        for combo in product(range(3), repeat=w):
            a = [t, c, g]
            for x in combo:
                a[x] += 1
            best = max(best, a[0] ** 2 + a[1] ** 2 + a[2] ** 2 + 7 * min(a))
        return best

    def _card_vp(self, seat, card):
        eff = card.effect
        vp = eff.vp
        if eff.each:
            vp += self._each_total(seat, eff.each)[0]
        return vp

    def compute_scores(self, seat):
        cards = [self.db.card(c) for c in self._cards(seat)]
        cards = [c for c in cards if c]
        military = sum(self.tokens.get(seat, []))  # may be negative (defeat tokens); schema uses sint()
        treasury = max(0, self.coins(seat)) // 3
        wonder = 0
        for _, idx in self._stages(seat):
            eff = self._stage_effect(seat, idx)
            if eff:
                wonder += eff.vp
        civilian = sum(c.effect.vp for c in cards if c.color == "BLUE")
        scientific = self._science(seat)
        commercial = sum(self._card_vp(seat, c) for c in cards if c.color == "YELLOW")
        guilds = sum(self._card_vp(seat, c) for c in cards if c.color == "PURPLE")
        name, side = self.boards[seat]
        if name == "Olympia" and side == "B" and \
                any(i == 3 for _, i in self._stages(seat)):
            best = 0
            for n in {self.left(seat), self.right(seat)} - {seat}:
                for cn in self._cards(n):
                    card = self.db.card(cn)
                    if card and card.color == "PURPLE":
                        best = max(best, self._card_vp(seat, card))
            guilds += best
        scores = {"military": military, "treasury": treasury, "wonder": wonder,
                  "civilian": civilian, "scientific": scientific,
                  "commercial": commercial, "guilds": guilds}
        scores["total"] = sum(scores[f] for f in SCORE_CATEGORIES)
        return scores

    def run_scoring(self, timeout=T_SCORE_TIMEOUT):
        """Call after Age III's AGE_END. Returns the GAME_END payload, or None
        if the reports could not be reconciled."""
        with self._cv:
            self._scoring_started = True
            mine = self.compute_scores(self.my_seat)
            self._score_reports[self.my_seat] = mine
            self._say("SCORE_REPORT mine: %s" % mine)
            self._send(MSG_SCORE_REPORT, dict(mine))
            for s in list(self._score_reports):
                if s != self.my_seat:
                    self._verify_score(s)

            deadline = time.monotonic() + timeout
            while True:
                missing = sorted(s for s in self.live if s not in self._score_reports)
                if not missing:
                    break
                rem = deadline - time.monotonic()
                if rem <= 0:
                    for s in missing:
                        self._error("TIMEOUT", s, "no SCORE_REPORT within T_SCORE_TIMEOUT")
                        self.mark_disconnected(s, "TIMEOUT")
                    break
                self._cv.wait(rem)

            deadline = time.monotonic() + timeout
            while any(s in self._mismatch for s in self.live):
                rem = deadline - time.monotonic()
                if rem <= 0:
                    self._say("SCORE_REPORT disagreement unresolved; GAME_END withheld "
                              "(seats %s)" % sorted(self._mismatch & self.live))
                    return None
                self._cv.wait(rem)
            return self._send_game_end()

    def _verify_score(self, seat):
        rep = self._score_reports.get(seat)
        if rep is None or not self._scoring_started:
            return True
        problems = []
        if sum(rep[f] for f in SCORE_CATEGORIES) != rep["total"]:
            problems.append("total != sum of categories")
        expected = self.compute_scores(seat)
        for f in SCORE_FIELDS:
            if rep[f] != expected[f]:
                problems.append("%s reported %d computed %d" % (f, rep[f], expected[f]))
        if problems:
            self._mismatch.add(seat)
            self._error("SCORE_MISMATCH", seat, "; ".join(problems))
            return False
        self._mismatch.discard(seat)
        self._say("SCORE_REPORT seat %d verified (total %d)" % (seat, rep["total"]))
        return True

    def _build_game_end(self):
        live = sorted(self.live)
        finals = [{"seat": s, "total": self._score_reports[s]["total"],
                   "coins": self.coins(s)} for s in live]
        winner = max(finals, key=lambda f: (f["total"], f["coins"], -f["seat"]))["seat"]
        return {"winner_seat": winner, "final_scores": finals}

    def _send_game_end(self):
        if self._game_end_sent:
            return self.game_end_payload
        self._game_end_sent = True
        self.game_end_payload = self._build_game_end()
        self._say("GAME_END %s" % self.game_end_payload)
        self._send(MSG_GAME_END, self.game_end_payload)
        for seat in list(self._peer_game_end):
            self._check_game_end(seat)
        return self.game_end_payload

    def _check_game_end(self, seat):
        if self.game_end_payload is None:
            return
        theirs = self._peer_game_end[seat]
        if theirs != self.game_end_payload:
            self._error("SCORE_MISMATCH", seat, "GAME_END differs from local result")

    # ------------------------------------------------------------- receiving
    def handle_message(self, sender_seat, msg_type, payload):
        """Feed AGE_END / SCORE_REPORT / GAME_END / ERROR here (sender_seat is
        the seat of the datagram's sender)."""
        try:
            if msg_type == MSG_AGE_END:
                self._on_age_end(sender_seat, payload)
            elif msg_type == MSG_SCORE_REPORT:
                self._on_score_report(sender_seat, payload)
            elif msg_type == MSG_GAME_END:
                self._on_game_end(sender_seat, payload)
            elif msg_type == MSG_ERROR:
                self._on_error(sender_seat, payload)
        except (KeyError, TypeError, ValueError) as exc:
            self._error("MALFORMED_MESSAGE", sender_seat,
                        "type 0x%02X: %s" % (msg_type, exc))

    def _on_age_end(self, seat, p):
        age, shields = p["age"], p["shields"]
        if age not in (1, 2, 3) or not isinstance(shields, int) or shields < 0:
            raise ValueError("bad AGE_END")
        with self._cv:
            self._say("recv AGE_END from seat %d age=%d shields=%d" % (seat, age, shields))
            self._age_reports.setdefault(age, {})[seat] = shields
            if age in self._age_ready:
                self._verify_age_end(age, seat, shields)
            self._cv.notify_all()

    def _on_score_report(self, seat, p):
        rep = {}
        for f in SCORE_FIELDS:
            if not isinstance(p[f], int) or isinstance(p[f], bool):
                raise ValueError("field %s not an integer" % f)
            rep[f] = p[f]
        with self._cv:
            self._say("recv SCORE_REPORT from seat %d: %s" % (seat, rep))
            self._score_reports[seat] = rep
            if self._scoring_started:
                self._verify_score(seat)
            self._cv.notify_all()

    def _on_game_end(self, seat, p):
        if not isinstance(p["winner_seat"], int) or not isinstance(p["final_scores"], list):
            raise ValueError("bad GAME_END")
        with self._cv:
            self._say("recv GAME_END from seat %d" % seat)
            self._peer_game_end[seat] = {"winner_seat": p["winner_seat"],
                                         "final_scores": p["final_scores"]}
            self._check_game_end(seat)
            self._cv.notify_all()

    def _disclose(self):
        """Section 7.11: the affected peer discloses supporting detail (its built-card list) after a SCORE_MISMATCH."""
        if getattr(self, "_disclosed", False):
            return
        self._disclosed = True
        cards = ", ".join(self._cards(self.my_seat))
        stages = len(self._stages(self.my_seat))
        text = "DISCLOSURE built=[%s] stages=%d" % (cards, stages)
        for i in range(0, len(text), 400):
            self._send(MSG_ERROR, {"code": "SCORE_MISMATCH", "offending_peer": self.my_seat,
                                   "detail": text[i:i + 400] if i == 0 else "DISCLOSURE(cont) " + text[i:i + 400]})

    def _on_error(self, seat, p):
        code, offender = p.get("code"), p.get("offending_peer")
        self._say("recv ERROR from seat %s: code=%s offending_peer=%s detail=%s"
                  % (seat, code, offender, p.get("detail")))
        with self._cv:
            if (code == "SCORE_MISMATCH" and offender == self.my_seat
                    and not str(p.get("detail", "")).startswith("DISCLOSURE")):
                self._disclose()
            if (code == "SCORE_MISMATCH" and offender == self.my_seat
                    and self._scoring_started and not self._game_end_sent):
                fresh = self.compute_scores(self.my_seat)
                if fresh != self._score_reports.get(self.my_seat):
                    self._score_reports[self.my_seat] = fresh
                    self._say("recomputed SCORE_REPORT: %s" % fresh)
                    self._send(MSG_SCORE_REPORT, dict(fresh))
            self._cv.notify_all()

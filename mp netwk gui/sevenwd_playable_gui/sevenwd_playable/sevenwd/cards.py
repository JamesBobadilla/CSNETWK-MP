"""Card / Wonder database (Appendix A companion data).

The database ships as data/card_database.json (generated from the instructor's Excel file by
tools/xlsx_to_json.py, so the project needs no third-party package at run time). If the JSON is
missing, the loader falls back to reading data/Card_Database_7WD.xlsx with openpyxl.
"""
from __future__ import annotations

import json
import os
import re
from collections import Counter
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

RES = {"wood": "WOOD", "ore": "ORE", "clay": "CLAY", "stone": "STONE",
       "glass": "GLASS", "papyrus": "PAPYRUS", "textile": "TEXTILE"}
RAW_RESOURCES = frozenset({"WOOD", "ORE", "CLAY", "STONE"})
MANUFACTURED = frozenset({"GLASS", "PAPYRUS", "TEXTILE"})
DATA_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data")
DEFAULT_JSON = os.path.join(DATA_DIR, "card_database.json")
DEFAULT_XLSX = os.path.join(DATA_DIR, "Card_Database_7WD.xlsx")


@dataclass(frozen=True)
class Cost:
    coins: int = 0
    resources: Tuple[Tuple[str, int], ...] = ()

    @property
    def free(self) -> bool:
        return self.coins == 0 and not self.resources

    def counter(self) -> Counter:
        return Counter(dict(self.resources))


def parse_cost(text: str) -> Cost:
    text = (text or "").strip()
    if not text or text.lower() in ("free", "—", "-"):
        return Cost()
    coins, res = 0, Counter()
    for part in text.split(","):
        m = re.match(r"\s*(\d+)\s+(\w+)\s*$", part)
        if not m:
            raise ValueError(f"cannot parse cost {text!r}")
        n, what = int(m.group(1)), m.group(2).lower()
        if what.startswith("coin"):
            coins += n
        else:
            res[RES[what]] += n
    return Cost(coins, tuple(sorted(res.items())))


@dataclass(frozen=True)
class Producer:
    """`qty` units per use, each unit any one of `options`. sellable=False => not offered to neighbors."""
    options: frozenset
    qty: int = 1
    sellable: bool = True

    @staticmethod
    def fixed(resource: str, qty: int = 1, sellable: bool = True) -> "Producer":
        return Producer(frozenset({resource}), qty, sellable)

    @staticmethod
    def choice(*resources: str, sellable: bool = True) -> "Producer":
        return Producer(frozenset(resources), 1, sellable)


@dataclass(frozen=True)
class Effect:
    producers: Tuple[Producer, ...] = ()
    shields: int = 0
    vp: int = 0                      # fixed Victory Points
    coins: int = 0                   # "Gain N coins immediately"
    science: Optional[str] = None    # "TABLET" | "COMPASS" | "GEAR" | "ANY"


def parse_effect(text: str) -> Effect:
    text = text or ""
    sellable = "cannot be sold" not in text
    producers: List[Producer] = []
    m = re.match(r"Produces (\d+) of: ([^(;]+)", text)
    if m:
        producers.append(Producer(frozenset(RES[x.strip().lower()] for x in m.group(2).split(",")),
                                  int(m.group(1)), sellable))
    else:
        m = re.match(r"Produces (\d+) (\w+)\s*$", text)
        if m:
            producers.append(Producer(frozenset({RES[m.group(2).lower()]}), int(m.group(1)), sellable))
    sh = re.search(r"(\d+) Military Shields?", text)
    vp = re.search(r"(\d+) Victory Points? \(fixed", text)
    co = re.search(r"Gain (\d+) coins? immediately", text)
    sc = re.search(r"Science symbol: (Tablet|Compass|Gear)", text)
    science = sc.group(1).upper() if sc else ("ANY" if "Science symbol: player's choice" in text else None)
    return Effect(tuple(producers), int(sh.group(1)) if sh else 0, int(vp.group(1)) if vp else 0,
                  int(co.group(1)) if co else 0, science)


@dataclass
class Card:
    name: str
    color: str                       # BROWN GREY BLUE YELLOW GREEN RED PURPLE
    cost: Cost
    effect_text: str
    chain_from: Tuple[str, ...]
    chain_to: Tuple[str, ...]
    counts: Tuple[int, ...]          # copies in the deck at 3,4,5,6,7 players
    eff: Effect


@dataclass
class Stage:
    index: int
    cost: Cost
    effect_text: str
    eff: Effect


@dataclass
class Board:
    name: str
    side: str
    start_resource: str
    stages: List[Stage] = field(default_factory=list)


def _names(s) -> Tuple[str, ...]:
    s = (s or "").strip()
    return () if s in ("", "—", "-") else tuple(x.strip() for x in s.split(","))


class CardDB:
    def __init__(self, raw: dict):
        self.cards: Dict[str, Card] = {}
        self.age_cards: Dict[int, List[str]] = {1: [], 2: [], 3: []}
        self.age_counts: Dict[int, Dict[str, Tuple[int, ...]]] = {1: {}, 2: {}, 3: {}}   # per-Age copies @3..7p
        self.guilds: List[str] = []
        self.wonders: Dict[Tuple[str, str], Board] = {}
        for age in (1, 2, 3):
            for r in raw[f"age{age}"]:
                c = Card(r["Card Name"], r["Color"].upper(), parse_cost(r["Cost to Build"]), r["Effect"],
                         _names(r["Free-Build After (Chain From)"]), _names(r["Enables Free Build Of (Chain To)"]),
                         tuple(int(r[f"Count @{n}p"] or 0) for n in range(3, 8)), parse_effect(r["Effect"]))
                old = self.cards.get(c.name)
                if old is not None and (old.cost != c.cost or old.effect_text != c.effect_text):
                    raise ValueError(f"card {c.name!r} defined differently in two Ages")
                self.cards.setdefault(c.name, c)
                self.age_cards[age].append(c.name)
                self.age_counts[age][c.name] = c.counts      # a name can recur in two Ages with different counts
        for r in raw["guilds"]:
            c = Card(r["Card Name"], "PURPLE", parse_cost(r["Cost to Build"]), r["Effect"], (), (),
                     (0,) * 5, parse_effect(r["Effect"]))
            self.cards[c.name] = c
            self.guilds.append(c.name)
        for r in raw["wonders"]:
            key = (r["Board"], r["Side"])
            b = self.wonders.setdefault(key, Board(r["Board"], r["Side"], RES[r["Starting Resource"].lower()]))
            b.stages.append(Stage(int(r["Stage"]), parse_cost(r["Cost to Build"]), r["Effect"],
                                  parse_effect(r["Effect"])))
        for b in self.wonders.values():
            b.stages.sort(key=lambda s: s.index)
        self.wonder_names: List[str] = sorted({n for n, _ in self.wonders})
        self.guilds.sort()

    def composition(self, age: int, k: int) -> List[str]:
        """Cards of an Age (excluding Guilds) for k players: sorted by name, copies adjacent."""
        if not 3 <= k <= 7:
            raise ValueError("k must be 3..7")
        out: List[str] = []
        for name in sorted(self.age_cards[age]):
            out.extend([name] * self.age_counts[age][name][k - 3])
        return out

    def board(self, name: str, side: str) -> Board:
        return self.wonders[(name, side)]


def export_json(xlsx_path: str, json_path: str) -> None:
    from openpyxl import load_workbook
    wb = load_workbook(xlsx_path, read_only=True, data_only=True)

    def table(sheet: str, first_header: str) -> List[dict]:
        header, rows = None, []
        for r in wb[sheet].iter_rows(values_only=True):
            if header is None:
                if r and r[0] == first_header:
                    header = [c for c in r if c is not None]
                continue
            if not r or r[0] is None:
                continue
            rows.append({h: r[i] for i, h in enumerate(header)})
        return rows
    raw = {"age1": table("Age I Cards", "Card Name"), "age2": table("Age II Cards", "Card Name"),
           "age3": table("Age III Cards", "Card Name"), "guilds": table("Guild Cards (Age III)", "Card Name"),
           "wonders": table("Wonder Boards", "Board")}
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(raw, f, ensure_ascii=False, indent=1)


_cache: Dict[str, CardDB] = {}


def load_database(path: Optional[str] = None) -> CardDB:
    path = path or (DEFAULT_JSON if os.path.exists(DEFAULT_JSON) else DEFAULT_XLSX)
    if path in _cache:
        return _cache[path]
    if path.lower().endswith(".xlsx"):
        tmp = os.path.join(DATA_DIR, "_tmp_card_database.json")
        export_json(path, tmp)
        with open(tmp, encoding="utf-8") as f:
            raw = json.load(f)
        os.remove(tmp)
    else:
        with open(path, encoding="utf-8") as f:
            raw = json.load(f)
    _cache[path] = CardDB(raw)
    return _cache[path]

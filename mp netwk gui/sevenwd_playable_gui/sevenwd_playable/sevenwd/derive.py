"""Section 7.6: everything every peer derives, independently, from the shared seed.

Conventions (the RFC leaves these open; agree on them with other groups for interop):
  * hash inputs are bytes: strings are UTF-8, hex fields are decoded to raw bytes, peer_id is ONE unsigned byte
  * seed       = SHA256(n_1 || ... || n_k)              nonces as raw 32 bytes, ascending Sender Peer ID
  * commitment = SHA256(n_P)                            over the raw 32 nonce bytes
  * PRNG       = ChaCha20 (RFC 8439) keystream, key = seed, nonce = 12 zero bytes, counter = 0,1,2,...
                 64-bit big-endian words, rejection sampling (no modulo bias), Fisher-Yates from the end
  * side bit   = last byte of SHA256(seed || board_name || "side"), & 1  (0 = A, 1 = B)
  * decks      = Age composition sorted by card name (copies adjacent) [+ the k+2 guilds in Age III],
                 then shuffled with ONE PRNG stream: Age I, then Age II, then Age III
  * card commitment (Section 7.8) = SHA256( UTF-8(card_id) || UTF-8(action) || raw 32-byte nonce )
"""
from __future__ import annotations

import hashlib
import json
import struct
from dataclasses import dataclass
from typing import Dict, List, Sequence, Tuple

from .cards import CardDB


def sha(*parts: bytes) -> bytes:
    h = hashlib.sha256()
    for p in parts:
        h.update(p)
    return h.digest()


# --------------------------------------------------------------------------- ChaCha20
def _rotl(v: int, c: int) -> int:
    return ((v << c) & 0xFFFFFFFF) | (v >> (32 - c))


def chacha20_block(key32: bytes, counter: int, nonce12: bytes) -> bytes:
    s = [0x61707865, 0x3320646E, 0x79622D32, 0x6B206574] + list(struct.unpack("<8I", key32)) \
        + [counter & 0xFFFFFFFF] + list(struct.unpack("<3I", nonce12))
    w = s[:]

    def qr(a, b, c, d):
        w[a] = (w[a] + w[b]) & 0xFFFFFFFF; w[d] = _rotl(w[d] ^ w[a], 16)
        w[c] = (w[c] + w[d]) & 0xFFFFFFFF; w[b] = _rotl(w[b] ^ w[c], 12)
        w[a] = (w[a] + w[b]) & 0xFFFFFFFF; w[d] = _rotl(w[d] ^ w[a], 8)
        w[c] = (w[c] + w[d]) & 0xFFFFFFFF; w[b] = _rotl(w[b] ^ w[c], 7)
    for _ in range(10):
        qr(0, 4, 8, 12); qr(1, 5, 9, 13); qr(2, 6, 10, 14); qr(3, 7, 11, 15)
        qr(0, 5, 10, 15); qr(1, 6, 11, 12); qr(2, 7, 8, 13); qr(3, 4, 9, 14)
    return struct.pack("<16I", *[(w[i] + s[i]) & 0xFFFFFFFF for i in range(16)])


class ChaChaRng:
    def __init__(self, seed32: bytes):
        if len(seed32) != 32:
            raise ValueError("seed must be 32 bytes")
        self.key, self.counter, self.buf = seed32, 0, b""

    def u64(self) -> int:
        if len(self.buf) < 8:
            self.buf += chacha20_block(self.key, self.counter, b"\x00" * 12)
            self.counter += 1
        v, self.buf = int.from_bytes(self.buf[:8], "big"), self.buf[8:]
        return v

    def randbelow(self, n: int) -> int:
        limit = (1 << 64) - ((1 << 64) % n)
        while True:
            x = self.u64()
            if x < limit:
                return x % n

    def shuffle(self, items: list) -> None:
        for i in range(len(items) - 1, 0, -1):
            j = self.randbelow(i + 1)
            items[i], items[j] = items[j], items[i]


# --------------------------------------------------------------------------- seed
def seed_commitment(nonce_hex: str) -> str:
    return hashlib.sha256(bytes.fromhex(nonce_hex)).hexdigest()


def card_commitment(card_id: str, action: str, nonce_hex: str) -> str:
    """Section 7.8: SHA256(card_id || action || nonce); strings UTF-8, nonce as its raw 32 bytes."""
    return hashlib.sha256(card_id.encode("utf-8") + action.encode("utf-8") + bytes.fromhex(nonce_hex)).hexdigest()


def compute_seed(nonces_by_peer: Dict[int, str]) -> bytes:
    return sha(*[bytes.fromhex(nonces_by_peer[p]) for p in sorted(nonces_by_peer)])


# --------------------------------------------------------------------------- derived state
@dataclass
class Setup:
    seed: bytes
    ring: List[int]                       # manifest peer_ids in Seat order (index == Seat)
    boards: List[Tuple[str, str]]         # (wonder board, side) per Seat
    guilds: List[str]                     # the k+2 guilds in the Age III deck
    decks: Dict[int, List[str]]           # Age -> fully shuffled deck (7*k cards)

    @property
    def k(self) -> int:
        return len(self.ring)

    def seat_of(self, peer_id: int) -> int:
        return self.ring.index(peer_id)

    def peer_at(self, seat: int) -> int:
        return self.ring[seat % self.k]

    def left_of(self, peer_id: int) -> int:       # Seat i's Left Neighbor is Seat (i-1 mod k)
        return self.peer_at(self.seat_of(peer_id) - 1)

    def right_of(self, peer_id: int) -> int:      # ... Right Neighbor is Seat (i+1 mod k)
        return self.peer_at(self.seat_of(peer_id) + 1)

    def board_of(self, peer_id: int) -> Tuple[str, str]:
        return self.boards[self.seat_of(peer_id)]

    def hand(self, age: int, seat: int) -> List[str]:
        return self.decks[age][seat * 7:(seat + 1) * 7]

    def digest(self) -> str:
        blob = json.dumps({"ring": self.ring, "boards": self.boards, "guilds": self.guilds,
                           "decks": {str(a): d for a, d in self.decks.items()}},
                          sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(blob.encode()).hexdigest()

    def deck_hash(self, age: int) -> str:
        return hashlib.sha256("|".join(self.decks[age]).encode()).hexdigest()[:16]


def derive_setup(seed: bytes, live_ids: Sequence[int], db: CardDB, both_sides: bool = True) -> Setup:
    live = sorted(live_ids)
    k = len(live)
    ring = sorted(live, key=lambda pid: sha(seed, bytes([pid])))                    # Ring order / Seats
    order = sorted(db.wonder_names, key=lambda b: sha(seed, b.encode("utf-8")))[:k]  # first k boards
    boards = []
    for b in order:                                                                 # dealt one per Seat, Seat order
        side = "B" if both_sides and sha(seed, b.encode("utf-8"), b"side")[-1] & 1 else "A"
        boards.append((b, side))
    guilds = sorted(db.guilds, key=lambda g: sha(seed, g.encode("utf-8")))[:k + 2]   # k+2 guilds
    rng = ChaChaRng(seed)
    decks: Dict[int, List[str]] = {}
    for age in (1, 2, 3):
        deck = db.composition(age, k) + (list(guilds) if age == 3 else [])
        if len(deck) != 7 * k:
            raise ValueError(f"Age {age} deck has {len(deck)} cards for k={k}; expected {7 * k}")
        rng.shuffle(deck)
        decks[age] = deck
    return Setup(seed, ring, boards, guilds, decks)

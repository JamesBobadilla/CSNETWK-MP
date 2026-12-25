"""7WD packet codec: Section 5 (header), Section 8 (message catalog and payloads).

Header layout (32 bytes, network byte order):
    Ver(1) Type(1) Flags(1) Reserved(1) SessionID(16) SenderPeerID(2)
    PayloadLength(2) Seq(4) Ack(4)
Payload is a UTF-8 JSON object.
"""
from __future__ import annotations

import ipaddress
import json
import re
import struct
from dataclasses import dataclass
from enum import IntEnum
from typing import Any, Callable, Dict, Optional, Tuple

from .config import LOBBY_SENDER_ID, MAX_DATAGRAM, PROTOCOL_VERSION

HEADER_FMT = "!BBBB16sHHII"
HEADER_SIZE = struct.calcsize(HEADER_FMT)
assert HEADER_SIZE == 32

FLAG_ACK = 0x01
FLAG_RETRANSMIT = 0x02
BARE_ACK_TYPE = 0x00  # Type byte used for a bare (payload-less) ACK; see README "spec decisions"


class MalformedMessage(ValueError):
    """Raised for any structurally invalid datagram. Maps to error code MALFORMED_MESSAGE."""
    code = "MALFORMED_MESSAGE"

    def __init__(self, detail: str):
        super().__init__(detail)
        self.detail = detail


class PacketTooLarge(ValueError):
    """Datagram would exceed the 1200-byte limit of Section 5."""


class MsgType(IntEnum):
    LOBBY_PRESENCE = 0x01
    LOBBY_LEAVE = 0x02
    LOBBY_START_VOTE = 0x03
    LOBBY_START_ACK = 0x04
    HELLO = 0x05
    HELLO_ACK = 0x06
    SEED_COMMIT = 0x07
    SEED_REVEAL = 0x08
    RING_CONFIRM = 0x09
    CARD_COMMIT = 0x0A
    CARD_REVEAL = 0x0B
    ACTION_ANNOUNCE = 0x0C
    HAND_PASS = 0x0D
    RESOURCE_QUERY = 0x0E
    RESOURCE_OFFER = 0x0F
    RESOURCE_BUY = 0x10
    AGE_END = 0x11
    SCORE_REPORT = 0x12
    GAME_END = 0x13
    ERROR = 0x14
    PING = 0x15
    PONG = 0x16
    DISCONNECT = 0x17
    DIRECT_MESSAGE = 0x18
    GROUP_MESSAGE = 0x19


# Section 8.1 summary table: (direction, reliable?, section)
MESSAGE_INFO: Dict[int, Tuple[str, str, str]] = {
    MsgType.LOBBY_PRESENCE: ("broadcast", "no", "7.3"),
    MsgType.LOBBY_LEAVE: ("broadcast", "no", "7.3"),
    MsgType.LOBBY_START_VOTE: ("broadcast", "no", "7.4"),
    MsgType.LOBBY_START_ACK: ("broadcast", "no", "7.4"),
    MsgType.HELLO: ("directed", "yes", "7.5"),
    MsgType.HELLO_ACK: ("directed", "yes", "7.5"),
    MsgType.SEED_COMMIT: ("broadcast", "yes", "7.6"),
    MsgType.SEED_REVEAL: ("broadcast", "yes", "7.6"),
    MsgType.RING_CONFIRM: ("broadcast", "yes", "7.6"),
    MsgType.CARD_COMMIT: ("broadcast", "yes", "7.8"),
    MsgType.CARD_REVEAL: ("broadcast", "yes", "7.8"),
    MsgType.ACTION_ANNOUNCE: ("broadcast", "yes", "7.8"),
    MsgType.HAND_PASS: ("directed", "yes", "7.8"),
    MsgType.RESOURCE_QUERY: ("directed", "yes", "7.9"),
    MsgType.RESOURCE_OFFER: ("directed", "yes", "7.9"),
    MsgType.RESOURCE_BUY: ("directed", "yes", "7.9"),
    MsgType.AGE_END: ("broadcast", "yes", "7.10"),
    MsgType.SCORE_REPORT: ("broadcast", "yes", "7.11"),
    MsgType.GAME_END: ("broadcast", "yes", "7.11"),
    MsgType.ERROR: ("broadcast", "yes", "11"),
    MsgType.PING: ("directed", "no", "10"),
    MsgType.PONG: ("directed", "no", "10"),
    MsgType.DISCONNECT: ("broadcast", "best-effort", "11.3"),
    MsgType.DIRECT_MESSAGE: ("directed", "yes", "7.12"),
    MsgType.GROUP_MESSAGE: ("broadcast", "yes", "7.12"),
}
LOBBY_TYPES = frozenset({MsgType.LOBBY_PRESENCE, MsgType.LOBBY_LEAVE,
                         MsgType.LOBBY_START_VOTE, MsgType.LOBBY_START_ACK})
RELIABLE_TYPES = frozenset(t for t, (_, rel, _) in MESSAGE_INFO.items() if rel == "yes")
ARQ_EXEMPT_TYPES = frozenset({MsgType.PING, MsgType.PONG})


def type_name(t: int) -> str:
    if t == BARE_ACK_TYPE:
        return "ACK"
    try:
        return MsgType(t).name
    except ValueError:
        return f"UNKNOWN_0x{t:02X}"


def flags_str(flags: int) -> str:
    parts = []
    if flags & FLAG_ACK:
        parts.append("ACK")
    if flags & FLAG_RETRANSMIT:
        parts.append("RTX")
    return "|".join(parts) if parts else "-"


# --------------------------------------------------------------------------- #
# Payload validation (Section 8.2 / 8.3)
# --------------------------------------------------------------------------- #
ACTIONS = ("BUILD", "WONDER_STAGE", "DISCARD")
RESOURCES = ("WOOD", "ORE", "CLAY", "STONE", "GLASS", "PAPYRUS", "TEXTILE")
ERROR_CODES = ("COMMITMENT_MISMATCH", "RING_MISMATCH", "AGE_MISMATCH", "SCORE_MISMATCH",
               "MALFORMED_MESSAGE", "OUT_OF_PHASE", "TIMEOUT")
DISCONNECT_REASONS = ("USER_QUIT", "QUORUM_LOST", "PROTOCOL_VIOLATION", "TIMEOUT")

Checker = Callable[[Any, str], None]


def _fail(path: str, msg: str):
    raise MalformedMessage(f"{path}: {msg}")


def hexstr(n: int) -> Checker:
    pat = re.compile(r"[0-9a-f]{%d}" % n)

    def check(v, path):
        if not isinstance(v, str) or not pat.fullmatch(v):
            _fail(path, f"expected {n} lowercase hex characters")
    return check


def uint(lo: int = 0, hi: Optional[int] = None) -> Checker:
    def check(v, path):
        if isinstance(v, bool) or not isinstance(v, int) or v < lo or (hi is not None and v > hi):
            _fail(path, f"expected unsigned integer in [{lo}, {hi if hi is not None else 'inf'}]")
    return check


def sint(lo: int = -10**6, hi: int = 10**6) -> Checker:
    """Signed integer (military tokens and the score total can be negative - RFC revision R1)."""
    def check(v, path):
        if isinstance(v, bool) or not isinstance(v, int) or v < lo or v > hi:
            _fail(path, f"expected integer in [{lo}, {hi}]")
    return check


def string(max_bytes: int = 256, min_bytes: int = 0) -> Checker:
    def check(v, path):
        if not isinstance(v, str):
            _fail(path, "expected string")
        n = len(v.encode("utf-8"))
        if n < min_bytes or n > max_bytes:
            _fail(path, f"string length {n} bytes outside [{min_bytes}, {max_bytes}]")
    return check


def ipv4(v, path):
    try:
        ipaddress.IPv4Address(v)
    except (ValueError, TypeError):
        _fail(path, "expected IPv4 address string")


def enum(*values: str) -> Checker:
    def check(v, path):
        if not isinstance(v, str) or v not in values:
            _fail(path, f"expected one of {list(values)}")
    return check


def list_of(item: Checker, max_len: int) -> Checker:
    def check(v, path):
        if not isinstance(v, list) or len(v) > max_len:
            _fail(path, f"expected list of at most {max_len} items")
        for i, x in enumerate(v):
            item(x, f"{path}[{i}]")
    return check


def obj(schema: Dict[str, Tuple[Checker, bool]]) -> Checker:
    def check(v, path):
        check_schema(v, schema, path)
    return check


def check_schema(payload, schema: Dict[str, Tuple[Checker, bool]], path: str = "payload"):
    if not isinstance(payload, dict):
        _fail(path, "expected JSON object")
    for name, (chk, required) in schema.items():
        if name not in payload:
            if required:
                _fail(path, f"missing required field '{name}'")
            continue
        chk(payload[name], f"{path}.{name}")  # unknown extra fields are ignored (Section 8.3)


_AGE = uint(1, 3)
_TURN = uint(1, 6)
_HEX32, _HEX64, _HEX16 = hexstr(32), hexstr(64), hexstr(16)
_CARD = string(128, 1)
_UINT = uint()


def _participants(v, path):
    list_of(_HEX32, 64)(v, path)
    if len(set(v)) != len(v):
        _fail(path, "duplicate lobby_peer_id")
    if v != sorted(v):
        _fail(path, "participants MUST be sorted ascending (Section 8.3)")


def _text(v, path):
    string(1000)(v, path)


_SCHEMAS: Dict[int, Dict[str, Tuple[Checker, bool]]] = {
    MsgType.LOBBY_PRESENCE: {"lobby_peer_id": (_HEX32, True), "display_name": (string(64), True),
                             "host": (ipv4, True), "port": (uint(1, 65535), True)},
    MsgType.LOBBY_LEAVE: {"lobby_peer_id": (_HEX32, True)},
    MsgType.LOBBY_START_VOTE: {"participants": (_participants, True)},
    MsgType.LOBBY_START_ACK: {"participants_hash": (_HEX64, True)},
    MsgType.HELLO: {},
    MsgType.HELLO_ACK: {},
    MsgType.SEED_COMMIT: {"commitment": (_HEX64, True)},
    MsgType.SEED_REVEAL: {"nonce": (_HEX64, True)},
    MsgType.RING_CONFIRM: {"seat": (_UINT, True), "wonder_board": (string(64, 1), True),
                           "wonder_side": (enum("A", "B"), True)},
    MsgType.CARD_COMMIT: {"age": (_AGE, True), "turn": (_TURN, True), "commitment": (_HEX64, True)},
    MsgType.HAND_PASS: {"age": (_AGE, True), "turn": (_TURN, True),
                        "cards": (list_of(_CARD, 7), True)},
    MsgType.RESOURCE_QUERY: {"resource": (enum(*RESOURCES), True), "qty": (uint(1), True)},
    MsgType.RESOURCE_OFFER: {"resource": (enum(*RESOURCES), True), "qty_available": (_UINT, True),
                             "price_per_unit": (_UINT, True)},
    MsgType.RESOURCE_BUY: {"resource": (enum(*RESOURCES), True), "qty": (uint(1), True),
                           "coins": (_UINT, True)},
    MsgType.AGE_END: {"age": (_AGE, True), "shields": (_UINT, True)},
    MsgType.SCORE_REPORT: {**{k: (_UINT, True) for k in
                              ("treasury", "wonder", "civilian", "scientific", "commercial", "guilds")},
                           "military": (sint(), True), "total": (sint(), True)},
    MsgType.GAME_END: {"winner_seat": (_UINT, True),
                       "final_scores": (list_of(obj({"seat": (_UINT, True), "total": (sint(), True),
                                                      "coins": (_UINT, True)}), 7), True)},
    MsgType.ERROR: {"code": (enum(*ERROR_CODES), True), "offending_peer": (_UINT, True),
                    "detail": (string(512), True), "incident_id": (_HEX16, False)},
    MsgType.PING: {"sent_at_ms": (_UINT, True)},
    MsgType.PONG: {"echo_sent_at_ms": (_UINT, True)},
    MsgType.DISCONNECT: {"reason": (enum(*DISCONNECT_REASONS), True),
                         "offending_peer": (_UINT, False)},   # optional: peer the consensus / single-miss rule disconnected
    MsgType.DIRECT_MESSAGE: {"text": (_text, True)},
    MsgType.GROUP_MESSAGE: {"text": (_text, True)},
}


def _v_card_reveal(p):
    check_schema(p, {"age": (_AGE, True), "turn": (_TURN, True), "action": (enum(*ACTIONS), True),
                     "nonce": (_HEX64, True), "card_id": (_CARD, False)})
    if p["action"] == "BUILD" and "card_id" not in p:
        _fail("payload", "card_id REQUIRED when action == BUILD")


def _v_action_announce(p):
    base = {"age": (_AGE, True), "turn": (_TURN, True)}
    if "via" in p:                                   # RFC revision R4: Halikarnassus / Babylon B free-build announcement
        check_schema(p, {**base, "via": (enum("HALIKARNASSUS", "BABYLON"), True),
                         "action": (enum("BUILD", "SKIP"), True), "card_id": (_CARD, False)})
        if p["action"] == "BUILD" and "card_id" not in p:
            _fail("payload", "card_id REQUIRED for a free-build BUILD")
        return
    check_schema(p, {"action": (enum(*ACTIONS), True)})
    a = p["action"]
    bought = obj({"from_seat": (_UINT, True), "resource": (enum(*RESOURCES), True),
                  "qty": (uint(1), True)})
    cost = obj({"coins": (_UINT, True), "resources_bought": (list_of(bought, 32), True)})
    if a == "BUILD":
        check_schema(p, {**base, "card_id": (_CARD, True), "cost_paid": (cost, True)})
    elif a == "WONDER_STAGE":                        # cost_paid: RFC revision R3 (stages may use bought resources)
        check_schema(p, {**base, "stage_index": (_UINT, True), "cost_paid": (cost, False)})
    else:
        check_schema(p, base)


_VALIDATORS: Dict[int, Callable[[Any], None]] = {t: (lambda p, s=s: check_schema(p, s))
                                                 for t, s in _SCHEMAS.items()}
_VALIDATORS[MsgType.CARD_REVEAL] = _v_card_reveal
_VALIDATORS[MsgType.ACTION_ANNOUNCE] = _v_action_announce
assert set(_VALIDATORS) == set(MsgType), "every Section 8.1 message type needs a validator"


def validate_payload(msg_type: int, payload: Any) -> None:
    """Raise MalformedMessage unless payload is a valid Section 8.3 payload for msg_type."""
    if not isinstance(payload, dict):
        _fail("payload", "expected JSON object")
    try:
        validator = _VALIDATORS[MsgType(msg_type)]
    except ValueError:
        raise MalformedMessage(f"unknown message type 0x{msg_type:02X}")
    validator(payload)


# --------------------------------------------------------------------------- #
# Header / packet
# --------------------------------------------------------------------------- #
@dataclass
class Header:
    type: int
    flags: int
    session_id: bytes
    sender_id: int
    payload_len: int
    seq: int
    ack: int
    ver: int = PROTOCOL_VERSION
    reserved: int = 0

    def pack(self) -> bytes:
        return struct.pack(HEADER_FMT, self.ver, self.type, self.flags, self.reserved,
                           self.session_id, self.sender_id, self.payload_len, self.seq, self.ack)


@dataclass
class Packet:
    header: Header
    payload: Optional[dict]   # None only for a bare ACK

    @property
    def is_bare_ack(self) -> bool:
        return self.payload is None

    @property
    def name(self) -> str:
        return type_name(self.header.type)


def unpack_header(data: bytes) -> Header:
    if len(data) < HEADER_SIZE:
        raise MalformedMessage(f"datagram too short ({len(data)} < {HEADER_SIZE} bytes)")
    ver, typ, flags, reserved, sid, sender, plen, seq, ack = struct.unpack(HEADER_FMT, data[:HEADER_SIZE])
    if ver != PROTOCOL_VERSION:
        raise MalformedMessage(f"unsupported protocol version {ver}")
    if typ != BARE_ACK_TYPE and typ not in MESSAGE_INFO:
        raise MalformedMessage(f"unknown message type 0x{typ:02X}")
    if plen != len(data) - HEADER_SIZE:
        raise MalformedMessage(f"payload length field {plen} != actual {len(data) - HEADER_SIZE}")
    # Reserved byte and reserved flag bits are ignored on receipt (Section 5).
    return Header(type=typ, flags=flags, session_id=sid, sender_id=sender, payload_len=plen,
                  seq=seq, ack=ack, ver=ver, reserved=reserved)


def decode_lenient(data: bytes) -> Tuple[Header, Optional[dict], Optional[MalformedMessage]]:
    """Parse a datagram. Header errors raise MalformedMessage. A payload error does NOT raise:
    it is returned so the reliability layer can still consume the sequence number."""
    hdr = unpack_header(data)
    body = data[HEADER_SIZE:]
    if not body:
        if hdr.flags & FLAG_ACK:
            return hdr, None, None   # bare ACK
        return hdr, None, MalformedMessage("empty payload on a non-ACK message")
    if hdr.type == BARE_ACK_TYPE:
        return hdr, None, MalformedMessage("ACK-type datagram must have an empty payload")
    try:
        payload = json.loads(body.decode("utf-8"))
        validate_payload(hdr.type, payload)
    except MalformedMessage as e:
        return hdr, None, e
    except (UnicodeDecodeError, ValueError, RecursionError) as e:
        return hdr, None, MalformedMessage(f"payload is not valid UTF-8 JSON: {e}")
    return hdr, payload, None


def decode(data: bytes) -> Packet:
    """Strict decode: raises MalformedMessage on any problem."""
    hdr, payload, err = decode_lenient(data)
    if err is not None:
        raise err
    return Packet(hdr, payload)


def build(msg_type: int, session_id: bytes, sender_id: int, payload: Optional[dict] = None,
          seq: int = 0, ack: int = 0, flags: int = 0, validate: bool = True) -> Tuple[bytes, Packet]:
    """Serialize one datagram. payload=None with msg_type BARE_ACK_TYPE builds a bare ACK."""
    if len(session_id) != 16:
        raise ValueError("session_id must be 16 bytes")
    if not 0 <= sender_id <= 0xFFFF:
        raise ValueError("sender_id out of range")
    if not (0 <= seq <= 0xFFFFFFFF and 0 <= ack <= 0xFFFFFFFF):
        raise ValueError("seq/ack out of 32-bit range")
    if payload is None:
        if msg_type != BARE_ACK_TYPE:
            raise ValueError("only a bare ACK may omit the payload")
        body = b""
    else:
        if msg_type == BARE_ACK_TYPE:
            raise ValueError("bare ACK cannot carry a payload")
        if msg_type in LOBBY_TYPES and sender_id != LOBBY_SENDER_ID:
            raise ValueError("LOBBY_* messages MUST carry Sender Peer ID 0xFFFF")
        if msg_type not in LOBBY_TYPES and sender_id in (0, LOBBY_SENDER_ID):
            raise ValueError("non-lobby messages need a manifest peer_id (0 and 0xFFFF are reserved)")
        if validate:
            validate_payload(msg_type, payload)
        body = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    hdr = Header(type=int(msg_type), flags=flags, session_id=session_id, sender_id=sender_id,
                 payload_len=len(body), seq=seq, ack=ack)
    data = hdr.pack() + body
    if len(data) > MAX_DATAGRAM:
        raise PacketTooLarge(f"datagram of {len(data)} bytes exceeds {MAX_DATAGRAM}")
    return data, Packet(hdr, payload)

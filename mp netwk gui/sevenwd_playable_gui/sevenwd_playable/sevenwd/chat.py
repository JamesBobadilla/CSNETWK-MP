"""7WD Part 9 - chat: DIRECT_MESSAGE / GROUP_MESSAGE (RFC 7WD-1 Section 7.12).

Chat lives in `history` only: it never touches the Public Log and never satisfies a game barrier. It is keyed by the
manifest peer_id and becomes available for a peer as soon as the HELLO exchange with it is complete (Section 7.5 onward),
i.e. during the randomness ceremony as well as during the draft. A message longer than one datagram can carry is split
into several chat messages (Section 5: oversize messages MUST be split by the sender)."""
import json
import threading
import time

from .config import MAX_DATAGRAM

CHAT_MAX_BYTES = 1000                 # per message (Section 8.3)
CHAT_MAX_INPUT = 4000                 # what a user may type; longer text is sent as several messages
HEADER_BYTES = 32
MSG_DM, MSG_GM = 0x18, 0x19


def split_text(text, limit=CHAT_MAX_BYTES):
    """Split `text` into chunks so that each chat datagram (32-byte header + JSON payload) fits in MAX_DATAGRAM
    and each `text` value is <= `limit` UTF-8 bytes."""
    out, cur = [], ""
    for ch in text:
        cand = cur + ch
        body = json.dumps({"text": cand}, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        if len(cand.encode("utf-8")) > limit or HEADER_BYTES + len(body) > MAX_DATAGRAM:
            out.append(cur)
            cur = ch
        else:
            cur = cand
    if cur:
        out.append(cur)
    return out


class ChatService:
    def __init__(self, my_id, send_directed, send_broadcast, logger=None, on_chat=None, on_malformed=None,
                 display_names=None):
        self.my_id, self._direct, self._bcast = my_id, send_directed, send_broadcast
        self._log, self._on_chat, self._on_malformed = logger, on_chat, on_malformed
        self.names = display_names or {}
        self.established = set()
        self.history = []                 # (timestamp, kind, from_id, to_id, text)
        self._lock = threading.RLock()

    def mark_established(self, pid):
        with self._lock:
            self.established.add(pid)

    def mark_gone(self, pid):
        with self._lock:
            self.established.discard(pid)

    @staticmethod
    def _clean(text, limit=CHAT_MAX_BYTES):
        if not isinstance(text, str):
            raise ValueError("text must be a string")
        text = "".join(ch for ch in text if ch == "\t" or ch >= " ").strip()
        if not text:
            raise ValueError("empty message")
        if len(text.encode("utf-8")) > limit:
            raise ValueError("message exceeds %d bytes" % limit)
        return text

    def _who(self, pid):
        return "%s (peer %d)" % (self.names[pid], pid) if pid in self.names else "peer %s" % pid

    def send_dm(self, pid, text):
        text = self._clean(text, CHAT_MAX_INPUT)
        with self._lock:
            if pid == self.my_id or pid not in self.established:
                raise ValueError("no established channel to peer %s (chat starts after the HELLO exchange)" % pid)
        for chunk in split_text(text):
            self._direct(pid, MSG_DM, {"text": chunk})
        self._store("DM", self.my_id, pid, text)

    def send_group(self, text):
        text = self._clean(text, CHAT_MAX_INPUT)
        with self._lock:
            if not self.established:
                raise ValueError("no established channels yet (chat starts after the HELLO exchange)")
        for chunk in split_text(text):
            self._bcast(MSG_GM, {"text": chunk})
        self._store("GM", self.my_id, None, text)

    def handle_message(self, sender_id, msg_type, payload):
        if msg_type not in (MSG_DM, MSG_GM):
            return False
        try:
            text = self._clean(payload["text"])
        except (KeyError, TypeError, ValueError) as exc:
            if self._on_malformed:
                self._on_malformed(sender_id, "bad chat message: %s" % exc)
            return True
        with self._lock:
            if sender_id not in self.established:
                return True
        kind = "DM" if msg_type == MSG_DM else "GM"
        self._store(kind, sender_id, self.my_id if kind == "DM" else None, text)
        return True

    def _store(self, kind, frm, to, text):
        with self._lock:
            self.history.append((time.time(), kind, frm, to, text))
        if self._on_chat:
            self._on_chat(kind, frm, to, text)
        else:
            who = "you -> %s" % self._who(to) if (kind == "DM" and frm == self.my_id) else self._who(frm)
            print("%s %s: %s" % ("[DM]" if kind == "DM" else "[GROUP]", who, text), flush=True)

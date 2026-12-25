"""Section 4 / 12.7: one-datagram local-broadcast copy of every broadcast-type game message.

The reliable N-1 unicast copies (Section 6) stay the source of truth for game logic. In addition the sender puts ONE
byte-identical copy of each broadcast message that carries game-state meaning on the local broadcast address (the same
mechanism LOBBY_PRESENCE uses, port LOBBY_PORT; header Sequence/Ack Number 0, no flags). Every receiver on that broadcast
domain compares the copy with the unicast copy it received for the same (sender, message, age, turn): a sender that
sent different content to different peers (equivocation, Section 12.7) is caught because the copy every peer heard is
identical. A lost copy is harmless (nothing is waited for); a peer that is not on the broadcast domain simply never sees it."""
import hashlib
import json
import select
import socket
import threading
import time

from .packet import MalformedMessage, MsgType, decode_lenient, validate_payload

COPY_TYPES = frozenset({MsgType.SEED_COMMIT, MsgType.SEED_REVEAL, MsgType.RING_CONFIRM, MsgType.CARD_COMMIT,
                        MsgType.CARD_REVEAL, MsgType.ACTION_ANNOUNCE, MsgType.AGE_END, MsgType.SCORE_REPORT,
                        MsgType.GAME_END})


def message_key(msg_type, payload):
    return (int(msg_type), payload.get("age"), payload.get("turn"), payload.get("via"))


def digest(payload):
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


class CopyChecker:
    """Remembers, per (sender, message), the digest of the unicast copy and of the broadcast copy; any disagreement
    between the two is reported once through `on_equivocation(peer_id, detail)`."""

    def __init__(self, on_equivocation):
        self.on_equivocation = on_equivocation
        self._seen = {}
        self._lock = threading.Lock()

    def note(self, peer_id, msg_type, payload, via_broadcast):
        if msg_type not in COPY_TYPES:
            return
        k = (peer_id, message_key(msg_type, payload))
        d = digest(payload)
        with self._lock:
            slot = self._seen.setdefault(k, {})
            slot["bc" if via_broadcast else "uni"] = d
            other = slot.get("uni" if via_broadcast else "bc")
            if other is not None and other != d and not slot.get("reported"):
                slot["reported"] = True
                bad = True
            else:
                bad = False
        if bad:
            self.on_equivocation(peer_id, "equivocation: the broadcast copy of %s (age=%s turn=%s) differs from the "
                                          "unicast copy" % (MsgType(msg_type).name, k[1][1], k[1][2]))


class BroadcastTap(threading.Thread):
    """Listens on LOBBY_PORT for the broadcast copies of the other peers' game messages (own echoes are ignored)."""

    def __init__(self, mesh, lobby_port):
        super().__init__(name="7wd-bcast", daemon=True)
        self.mesh, self.port = mesh, lobby_port
        self._stop_evt = threading.Event()
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, "SO_REUSEPORT"):
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
        s.bind(("", lobby_port))
        s.setblocking(False)
        self._sock = s

    def stop(self):
        self._stop_evt.set()

    def run(self):
        while not self._stop_evt.is_set():
            try:
                r, _, _ = select.select([self._sock], [], [], 0.1)
                if not r:
                    continue
                data, _ = self._sock.recvfrom(65535)
            except (OSError, ValueError):
                break
            try:
                hdr, payload, err = decode_lenient(data)
            except MalformedMessage:
                continue
            if (err is not None or payload is None or hdr.session_id != self.mesh.session_id
                    or hdr.sender_id == self.mesh.my_peer_id or hdr.type not in COPY_TYPES):
                continue
            try:
                validate_payload(hdr.type, payload)
            except MalformedMessage:
                continue
            self.mesh.on_broadcast_copy(hdr.sender_id, hdr.type, payload)
        try:
            self._sock.close()
        except OSError:
            pass

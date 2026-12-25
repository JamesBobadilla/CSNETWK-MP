"""Verbose mode: prints every message sent/received in a readable, clearly labelled format.

Toggle at startup with --verbose, or at runtime with the /verbose command (or log.enable()/disable()).
"""
from __future__ import annotations

import json
import sys
import threading
import time
from typing import Optional

from .packet import Packet, flags_str


class VerboseLogger:
    def __init__(self, stream=None):
        self.enabled = False
        self.hide_acks = False      # optionally suppress bare ACK lines (they are noisy)
        self.identity = ""          # e.g. "Alice" - prefixed on every line
        self._stream = stream
        self._lock = threading.Lock()

    # -- toggling ---------------------------------------------------------
    def enable(self):
        self.enabled = True

    def disable(self):
        self.enabled = False

    def toggle(self) -> bool:
        self.enabled = not self.enabled
        return self.enabled

    # -- output -----------------------------------------------------------
    def _emit(self, line: str):
        stream = self._stream or sys.stdout
        t = time.time()
        stamp = time.strftime("%H:%M:%S", time.localtime(t)) + f".{int((t % 1) * 1000):03d}"
        who = f"[{self.identity}] " if self.identity else ""
        with self._lock:
            print(f"{stamp} {who}{line}", file=stream, flush=True)

    def packet(self, direction: str, pkt: Packet, remote: str, note: str = ""):
        """direction is 'SEND' or 'RECV'. remote describes the other end, e.g. "peer 2 'Bob' 10.0.0.2:5000"."""
        if not self.enabled:
            return
        if self.hide_acks and pkt.is_bare_ack:
            return
        h = pkt.header
        arrow = "->" if direction == "SEND" else "<-"
        if pkt.payload is None:
            body = "(empty payload: bare ACK)"
        else:
            body = json.dumps(pkt.payload, separators=(",", ":"), ensure_ascii=False)
            if len(body) > 400:
                body = body[:400] + "...(truncated)"
        extra = f" {note}" if note else ""
        self._emit(f"[{direction}] {pkt.name} (0x{h.type:02X}) {arrow} {remote} | "
                   f"seq={h.seq} ack={h.ack} flags={flags_str(h.flags)} sender=0x{h.sender_id:04X} "
                   f"sid={h.session_id.hex()[:8]} len={h.payload_len}{extra} | {body}")

    def info(self, tag: str, text: str):
        """Non-packet events (channel failures, dedup, lobby decisions...). tag e.g. LOBBY, CHANNEL, WARN."""
        if self.enabled:
            self._emit(f"[{tag}] {text}")


log = VerboseLogger()

"""
7WD Part 8 - Peer Disconnection Consensus & Error Handling
(RFC 7WD-1, Sections 7.6, 7.9, 7.11, 8.2, 10, 11)

Messages: ERROR (0x14), PING (0x15), PONG (0x16), DISCONNECT (0x17)
"""

import re
import secrets
import threading
import time

# --------------------------------------------------------------------------
# Constants
# --------------------------------------------------------------------------
MSG_ERROR = 0x14
MSG_PING = 0x15
MSG_PONG = 0x16
MSG_DISCONNECT = 0x17

from .config import MIN_PLAYERS, Timers
_T = Timers()
RETRY_MAX = _T.retry_max
RTO_INIT = _T.rto_init
RTO_MAX = _T.rto_max
T_RESOURCE_TIMEOUT = _T.t_resource_timeout

ERROR_CODES = {"COMMITMENT_MISMATCH", "RING_MISMATCH", "AGE_MISMATCH",
               "SCORE_MISMATCH", "MALFORMED_MESSAGE", "OUT_OF_PHASE", "TIMEOUT"}
DISCONNECT_REASONS = {"USER_QUIT", "QUORUM_LOST", "PROTOCOL_VIOLATION", "TIMEOUT"}

RETRY_DETAIL = "RETRY_MAX exhausted"
_INCIDENT_RE = re.compile(r"^[0-9a-f]{16}$")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


class DisconnectManager:
    """
    my_seat         : this peer's seat
    k               : number of seats at session start
    send_broadcast  : callable(msg_type:int, payload:dict)
    send_directed   : callable(seat:int, msg_type:int, payload:dict)
    on_disconnect   : optional callable(seat, reason) - also see add_listener()
    on_abort        : optional callable(reason) - session must halt
    on_error        : optional callable(sender_seat, payload) for valid ERRORs
    logger          : callable(str)
    """

    def __init__(self, my_seat, k, send_broadcast, send_directed,
                 on_disconnect=None, on_abort=None, on_error=None,
                 logger=print, min_players=MIN_PLAYERS):
        self.my_seat = my_seat
        self.k = k
        self.min_players = min_players
        self._bcast = send_broadcast
        self._direct = send_directed
        self._on_abort = on_abort
        self._on_error = on_error
        self._print = logger

        self.live = set(range(k))
        self.disconnected = {}            # seat -> reason
        self.aborted = False
        self.error_log = []               # (sender, payload) for every ERROR seen
        self._listeners = [on_disconnect] if on_disconnect else []
        self._lock = threading.RLock()

        self._sent_errors = set()

        self._incidents = {}              # incident_id -> {"offender","reporters"}
        self._channel_failed = {}         # offender -> set(reporter seats)

        self._pending_pings = {}          # (seat, sent_at_ms) -> Event
        self._srtt = {}                   # seat -> seconds

    # ------------------------------------------------------------------ util
    def _say(self, text):
        self._print("[DISCONNECT/ERROR] " + text)

    def add_listener(self, fn):
        """fn(seat, reason) is called once per newly DISCONNECTED peer."""
        self._listeners.append(fn)

    def is_live(self, seat):
        with self._lock:
            return seat in self.live

    # ------------------------------------------------------- ring navigation
    def neighbor(self, seat, direction):
        """Ring is never recomputed; dead seats are skipped (11.3)."""
        step = -1 if direction == "left" else +1
        with self._lock:
            s = seat
            for _ in range(self.k):
                s = (s + step) % self.k
                if s in self.live and s != seat:
                    return s
        return seat

    def pass_target(self, age):
        """Seat to send HAND_PASS to (left in Ages I/III, right in Age II)."""
        return self.neighbor(self.my_seat, "right" if age == 2 else "left")

    def pass_source(self, age):
        """Seat our inbound HAND_PASS comes from."""
        return self.neighbor(self.my_seat, "left" if age == 2 else "right")

    # ----------------------------------------------------------------- ERROR
    def raise_error(self, code, offending_seat, detail, incident_id=None):
        """Broadcast ERROR (deduplicated) and log it locally."""
        if code not in ERROR_CODES:
            raise ValueError("unknown error code " + str(code))
        key = (code, offending_seat, detail, incident_id)
        with self._lock:
            if key in self._sent_errors:
                return False
            self._sent_errors.add(key)
        payload = {"code": code, "offending_peer": offending_seat, "detail": detail}
        if incident_id is not None:
            payload["incident_id"] = incident_id
        self._say("send ERROR %s" % payload)
        self.error_log.append((self.my_seat, payload))
        self._bcast(MSG_ERROR, payload)
        return True

    def malformed(self, sender_seat, detail):
        self.raise_error("MALFORMED_MESSAGE", sender_seat, detail)

    def out_of_phase(self, sender_seat, detail):
        self.raise_error("OUT_OF_PHASE", sender_seat, detail)

    def handle_error(self, sender_seat, payload):
        """Handle a received ERROR. Never raises."""
        try:
            code = payload.get("code")
            offender = payload.get("offending_peer")
            detail = payload.get("detail", "")
            incident = payload.get("incident_id")
            if (code not in ERROR_CODES or not isinstance(offender, int)
                    or isinstance(offender, bool) or not isinstance(detail, str)
                    or not (0 <= offender < self.k)):
                self._say("ignored malformed ERROR from seat %s: %r" % (sender_seat, payload))
                return
            self._say("recv ERROR from seat %d: code=%s offending_peer=%d detail=%s%s"
                      % (sender_seat, code, offender, detail,
                         " incident=" + str(incident) if incident else ""))
            self.error_log.append((sender_seat, dict(payload)))
            with self._lock:
                sender_live = sender_seat in self.live
            if code == "TIMEOUT" and sender_live:
                if incident is not None:
                    self._on_incident_report(sender_seat, offender, incident)
                elif detail.startswith(RETRY_DETAIL):
                    self._on_channel_report(sender_seat, offender)
            if self._on_error:
                try:
                    self._on_error(sender_seat, payload)
                except Exception as exc:  # a listener must never crash us
                    self._say("on_error listener raised: %r" % exc)
        except Exception as exc:
            self._say("ERROR handler survived: %r" % exc)

    # ------------------------------------------------- disconnection engine
    def _mark(self, seat, reason, announce=True):
        if seat == self.my_seat:
            return False
        with self._lock:
            if seat not in self.live:
                return False
            self.live.discard(seat)
            self.disconnected[seat] = reason
            self._say("seat %d marked DISCONNECTED (%s); live=%s"
                      % (seat, reason, sorted(self.live)))
        # Section 11.3: once consensus / a single-miss rule fires, broadcast DISCONNECT {reason, offending_peer}.
        # Integrated mode: the listener (draft.drop -> ceremony.drop) sends it; standalone mode sends it here.
        if announce and not self._listeners:
            self._bcast(MSG_DISCONNECT, {"reason": reason, "offending_peer": seat})
        for fn in list(self._listeners):
            try:
                fn(seat, reason)
            except Exception as exc:
                self._say("disconnect listener raised: %r" % exc)
        self.check_quorum()
        self._reevaluate()
        return True

    def check_quorum(self):
        """Abort when fewer than min_players remain (11.1 / 11.3)."""
        with self._lock:
            if self.aborted or len(self.live) >= self.min_players:
                return False
            self.aborted = True
            remaining = sorted(self.live)
        self._say("QUORUM LOST (live=%s) - aborting session" % remaining)
        self._bcast(MSG_DISCONNECT, {"reason": "QUORUM_LOST"})
        if self._on_abort:
            self._on_abort("QUORUM_LOST")
        return True

    def quit(self):
        """Voluntary exit."""
        self._say("sending DISCONNECT USER_QUIT")
        self._bcast(MSG_DISCONNECT, {"reason": "USER_QUIT"})

    def handle_disconnect(self, sender_seat, payload):
        """Received DISCONNECT (best-effort). Never raises."""
        try:
            reason = payload.get("reason")
            if reason not in DISCONNECT_REASONS:
                reason = "USER_QUIT"
            about = sender_seat
            self._say("recv DISCONNECT from seat %d reason=%s about=%s"
                      % (sender_seat, reason, about))
            about = payload.get("offending_peer", sender_seat)
            if about == sender_seat:
                self._mark(sender_seat, reason, announce=False)
            # A DISCONNECT about a third party is informational only: this peer
            # decides for itself (single-miss rules or consensus), never unilaterally.
        except Exception as exc:
            self._say("DISCONNECT handler survived: %r" % exc)

    # ----------------------------------- single-miss (broadcast-observable)
    def verify_seed_reveal(self, seat, nonce_hex, commitment_hex):
        """True if SHA256(nonce) == commitment; otherwise ERROR + disconnect."""
        import hashlib
        ok = (isinstance(nonce_hex, str) and _HEX64_RE.match(nonce_hex)
              and hashlib.sha256(bytes.fromhex(nonce_hex)).hexdigest() == commitment_hex)
        if ok:
            return True
        self.raise_error("COMMITMENT_MISMATCH", seat,
                         "SEED_REVEAL does not match SEED_COMMIT")
        self._mark(seat, "PROTOCOL_VIOLATION")
        return False

    def missed_seed_barrier(self, seats, which="SEED_COMMIT"):
        for s in seats:
            self.raise_error("TIMEOUT", s, "%s barrier missed (T_SEED_TIMEOUT)" % which)
            self._mark(s, "TIMEOUT")

    def missed_score_report(self, seat):
        self.raise_error("TIMEOUT", seat, "SCORE_REPORT barrier missed (T_SCORE_TIMEOUT)")
        self._mark(seat, "TIMEOUT")

    # --------------------------------------- RETRY_MAX on a channel (6.3)
    def channel_failed(self, seat):
        """Reliability layer: RETRY_MAX consecutive timeouts on my channel to seat.
        Alone this never disconnects; every other live peer's channel must fail too."""
        with self._lock:
            if seat not in self.live or seat == self.my_seat:
                return
            self._channel_failed.setdefault(seat, set()).add(self.my_seat)
        self._say("channel to seat %d FAILED (%s); stop sending on it" % (seat, RETRY_DETAIL))
        self.raise_error("TIMEOUT", seat,
                         "%s on channel to seat %d" % (RETRY_DETAIL, seat))
        self._check_channel(seat)

    def _on_channel_report(self, reporter, offender):
        with self._lock:
            self._channel_failed.setdefault(offender, set()).add(reporter)
        self._check_channel(offender)

    def _check_channel(self, offender):
        with self._lock:
            if offender not in self.live or offender == self.my_seat:
                return
            needed = self.live - {offender}
            done = needed and needed <= self._channel_failed.get(offender, set())
        if done:
            self._mark(offender, "TIMEOUT")

    # ------------------- private failure: resource timeout consensus (7.9)
    def start_resource_incident(self, offending_seat, detail="RESOURCE_OFFER timeout"):
        """Querying peer: RESOURCE_QUERY (+1 retry) got no RESOURCE_OFFER.
        Does NOT disconnect; broadcasts the incident and waits for corroboration."""
        incident = secrets.token_hex(8)
        with self._lock:
            if offending_seat not in self.live:
                return None
            self._incidents[incident] = {"offender": offending_seat,
                                         "reporters": {self.my_seat}}
        self.raise_error("TIMEOUT", offending_seat, detail, incident_id=incident)
        self._check_incident(incident)
        return incident

    def _on_incident_report(self, reporter, offender, incident):
        if not isinstance(incident, str) or not _INCIDENT_RE.match(incident):
            self._say("ignored TIMEOUT with bad incident_id %r" % (incident,))
            return
        first_sight = False
        with self._lock:
            inc = self._incidents.get(incident)
            if inc is None:
                inc = {"offender": offender, "reporters": set()}
                self._incidents[incident] = inc
                first_sight = True
            if inc["offender"] != offender:
                self._say("incident %s offender mismatch; ignored" % incident)
                return
            inc["reporters"].add(reporter)
            offender_is_me = offender == self.my_seat
            offender_live = offender in self.live
        if offender_is_me:
            self._say("seat %d reports incident %s against ME" % (reporter, incident))
            return
        if not offender_live:
            return
        if first_sight:
            threading.Thread(target=self._corroborate, args=(incident, offender),
                             daemon=True).start()
        self._check_incident(incident)

    def _corroborate(self, incident, offender):
        """PING-test my own channel to the offender (one retry); only if silent
        too, echo the same incident_id."""
        if self.ping_test(offender):
            self._say("incident %s: seat %d answered my PING - NOT corroborating"
                      % (incident, offender))
            return
        with self._lock:
            inc = self._incidents.get(incident)
            if inc is None or self.my_seat in inc["reporters"]:
                return
            inc["reporters"].add(self.my_seat)
        self.raise_error("TIMEOUT", offender, "PING/PONG silent (corroborating)",
                         incident_id=incident)
        self._check_incident(incident)

    def _check_incident(self, incident):
        with self._lock:
            inc = self._incidents.get(incident)
            if inc is None:
                return
            offender = inc["offender"]
            if offender not in self.live or offender == self.my_seat:
                return
            needed = self.live - {offender}
            done = needed <= inc["reporters"]
        if done:
            self._say("incident %s: consensus reached against seat %d" % (incident, offender))
            self._mark(offender, "TIMEOUT")

    def _reevaluate(self):
        with self._lock:
            incidents = list(self._incidents)
            offenders = list(self._channel_failed)
        for i in incidents:
            self._check_incident(i)
        for o in offenders:
            self._check_channel(o)

    # ------------------------------------------------------------ PING / PONG
    def ping(self, seat):
        sent = int(time.monotonic() * 1000)
        ev = threading.Event()
        with self._lock:
            self._pending_pings[(seat, sent)] = ev
        self._direct(seat, MSG_PING, {"sent_at_ms": sent})
        return sent, ev

    def ping_test(self, seat, timeout=T_RESOURCE_TIMEOUT):
        """PING; if no matching PONG within timeout, re-send once."""
        for _ in range(2):
            sent, ev = self.ping(seat)
            ok = ev.wait(timeout)
            with self._lock:
                self._pending_pings.pop((seat, sent), None)
            if ok:
                return True
        return False

    def handle_ping(self, sender_seat, payload):
        try:
            self._direct(sender_seat, MSG_PONG,
                         {"echo_sent_at_ms": int(payload["sent_at_ms"])})
        except Exception as exc:
            self._say("bad PING from seat %s: %r" % (sender_seat, exc))

    def handle_pong(self, sender_seat, payload):
        try:
            sent = int(payload["echo_sent_at_ms"])
        except Exception as exc:
            self._say("bad PONG from seat %s: %r" % (sender_seat, exc))
            return
        with self._lock:
            ev = self._pending_pings.get((sender_seat, sent))
            if ev is None:
                return
            rtt = max(0.0, time.monotonic() - sent / 1000.0)
            old = self._srtt.get(sender_seat)
            self._srtt[sender_seat] = rtt if old is None else 0.875 * old + 0.125 * rtt
        self._say("PONG from seat %d rtt=%.1f ms" % (sender_seat, rtt * 1000))
        ev.set()

    def rto(self, seat):
        """Per-channel RTO seeded from measured RTT (falls back to RTO_INIT)."""
        with self._lock:
            srtt = self._srtt.get(seat)
        if srtt is None:
            return RTO_INIT
        return min(RTO_MAX, max(0.05, 2.0 * srtt))

    # -------------------------------------------------------------- dispatch
    def handle_message(self, sender_seat, msg_type, payload):
        if msg_type == MSG_ERROR:
            self.handle_error(sender_seat, payload)
        elif msg_type == MSG_PING:
            self.handle_ping(sender_seat, payload)
        elif msg_type == MSG_PONG:
            self.handle_pong(sender_seat, payload)
        elif msg_type == MSG_DISCONNECT:
            self.handle_disconnect(sender_seat, payload)


class MeshDisconnectManager(DisconnectManager):
    """DisconnectManager on top of the PeerMesh. PING/PONG are handled inside the mesh, so `probe(seat, timeout)` must
    PING the peer and return True only if the MATCHING PONG arrives within `timeout` (Section 7.9: one re-send of the
    PING, each attempt bounded by T_RESOURCE_TIMEOUT). Drops decided elsewhere can be mirrored without re-announcing."""

    def __init__(self, *a, probe=None, t_resource_timeout=T_RESOURCE_TIMEOUT, **kw):
        super().__init__(*a, **kw)
        self._probe = probe                       # callable(seat, timeout) -> bool, must not consume the mesh inbox
        self._t_resource = t_resource_timeout

    def ping_test(self, seat, timeout=None):
        t = self._t_resource if timeout is None else timeout
        for _ in range(2):                        # PING, then re-send once if no matching PONG within the window
            if self._probe and self._probe(seat, t):
                return True
        return False

    def sync(self, seat, reason):
        """Mirror a disconnect already executed by the engine (no DISCONNECT broadcast, no listeners)."""
        if seat == self.my_seat:
            return
        with self._lock:
            if seat not in self.live:
                return
            self.live.discard(seat)
            self.disconnected[seat] = reason
        self._reevaluate()

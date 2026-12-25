#!/usr/bin/env python3
"""7WD peer (parts 1-9): lobby -> mesh -> ceremony -> Ages I-III draft with resource trading, military, scoring,
disconnect consensus and chat.

Example (3 terminals on one machine):
  python run_peer.py --room cs-netwk-w3 --name Alice --verbose --host 127.0.0.1 --broadcast 127.255.255.255
  python run_peer.py --room cs-netwk-w3 --name Bob   --verbose --host 127.0.0.1 --broadcast 127.255.255.255
  python run_peer.py --room cs-netwk-w3 --name Cara  --verbose --host 127.0.0.1 --broadcast 127.255.255.255
On a real LAN just omit --host/--broadcast.
"""
import argparse
import queue
import socket
import sys
import threading
import time

from sevenwd.bcast import BroadcastTap
from sevenwd.cards import load_database
from sevenwd.ceremony import CeremonyEngine
from sevenwd.config import DEFAULT_BROADCAST, LOBBY_PORT, Timers
from sevenwd.draft import DraftEngine, HumanStrategy
from sevenwd.gui import GuiServer, GuiStrategy
from sevenwd.lobby import Lobby, RoomFullError, lobby_id_from_room
from sevenwd.mesh import PeerMesh
from sevenwd.transport import UdpSocket
from sevenwd.verbose import log


def detect_local_ip() -> str:
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("10.255.255.255", 1))      # UDP connect sends nothing; just selects the interface
        return s.getsockname()[0]
    except OSError:
        return "127.0.0.1"
    finally:
        s.close()


def all_local_ips() -> set:
    ips = {"127.0.0.1"}
    try:
        ips.update(socket.gethostbyname_ex(socket.gethostname())[2])
    except OSError:
        pass
    return ips


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="7WD peer: lobby + reliable mesh (parts 1-3)")
    p.add_argument("--room", required=True, help="room code (hashed into the 128-bit lobby/session id)")
    p.add_argument("--name", default="player", help="display name")
    p.add_argument("-v", "--verbose", action="store_true", help="VERBOSE MODE: log every message sent/received")
    p.add_argument("--hide-acks", action="store_true", help="in verbose mode, hide bare ACK lines")
    p.add_argument("--host", default=None, help="IPv4 address to advertise (default: auto-detect)")
    p.add_argument("--port", type=int, default=0, help="game-channel UDP port (default: ephemeral)")
    p.add_argument("--lobby-port", type=int, default=LOBBY_PORT)
    p.add_argument("--broadcast", default=DEFAULT_BROADCAST, help="broadcast address for lobby traffic")
    p.add_argument("--no-precheck", action="store_true", help="skip the room-full precheck")
    p.add_argument("--db", default=None, help="card database (.json or .xlsx); default data/card_database.json")
    p.add_argument("--sides", choices=("both", "A"), default="both",
                   help="Wonder sides in use (Section 7.6); MUST be identical on every peer")
    p.add_argument("--no-game", action="store_true", help="stop after the lobby (parts 1-3 behaviour)")
    p.add_argument("--no-bcast-copy", action="store_true",
                   help="do not send the Section 4 one-datagram broadcast copy of broadcast messages")
    p.add_argument("--print-log", action="store_true", help="print the Public Log when the draft completes")
    p.add_argument("--gui", action="store_true", help="open the browser GUI (hand, tableaus, log, chat, console)")
    p.add_argument("--gui-port", type=int, default=8765, help="local port for the GUI (next free port is used if busy)")
    p.add_argument("--no-browser", action="store_true", help="with --gui: do not auto-open the browser")
    p.add_argument("--run-seconds", type=float, default=0, help="exit this long after the lobby closes (0=until /quit)")
    g = p.add_argument_group("timer overrides (seconds; defaults from RFC Section 10)")
    for name in ("lobby_timeout", "lobby_quiet", "lobby_stale", "lobby_announce_interval",
                 "ack_delay", "rto_init", "rto_max", "ping_interval", "join_timeout", "seed_timeout",
                 "turn_timeout"):
        g.add_argument("--" + name.replace("_", "-"), type=float, default=None)
    g.add_argument("--retry-max", type=int, default=None)
    return p.parse_args(argv)


def build_timers(a) -> Timers:
    return Timers().with_overrides(
        t_lobby_timeout=a.lobby_timeout, t_lobby_quiet=a.lobby_quiet, t_lobby_stale=a.lobby_stale,
        t_lobby_announce_interval=a.lobby_announce_interval, t_ack_delay=a.ack_delay,
        rto_init=a.rto_init, rto_max=a.rto_max, ping_interval=a.ping_interval, retry_max=a.retry_max,
        t_join_timeout=a.join_timeout, t_seed_timeout=a.seed_timeout, t_turn_timeout=a.turn_timeout)


HELP = ("commands: /help  /roster  /peers  /ping  /status  /state  /hand  /play <n>  /tableau  /log  "
        "/verbose [on|off]  /score  /dm <peer_id> <text>  /gm <text>  /history  /cancel (leave lobby)  /quit")


def main(argv=None) -> int:
    a = parse_args(argv)
    log.identity = a.name
    log.hide_acks = a.hide_acks
    if a.verbose:
        log.enable()
    timers = build_timers(a)
    host = a.host or detect_local_ip()
    sock = UdpSocket("0.0.0.0", a.port)
    session_id = lobby_id_from_room(a.room)
    failed_peers = []
    mesh = PeerMesh(sock, session_id, timers, log,
                    on_channel_failed=lambda pid: print(f"!! channel to peer {pid} FAILED (RETRY_MAX)"),
                    on_protocol_error=lambda c, pid, d: print(f"!! {c} from peer {pid}: {d}"))
    mesh.start()
    lobby = Lobby(a.room, a.name, host, sock, sock.local_port, timers, log, a.lobby_port, a.broadcast,
                  all_local_ips())
    quit_evt = threading.Event()
    closed_evt = threading.Event()
    ceremony_done = threading.Event()
    draft_done = threading.Event()
    answers: "queue.Queue[int]" = queue.Queue()      # option numbers typed with /play for --play human
    holder = {}                                 # holder['engine'] / holder['draft'] once the lobby has closed

    def on_closed(m):
        mesh.set_manifest(m)
        holder["manifest"] = m
        if not a.no_bcast_copy:                    # Section 4: broadcast copy + listener on LOBBY_PORT
            try:
                mesh.bcast_to = (a.broadcast, a.lobby_port)
                tap = BroadcastTap(mesh, a.lobby_port)
                tap.start()
                holder["tap"] = tap
            except OSError as exc:
                mesh.bcast_to = None
                print(f"  (broadcast copy disabled: {exc})")
        print(f"\n*** Lobby closed. You are peer {m.my_peer_id}. Session roster:")
        for p in m.peers:
            print(f"    peer {p.peer_id}: {p.display_name} @ {p.host}:{p.port}"
                  f"{'  (me)' if p.peer_id == m.my_peer_id else ''}")
        print("*** Session ID:", m.session_id.hex())
        closed_evt.set()
        if not a.no_game:                       # Part 4 -> Part 5, on the mesh just built
            def ceremony():
                eng = CeremonyEngine(mesh, m, timers, load_database(a.db), log, a.sides == "both")
                holder["engine"] = eng
                try:
                    res = eng.run()
                    ceremony_done.set()
                    if res["ok"]:
                        strategy = GuiStrategy(answers) if a.gui else HumanStrategy(answers)
                        draft = DraftEngine(eng, strategy, print_log=a.print_log)
                        holder["draft"] = draft
                        draft.run()
                        draft_done.set()
                        draft.idle(quit_evt)        # keep serving chat / slower peers until /quit
                finally:
                    mesh.drain(3)
                    ceremony_done.set()
                    draft_done.set()
            threading.Thread(target=ceremony, name="7wd-game", daemon=True).start()

    def on_failed(reason):
        print(f"\n*** Lobby ended: {reason}")
        quit_evt.set()

    def commands():
        for line in sys.stdin:
            parts = line.strip().split()
            if not parts:
                continue
            c = parts[0].lower()
            if c == "/help":
                print(HELP)
            elif c == "/verbose":
                if len(parts) > 1:
                    log.enabled = parts[1].lower() in ("on", "1", "true")
                else:
                    log.toggle()
                print("verbose mode:", "ON" if log.enabled else "OFF")
            elif c == "/roster":
                for e in lobby.snapshot():
                    print(f"  {e.lobby_peer_id[:8]}.. {e.display_name} {e.host}:{e.port}"
                          f"{' (me)' if e.lobby_peer_id == lobby.my_id else ''}")
            elif c == "/peers" or c == "/status":
                for s in mesh.status() or ["(no channels yet)"]:
                    print("  " + s)
            elif c == "/ping":
                for pid in list(mesh.channels):
                    mesh.ping(pid)
            elif c == "/state":
                eng, draft = holder.get("engine"), holder.get("draft")
                if eng is None or eng.result is None:
                    print("  ceremony not finished yet" + (f" (state {eng.state})" if eng else ""))
                else:
                    for k, v in eng.result.items():
                        print(f"  {k}: {v}")
                if draft is not None:
                    print(f"  draft state: {draft.state}; public-log events: {len(draft.public_log.events)}")
                    if draft.result:
                        for k, v in draft.result.items():
                            print(f"  {k}: {v}")
            elif c == "/hand":
                draft = holder.get("draft")
                if draft is None:
                    print("  draft not started")
                else:
                    print(f"  hand ({len(draft.hand)}): {draft.hand}")
                    h = getattr(draft.strategy, "last", None)
                    if h is not None:
                        print(draft.strategy.describe(h))
            elif c == "/play":
                try:
                    answers.put(int(parts[1]))
                except (IndexError, ValueError):
                    print("usage: /play <option number>")
            elif c == "/tableau":
                draft = holder.get("draft")
                print(draft.tableau_report() if draft else "  draft not started")
            elif c == "/log":
                draft = holder.get("draft")
                print(draft.format_log() if draft else "  draft not started")
            elif c == "/score":
                draft = holder.get("draft")
                print(draft.score_report() if draft else "  draft not started")
            elif c in ("/dm", "/gm", "/history"):
                eng = holder.get("engine")
                if eng is None:
                    print("  chat is available once the lobby has closed and the HELLO exchange has started")
                    continue
                try:
                    if c == "/dm":
                        eng.chat.send_dm(int(parts[1]), " ".join(parts[2:]))
                    elif c == "/gm":
                        eng.chat.send_group(" ".join(parts[1:]))
                    else:
                        for _, kind, frm, to, text in eng.chat.history:
                            print(f"  {kind} peer {frm}->{'all' if to is None else 'peer ' + str(to)}: {text}")
                except (ValueError, IndexError) as e:
                    print("chat error:", e)
            elif c == "/cancel":
                lobby.cancel()
                print("left the lobby")
                quit_evt.set()
            elif c == "/quit":
                draft = holder.get("draft")
                if draft is not None:
                    draft.dm.quit()                 # DISCONNECT USER_QUIT (best effort, Section 11.3)
                quit_evt.set()
            else:
                print("unknown command; " + HELP)
    threading.Thread(target=commands, daemon=True).start()
    holder["lobby"] = lobby
    gui = None
    if a.gui:
        gui = GuiServer(a.name, holder, answers, log, quit_evt.set, a.gui_port, not a.no_browser)
        gui.start()

    try:
        lobby.start(on_closed, on_failed, precheck=not a.no_precheck)
    except RoomFullError as e:
        print("!!", e)
        return 2
    except OSError as e:
        print("!! could not bind lobby socket:", e)
        return 2
    print(f"Searching for players in room '{a.room}' (need 3-7)... type /help for commands")
    try:
        while not quit_evt.is_set():
            if closed_evt.is_set() and a.run_seconds:
                time.sleep(a.run_seconds)
                break
            time.sleep(0.2)
    except KeyboardInterrupt:
        pass
    finally:
        if not closed_evt.is_set():
            lobby.cancel()
        else:
            lobby.shutdown()
        if gui is not None:
            gui.stop()
        if holder.get("tap"):
            holder["tap"].stop()
        mesh.close()
        sock.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())

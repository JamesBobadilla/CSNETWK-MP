"""Browser GUI for a 7WD peer (stdlib only). Start with:  python run_peer.py ... --gui

Serves a local page (127.0.0.1) that shows the hand, every tableau, the Public Log, scores, chat and the live
verbose console, and lets the player click a card/action instead of typing /play N. The game engine is untouched:
the GUI feeds the same answers queue that /play uses and only reads engine state.
"""
from __future__ import annotations

import collections
import json
import queue
import sys
import threading
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .draft import HumanStrategy

ROMAN = {1: "I", 2: "II", 3: "III"}


class GuiStrategy(HumanStrategy):
    """HumanStrategy that also exposes the pending decision to the GUI."""

    def __init__(self, answers=None, out=print):
        super().__init__(answers, out)
        self.pending = None

    def choose(self, v):
        self._drain()
        self.pending = {"kind": "turn", "view": v}
        try:
            return super().choose(v)
        finally:
            self.pending = None

    def choose_bonus(self, options):
        if not options:
            return None
        self._drain()
        self.pending = {"kind": "bonus", "options": list(options)}
        try:
            return super().choose_bonus(options)
        finally:
            self.pending = None

    def _drain(self):
        try:
            while True:
                self.answers.get_nowait()
        except queue.Empty:
            pass


class _Tee:
    def __init__(self, orig, buf):
        self.orig, self.buf, self._part = orig, buf, ""

    def write(self, s):
        try:
            self.orig.write(s)
        except Exception:
            pass
        self._part += s
        while "\n" in self._part:
            line, self._part = self._part.split("\n", 1)
            if line.strip():
                self.buf.append(line)
        return len(s)

    def flush(self):
        try:
            self.orig.flush()
        except Exception:
            pass

    def __getattr__(self, n):
        return getattr(self.orig, n)


def _cost_text(c):
    parts = []
    if c.coins:
        parts.append(f"{c.coins} coin" + ("s" if c.coins > 1 else ""))
    parts += [f"{n} {r.lower()}" for r, n in c.resources]
    return ", ".join(parts) or "free"


class GuiServer:
    def __init__(self, name, ctx, answers, log, quit_fn, port=8765, open_browser=True):
        self.name, self.ctx, self.answers, self.log, self.quit_fn = name, ctx, answers, log, quit_fn
        self.port, self.open_browser = port, open_browser
        self.console = collections.deque(maxlen=500)
        self._last = {}
        self.httpd = None

    # ------------------------------------------------------------------ state
    def _card_info(self, db, name):
        c = db.cards.get(name)
        if not c:
            return {"name": name, "color": "", "cost": "", "effect": ""}
        return {"name": name, "color": c.color, "cost": _cost_text(c.cost), "effect": c.effect_text,
                "chain_from": list(c.chain_from), "chain_to": list(c.chain_to)}

    def state(self):
        ctx = self.ctx
        s = {"name": self.name, "verbose": bool(self.log.enabled), "phase": "lobby", "console": list(self.console)[-300:],
             "lobby": [], "peers": [], "chat": []}
        lobby = ctx.get("lobby")
        if lobby is not None:
            try:
                s["lobby"] = [{"id": e.lobby_peer_id[:8], "name": e.display_name, "me": e.lobby_peer_id == lobby.my_id}
                              for e in lobby.snapshot()]
            except Exception:
                pass
        m = ctx.get("manifest")
        if m is not None:
            s["phase"] = "session"
            s["me"] = m.my_peer_id
            s["peers"] = [{"id": p.peer_id, "name": p.display_name} for p in m.peers]
        eng, d = ctx.get("engine"), ctx.get("draft")
        if eng is not None:
            s["ceremony"] = str(eng.state)
            try:
                s["chat"] = [{"kind": k, "from": f, "to": t, "text": x} for _, k, f, t, x in list(eng.chat.history)[-100:]]
            except Exception:
                pass
        if d is not None:
            s["phase"] = "game"
            s["draft_state"] = str(d.state)
            s["age"], s["turn"] = d.cur
            db = d.db
            s["hand"] = [self._card_info(db, c) for c in list(d.hand)]
            s["tableaus"] = []
            for pid in d.setup.ring:
                t = d.tabs[pid]
                s["tableaus"].append({
                    "seat": t.seat, "peer": pid, "me": pid == d.me,
                    "name": next((p["name"] for p in s["peers"] if p["id"] == pid), str(pid)),
                    "gone": pid in d.dropped, "wonder": f"{t.board.name} ({t.board.side})",
                    "start": t.board.start_resource, "coins": t.coins, "stages": t.stages,
                    "stage_total": len(t.board.stages), "shields": t.shields,
                    "built": [self._card_info(db, c) for c in sorted(t.built)]})
            s["log"] = [{"age": e["age"], "turn": e["turn"], "seat": e["seat"], "peer": e["peer"], "action": e["action"],
                         "what": str(e.get("card_id", e.get("stage_index", "")))}
                        for e in d.public_log.sorted_events()][-200:]
            pend = getattr(d.strategy, "pending", None)
            if pend and pend["kind"] == "turn":
                v = pend["view"]
                opts = []
                for i, (c, a) in enumerate(v.options):
                    info = self._card_info(db, c)
                    info.update({"i": i, "action": a})
                    if a == "WONDER_STAGE":
                        ns = v.tab.next_stage()
                        info["stage_cost"] = _cost_text(ns.cost) if ns else ""
                        info["stage_effect"] = ns.effect_text if ns else ""
                    opts.append(info)
                s["pending"] = {"kind": "turn", "age": v.age, "turn": v.turn, "options": opts}
            elif pend and pend["kind"] == "bonus":
                s["pending"] = {"kind": "bonus", "options": [dict(self._card_info(db, c), i=i, action="BUILD (free)")
                                                           for i, c in enumerate(pend["options"])]}
            try:
                s["scores"] = self._scores(d)
            except Exception:
                s["scores"] = None
            s["game_end"] = d.game_end
            s["abort"] = d.abort
        return s

    def _scores(self, d):
        cats = ("military", "treasury", "wonder", "civilian", "scientific", "commercial", "guilds", "total")
        rows = []
        for seat in sorted(d.scoring.live):
            sc = d.scoring.compute_scores(seat)
            rows.append({"seat": seat, "peer": d.setup.ring[seat], **{c: sc[c] for c in cats}})
        return {"cats": cats, "rows": rows}

    def safe_state(self):
        try:
            self._last = self.state()
        except Exception as e:           # engine mutating underneath us: serve the previous snapshot
            self._last = dict(self._last, gui_warning=repr(e))
        return self._last

    # ------------------------------------------------------------------ server
    def start(self):
        outer = self
        sys.stdout = _Tee(sys.stdout, self.console)

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _send(self, code, body, ctype="application/json"):
                data = body if isinstance(body, bytes) else body.encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", ctype + "; charset=utf-8")
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self):
                if self.path in ("/", "/index.html"):
                    self._send(200, PAGE.replace("__NAME__", outer.name), "text/html")
                elif self.path.startswith("/api/state"):
                    self._send(200, json.dumps(outer.safe_state(), default=str))
                else:
                    self._send(404, "{}")

            def do_POST(self):
                n = int(self.headers.get("Content-Length") or 0)
                try:
                    body = json.loads(self.rfile.read(n) or b"{}")
                except ValueError:
                    body = {}
                res = outer.action(self.path, body)
                self._send(200, json.dumps(res))

        port = self.port
        for _ in range(20):
            try:
                self.httpd = ThreadingHTTPServer(("127.0.0.1", port), H)
                break
            except OSError:
                port += 1
        if self.httpd is None:
            raise OSError("no free port for the GUI")
        self.port = port
        threading.Thread(target=self.httpd.serve_forever, name="7wd-gui", daemon=True).start()
        url = f"http://127.0.0.1:{port}/"
        print(f"GUI running at {url}")
        if self.open_browser:
            try:
                webbrowser.open(url)
            except Exception:
                pass

    def stop(self):
        if self.httpd:
            self.httpd.shutdown()

    def action(self, path, b):
        ctx = self.ctx
        if path == "/api/play":
            try:
                self.answers.put(int(b["n"]))
                return {"ok": True}
            except (KeyError, ValueError):
                return {"ok": False}
        if path == "/api/verbose":
            self.log.enabled = bool(b.get("on"))
            return {"ok": True, "verbose": self.log.enabled}
        if path == "/api/chat":
            eng = ctx.get("engine")
            if eng is None:
                return {"ok": False, "error": "chat is available once the lobby has closed"}
            text = str(b.get("text", ""))
            try:
                if b.get("to") in (None, "", "all"):
                    eng.chat.send_group(text)
                else:
                    eng.chat.send_dm(int(b["to"]), text)
                return {"ok": True}
            except Exception as e:
                return {"ok": False, "error": str(e)}
        if path == "/api/cancel":
            lobby = ctx.get("lobby")
            if lobby is not None and ctx.get("manifest") is None:
                lobby.cancel()
                self.quit_fn()
            return {"ok": True}
        if path == "/api/quit":
            d = ctx.get("draft")
            if d is not None:
                try:
                    d.dm.quit()
                except Exception:
                    pass
            self.quit_fn()
            return {"ok": True}
        return {"ok": False}


PAGE = r"""<!doctype html><html><head><meta charset="utf-8"><title>7WD - __NAME__</title>
<meta name="viewport" content="width=device-width, initial-scale=1">
<style>
:root{--bg:#f4f1ea;--panel:#fffdf8;--ink:#2b2620;--mute:#7a7165;--line:#ddd5c6;--accent:#8a5a1c}
@media (prefers-color-scheme:dark){:root{--bg:#1d1a16;--panel:#27231e;--ink:#eee7d9;--mute:#a79d8d;--line:#3a342b;--accent:#e0a85a}}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--ink);font:14px/1.4 system-ui,sans-serif}
header{display:flex;gap:12px;align-items:center;padding:10px 16px;border-bottom:1px solid var(--line);background:var(--panel);position:sticky;top:0;z-index:5}
header h1{font-size:16px;margin:0}header .sp{flex:1}
button{font:inherit;border:1px solid var(--line);background:var(--panel);color:var(--ink);border-radius:6px;padding:5px 10px;cursor:pointer}
button:hover{border-color:var(--accent)}button.primary{background:var(--accent);color:#fff;border-color:var(--accent)}
main{display:grid;grid-template-columns:minmax(0,2fr) minmax(0,1fr);gap:12px;padding:12px;max-width:1400px;margin:auto}
@media(max-width:900px){main{grid-template-columns:1fr}}
section{background:var(--panel);border:1px solid var(--line);border-radius:8px;padding:10px 12px}
section h2{font-size:13px;margin:0 0 8px;text-transform:uppercase;letter-spacing:.05em;color:var(--mute)}
.col{display:flex;flex-direction:column;gap:12px;min-width:0}
.cards{display:flex;flex-wrap:wrap;gap:8px}
.card{border:1px solid var(--line);border-left:6px solid #999;border-radius:6px;padding:6px 8px;min-width:150px;max-width:230px;background:var(--bg)}
.card b{display:block}.card small{color:var(--mute);display:block}
.BROWN{border-left-color:#8b5a2b}.GREY{border-left-color:#999}.BLUE{border-left-color:#2f6fbd}.YELLOW{border-left-color:#d6a800}
.GREEN{border-left-color:#2e8b3d}.RED{border-left-color:#c0392b}.PURPLE{border-left-color:#7d3c98}
.opt{cursor:pointer}.opt:hover{outline:2px solid var(--accent)}
.act{display:inline-block;font-size:11px;font-weight:700;padding:1px 6px;border-radius:10px;background:var(--line);margin-bottom:3px}
.act.BUILD{background:#2e8b3d;color:#fff}.act.WONDER_STAGE{background:#2f6fbd;color:#fff}.act.DISCARD{background:#999;color:#fff}
.tab{border:1px solid var(--line);border-radius:6px;padding:8px;margin-bottom:8px}.tab.me{border-color:var(--accent)}.tab.gone{opacity:.45}
.pill{display:inline-block;padding:0 7px;border-radius:10px;background:var(--line);font-size:12px;margin-right:4px}
.chips{display:flex;flex-wrap:wrap;gap:4px;margin-top:6px}.chip{font-size:12px;padding:1px 7px;border-radius:4px;border:1px solid var(--line);border-left:4px solid #999}
table{border-collapse:collapse;width:100%;font-size:12px}td,th{padding:2px 5px;border-bottom:1px solid var(--line);text-align:right}th:first-child,td:first-child{text-align:left}
pre{margin:0;font:11px/1.35 ui-monospace,Consolas,monospace;white-space:pre-wrap;word-break:break-all;max-height:260px;overflow:auto}
.scroll{max-height:240px;overflow:auto;font-size:12px}.banner{padding:8px 12px;border-radius:6px;margin-bottom:8px;background:var(--accent);color:#fff}
input,select{font:inherit;padding:4px 6px;border:1px solid var(--line);border-radius:6px;background:var(--bg);color:var(--ink)}
.mute{color:var(--mute)}
</style></head><body>
<header><h1>7WD &middot; __NAME__</h1><span id="status" class="mute"></span><span class="sp"></span>
<label><input type="checkbox" id="vb"> verbose</label><button id="quit">Quit</button></header>
<main><div class="col" id="left"></div><div class="col" id="right"></div></main>
<script>
const $=s=>document.querySelector(s);let busy=false,chatOpen=false;
const esc=s=>String(s??'').replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
function cardHtml(c,extra=''){return `<div class="card ${c.color}"><b>${esc(c.name)}</b><small>${esc(c.cost)}</small><small>${esc(c.effect)}</small>${extra}</div>`}
async function post(p,b){return (await fetch(p,{method:'POST',body:JSON.stringify(b||{})})).json()}
async function play(n){await post('/api/play',{n});}
$('#vb').onchange=e=>post('/api/verbose',{on:e.target.checked});
$('#quit').onclick=()=>{if(confirm('Leave the session?'))post('/api/quit')};
function render(s){
 $('#vb').checked=s.verbose;
 $('#status').textContent=s.phase==='lobby'?'searching for players...':(s.draft_state||s.ceremony||'session')+(s.age?` · Age ${s.age} turn ${s.turn}`:'');
 let L='',R='';
 if(s.phase==='lobby'){
  L+=`<section><h2>Lobby roster</h2>${s.lobby.map(p=>`<div>${esc(p.name)} <span class="mute">${p.id}..</span>${p.me?' (me)':''}</div>`).join('')||'<span class="mute">waiting...</span>'}<p><button onclick="post('/api/cancel')">Leave lobby</button></p></section>`;
 }
 if(s.abort)L+=`<div class="banner">Session aborted: ${esc(s.abort)}</div>`;
 if(s.game_end){const w=s.tableaus.find(t=>t.seat===s.game_end.winner_seat);L+=`<div class="banner">Game over &mdash; winner: seat ${s.game_end.winner_seat}${w?' ('+esc(w.name)+')':''}</div>`}
 if(s.pending){
  const p=s.pending;
  L+=`<section><h2>${p.kind==='bonus'?'Free build - pick a card':`Your turn - Age ${p.age}, turn ${p.turn}`}</h2><div class="cards">`+
   p.options.map(o=>cardHtml(o,`<span class="act ${o.action.split(' ')[0]}">${esc(o.action)}</span>`+(o.stage_cost?`<small>stage cost: ${esc(o.stage_cost)}</small>`:'')).replace('class="card','class="card opt').replace('<div','<div onclick="play('+o.i+')"')).join('')+`</div></section>`;
 }
 if(s.hand&&s.hand.length)L+=`<section><h2>Hand (${s.hand.length})</h2><div class="cards">${s.hand.map(c=>cardHtml(c)).join('')}</div></section>`;
 if(s.tableaus)L+=`<section><h2>Tableaus</h2>`+s.tableaus.map(t=>`<div class="tab ${t.me?'me':''} ${t.gone?'gone':''}"><b>${esc(t.name)}</b> <span class="mute">seat ${t.seat}, peer ${t.peer}${t.me?' (me)':''}${t.gone?' - DISCONNECTED':''}</span><br>
  ${esc(t.wonder)} <span class="pill">${esc(t.start)}</span><span class="pill">coins ${t.coins}</span><span class="pill">stages ${t.stages}/${t.stage_total}</span><span class="pill">shields ${t.shields}</span>
  <div class="chips">${t.built.map(c=>`<span class="chip ${c.color}" title="${esc(c.cost+' | '+c.effect)}">${esc(c.name)}</span>`).join('')||'<span class="mute">nothing built</span>'}</div></div>`).join('')+`</section>`;
 if(s.scores&&s.scores.rows.length)R+=`<section><h2>Scores (computed from the Public Log)</h2><table><tr><th>seat</th>${s.scores.cats.map(c=>`<th>${c.slice(0,5)}</th>`).join('')}</tr>${s.scores.rows.map(r=>`<tr><td>${r.seat}</td>${s.scores.cats.map(c=>`<td>${r[c]}</td>`).join('')}</tr>`).join('')}</table></section>`;
 if(s.log)R+=`<section><h2>Public log</h2><div class="scroll" id="logbox">${s.log.map(e=>`<div>A${e.age} T${e.turn} seat ${e.seat}: ${esc(e.action)} ${esc(e.what)}</div>`).join('')}</div></section>`;
 if(s.phase!=='lobby'){
  const opts=s.peers.filter(p=>p.id!==s.me).map(p=>`<option value="${p.id}">DM ${esc(p.name)}</option>`).join('');
  R+=`<section><h2>Chat</h2><div class="scroll" id="chatbox">${s.chat.map(m=>`<div><b>${m.kind==='GM'||m.kind==='GROUP'?'[all]':'[dm]'}</b> peer ${m.from}: ${esc(m.text)}</div>`).join('')}</div>
  <p><select id="cto"><option value="all">Everyone</option>${opts}</select> <input id="ctext" size="22"> <button onclick="sendChat()">Send</button></p></section>`;
 }
 R+=`<section><h2>Console</h2><pre id="con">${esc(s.console.join('\n'))}</pre></section>`;
 const keep={t:$('#ctext')?.value,to:$('#cto')?.value,focus:document.activeElement?.id==='ctext'};
 const sc=['logbox','chatbox','con'].map(i=>{const e=document.getElementById(i);return e?[i,e.scrollTop,e.scrollTop+e.clientHeight>=e.scrollHeight-4]:null});
 $('#left').innerHTML=L;$('#right').innerHTML=R;
 if($('#ctext')){$('#ctext').value=keep.t||'';if(keep.to&&[...$('#cto').options].some(o=>o.value===keep.to))$('#cto').value=keep.to;if(keep.focus)$('#ctext').focus();
  $('#ctext').onkeydown=e=>{if(e.key==='Enter')sendChat()}}
 sc.forEach(x=>{if(!x)return;const e=document.getElementById(x[0]);if(e)e.scrollTop=x[2]?e.scrollHeight:x[1]});
}
async function sendChat(){const t=$('#ctext').value.trim();if(!t)return;const r=await post('/api/chat',{to:$('#cto').value,text:t});if(r.ok)$('#ctext').value='';else alert(r.error||'failed')}
async function tick(){if(!busy){busy=true;try{const s=await (await fetch('/api/state')).json();
 const a=document.activeElement;if(!(a&&a.id==='ctext'&&0))render(s)}catch(e){$('#status').textContent='disconnected from peer process'}busy=false}}
setInterval(tick,700);tick();
</script></body></html>"""

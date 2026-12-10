#!/usr/bin/env python3
"""PITWALL - live F1 timing dashboard server (stdlib only).

    python3 serve.py                 -> http://localhost:8328
    /api/state?src=live                      live session (F1 live timing, SignalR)
    /api/state?src=<recording>&t=<seconds>   replay a recorded/imported session at t seconds from its start
    /api/sessions                            live status + recordings on disk
    /api/track?key=<circuit>&year=<yyyy>     circuit outline (MultiViewer API, cached)
    /api/openf1/sessions?year=2026           past sessions on OpenF1 (for import)
    /api/import?session_key=...              import an OpenF1 session as a replay (real GPS)
"""
import json
import os
import socket
import sys
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, ROOT)
import state as ST  # noqa: E402
from livetiming import REC_DIR, Recorder, SignalRClient, session_slug  # noqa: E402

PORT = int(os.environ.get("PORT", 8328))
HOST = os.environ.get("HOST", "0.0.0.0")
TRACK_DIR = os.path.join(ROOT, "data", "tracks")
os.makedirs(TRACK_DIR, exist_ok=True)
os.makedirs(REC_DIR, exist_ok=True)
UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0 Safari/537.36"


def http_json(url, timeout=25):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", "replace"))


# ---------------------------------------------------------------- tracks
_tracks = {}


def track(key, year):
    k = f"{key}_{year}"
    if k in _tracks:
        return _tracks[k]
    path = os.path.join(TRACK_DIR, k + ".json")
    d = None
    if os.path.exists(path):
        with open(path) as f:
            d = json.load(f)
    else:
        for y in (year, int(year) - 1, int(year) - 2):
            try:
                d = http_json(f"https://api.multiviewer.app/api/v1/circuits/{key}/{y}")
                break
            except Exception:
                continue
        if d:
            with open(path, "w") as f:
                json.dump(d, f)
    if d:
        d = {k2: d.get(k2) for k2 in ("x", "y", "rotation", "corners", "pitLoss", "marshalSectors", "circuitName")}
    _tracks[k] = d
    return d


def pitloss_for(eng):
    s = eng.S.get("SessionInfo") or {}
    key = ((s.get("Meeting") or {}).get("Circuit") or {}).get("Key")
    year = (s.get("StartDate") or "2026")[:4]
    if not key:
        return {}
    tr = track(key, year) or {}
    pl = tr.get("pitLoss") or {}
    out = {}
    for k in ("normal", "sc", "vsc"):
        try:
            out[k] = float(pl.get(k))
        except (TypeError, ValueError):
            pass
    return out


# ---------------------------------------------------------------- live
LIVE = ST.Engine(live=True)
LIVE_LOCK = threading.Lock()
REC = Recorder()


_primed = set()


def _prime(snap):
    """On (re)connect, rebuild history for this session from its own recording, so restarts lose nothing."""
    slug = session_slug(snap.get("SessionInfo"))
    if slug in _primed:
        return
    _primed.add(slug)
    path = os.path.join(REC_DIR, slug + ".jsonl")
    if not os.path.exists(path):
        return
    n = 0
    with open(path, encoding="utf-8") as f:
        for line in f:
            try:
                _, topic, data, ts = json.loads(line)
            except Exception:
                continue
            if topic == "_snapshot":
                LIVE.ingest_snapshot(data)
            else:
                LIVE.ingest(topic, data, ts)
            n += 1
    print(f"[pitwall] rebuilt live state from {n} recorded messages", flush=True)


def _on_snapshot(snap):
    with LIVE_LOCK:
        _prime(snap)
    REC.snapshot(snap)
    with LIVE_LOCK:
        LIVE.ingest_snapshot(snap)
        LIVE.pitloss = pitloss_for(LIVE)


def _on_feed(topic, data, ts):
    REC.feed(topic, data, ts)
    with LIVE_LOCK:
        LIVE.ingest(topic, data, ts)
        if topic == "SessionInfo":
            LIVE.pitloss = pitloss_for(LIVE)


CLIENT = SignalRClient(_on_snapshot, _on_feed)


# ---------------------------------------------------------------- replay
class Replay:
    def __init__(self, slug):
        self.slug = slug
        self.path = os.path.join(REC_DIR, slug + ".jsonl")
        self.size = -1
        self.lock = threading.Lock()
        self.load()

    def load(self):
        msgs = []
        last = 0.0
        with open(self.path, encoding="utf-8") as f:
            for line in f:
                try:
                    recv, topic, data, ts = json.loads(line)
                except Exception:
                    continue
                t = ST.parse_ts(ts) if topic != "_snapshot" else ST.parse_ts((data.get("Heartbeat") or {}).get("Utc") or recv)
                t = max(t, last) if last else t
                last = t
                msgs.append((t, topic, data))
        self.msgs = msgs
        self.size = os.path.getsize(self.path)
        self.t0 = msgs[0][0] if msgs else 0
        self.t1 = msgs[-1][0] if msgs else 0
        self.markers = self._markers()
        self.eng, self.i = None, 0

    def _markers(self):
        out = []
        for t, topic, data in self.msgs:
            if topic in ("SessionData", "_snapshot"):
                sd = data if topic == "SessionData" else (data.get("SessionData") or {})
                for _, e in ST._items(sd.get("StatusSeries")):
                    if isinstance(e, dict) and e.get("SessionStatus") in ("Started", "Finished", "Aborted"):
                        out.append({"t": round(ST.parse_ts(e.get("Utc")) - self.t0, 1), "label": e["SessionStatus"]})
                for _, e in ST._items(sd.get("Series")):
                    if isinstance(e, dict) and e.get("QualifyingPart"):
                        out.append({"t": round(ST.parse_ts(e.get("Utc")) - self.t0, 1), "label": f"Q{e['QualifyingPart']}"})
        seen, uniq = set(), []
        for m in sorted(out, key=lambda m: m["t"]):
            k = (m["label"], round(m["t"]))
            if k not in seen and m["t"] >= 0:
                seen.add(k)
                uniq.append(m)
        return uniq

    def state(self, off):
        with self.lock:
            if os.path.getsize(self.path) != self.size and off >= (self.t1 - self.t0) - 5:
                self.load()
            T = self.t0 + max(0.0, off)
            if self.eng is None or T < self.eng.t - 0.001 or (self.i and T < self.msgs[self.i - 1][0]):
                self.eng, self.i = ST.Engine(), 0
            eng = self.eng
            while self.i < len(self.msgs) and self.msgs[self.i][0] <= T:
                t, topic, data = self.msgs[self.i]
                if topic == "_snapshot":
                    eng.ingest_snapshot(data)
                else:
                    eng.ingest(topic, data, t)
                self.i += 1
            if not getattr(eng, "pitloss", None):
                eng.pitloss = pitloss_for(eng)
            v = eng.view(T)
            v["replay"] = {"slug": self.slug, "t": round(T - self.t0, 2), "duration": round(self.t1 - self.t0, 1),
                           "markers": self.markers, "start_utc": ST.iso(self.t0)}
            return v


_replays = {}


def replay(slug):
    slug = os.path.basename(slug)
    if slug not in _replays:
        _replays[slug] = Replay(slug)
    return _replays[slug]


def recordings():
    out = []
    for fn in sorted(os.listdir(REC_DIR)):
        if not fn.endswith(".jsonl"):
            continue
        p = os.path.join(REC_DIR, fn)
        meta_p = p[:-6] + ".meta.json"
        meta = {}
        if os.path.exists(meta_p):
            with open(meta_p) as f:
                meta = json.load(f)
        else:
            with open(p, encoding="utf-8") as f:
                head = f.readline()
            try:
                _, topic, data, _ = json.loads(head)
                si = data.get("SessionInfo") if topic == "_snapshot" else (data if topic == "SessionInfo" else {})
                meta = {"name": f"{(si.get('Meeting') or {}).get('Name', '')} · {si.get('Name', '')}",
                        "type": si.get("Type"), "start": si.get("StartDate")}
                with open(meta_p, "w") as f:
                    json.dump(meta, f)
            except Exception:
                meta = {"name": fn[:-6]}
        meta.update({"slug": fn[:-6], "mb": round(os.path.getsize(p) / 1e6, 1)})
        out.append(meta)
    out.sort(key=lambda m: m.get("start") or "", reverse=True)
    return out


# ---------------------------------------------------------------- OpenF1 import
IMPORTS = {}


def start_import(session_key):
    import openf1_import as OI
    if IMPORTS.get(session_key, {}).get("state") == "running":
        return IMPORTS[session_key]
    st = {"state": "running", "msg": "starting", "slug": None}
    IMPORTS[session_key] = st

    def run():
        try:
            st["slug"] = OI.import_session(session_key, progress=lambda m: st.__setitem__("msg", m))
            st["state"] = "done"
            st["msg"] = "ready"
        except Exception as e:
            st["state"] = "error"
            st["msg"] = str(e)[:300]
    threading.Thread(target=run, daemon=True).start()
    return st


# ---------------------------------------------------------------- http
class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send(self, code, body, ctype="application/json"):
        if not isinstance(body, (bytes, bytearray)):
            body = json.dumps(body, separators=(",", ":"), default=str).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        u = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(u.query).items()}
        try:
            if u.path in ("/", "/index.html"):
                with open(os.path.join(ROOT, "index.html"), "rb") as f:
                    return self._send(200, f.read(), "text/html; charset=utf-8")
            if u.path == "/api/state":
                src = q.get("src", "live")
                if src == "live":
                    with LIVE_LOCK:
                        lag = min(8.0, time.time() - CLIENT.last_msg) if CLIENT.connected and CLIENT.last_msg else 0.0
                        v = LIVE.view(LIVE.t + max(0.0, lag))
                    v["conn"] = {"connected": CLIENT.connected, "error": CLIENT.error,
                                 "age": round(time.time() - CLIENT.last_msg, 1) if CLIENT.last_msg else None}
                    return self._send(200, v)
                off = float(q.get("t", 0) or 0)
                return self._send(200, replay(src).state(off))
            if u.path == "/api/sessions":
                with LIVE_LOCK:
                    si = LIVE.S.get("SessionInfo") or {}
                return self._send(200, {"live": {"connected": CLIENT.connected, "name": f"{(si.get('Meeting') or {}).get('Name', '')} · {si.get('Name', '')}",
                                                 "status": si.get("SessionStatus"), "type": si.get("Type")},
                                        "recordings": recordings()})
            if u.path == "/api/track":
                return self._send(200, track(q.get("key"), q.get("year", "2026")) or {})
            if u.path == "/api/openf1/sessions":
                import openf1_import as OI
                return self._send(200, OI.list_sessions(int(q.get("year", 2026))))
            if u.path == "/api/import":
                sk = q.get("session_key")
                if not sk:
                    return self._send(200, IMPORTS)
                return self._send(200, start_import(sk))
            return self._send(404, {"error": "not found"})
        except Exception as e:
            import traceback
            traceback.print_exc()
            return self._send(500, {"error": str(e)})


def lan_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return None


def main():
    try:
        srv = ThreadingHTTPServer((HOST, PORT), H)
    except OSError as e:
        if e.errno in (48, 98):
            print(f"PITWALL is already running on port {PORT}: open http://localhost:{PORT}  (or PORT=8329 python3 serve.py)")
            sys.exit(0)
        raise
    if os.environ.get("NO_LIVE") != "1":
        threading.Thread(target=CLIENT.run_forever, daemon=True).start()
    ip = lan_ip()
    print(f"PITWALL on http://localhost:{PORT}" + (f"  (phone: http://{ip}:{PORT})" if ip and HOST == "0.0.0.0" else ""), flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()

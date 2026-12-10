"""F1 live timing client (SignalR Core over HTTP long-polling, stdlib only).

Anonymous access gives timing, tyres, race control, weather, etc.  The GPS feeds
(Position.z / CarData.z) need an F1 TV subscription token: set F1TV_TOKEN to try.

    python3 livetiming.py record     # standalone recorder -> data/rec/<session>.jsonl
"""
import http.cookiejar
import json
import os
import re
import threading
import time
import urllib.request
from datetime import datetime, timezone

BASE = "https://livetiming.formula1.com/signalrcore"
TOPICS = ["Heartbeat", "SessionInfo", "SessionData", "DriverList", "TimingData", "TimingAppData", "TimingStats",
          "TrackStatus", "LapCount", "RaceControlMessages", "WeatherData", "ExtrapolatedClock", "TopThree",
          "TeamRadio", "PitLaneTimeCollection", "ChampionshipPrediction", "LapSeries", "PitStopSeries",
          "Position.z", "CarData.z"]
ROOT = os.path.dirname(os.path.abspath(__file__))
REC_DIR = os.path.join(ROOT, "data", "rec")
RS = "\x1e"


def utcnow():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


class SignalRClient:
    """Calls on_snapshot(dict) once per (re)connect and on_feed(topic, data, ts) for every delta."""

    def __init__(self, on_snapshot, on_feed, log=print):
        self.on_snapshot, self.on_feed, self.log = on_snapshot, on_feed, log
        self.token = os.environ.get("F1TV_TOKEN", "").strip()
        self.connected = False
        self.last_msg = 0.0
        self.error = None
        self._stop = threading.Event()

    def _opener(self):
        cj = http.cookiejar.CookieJar()
        return urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))

    def _req(self, op, url, data=None, method=None, timeout=60):
        h = {"User-Agent": "BestHTTP", "Accept-Encoding": "identity"}
        if self.token:
            h["Authorization"] = "Bearer " + self.token
        r = urllib.request.Request(url, data=data, headers=h, method=method)
        box = {}

        def run():
            try:
                with op.open(r, timeout=timeout) as resp:
                    box["out"] = (resp.status, resp.read().decode("utf-8", "replace"))
            except Exception as e:
                box["err"] = e
        # hard wall-clock deadline: socket timeouts miss stalled TLS/DNS and sockets that die across a Mac sleep
        th = threading.Thread(target=run, daemon=True)
        th.start()
        th.join(timeout + 10)
        if th.is_alive():
            raise TimeoutError(f"request stalled > {timeout + 10}s")
        if "err" in box:
            raise box["err"]
        return box["out"]

    def stop(self):
        self._stop.set()

    def run_forever(self):
        backoff = 2
        while not self._stop.is_set():
            try:
                self._session()
                backoff = 2
            except Exception as e:  # reconnect on anything
                self.error = str(e)[:200]
                self.log(f"[livetiming] {self.error}; reconnecting in {backoff}s")
            self.connected = False
            self._stop.wait(backoff)
            backoff = min(backoff * 2, 30)

    def _session(self):
        op = self._opener()
        _, body = self._req(op, BASE + "/negotiate?negotiateVersion=1", data=b"", method="POST", timeout=20)
        tok = json.loads(body)["connectionToken"]
        url = BASE + "?id=" + tok
        self._req(op, url, timeout=20)  # first poll: connection established
        self._req(op, url, data=b'{"protocol":"json","version":1}' + RS.encode(), method="POST", timeout=20)
        sub = {"type": 1, "target": "Subscribe", "arguments": [TOPICS], "invocationId": "0"}
        self._req(op, url, data=(json.dumps(sub) + RS).encode(), method="POST", timeout=20)
        self.connected, self.error = True, None
        self.log("[livetiming] connected")

        def pinger():
            while self.connected and not self._stop.is_set():
                time.sleep(10)
                try:
                    self._req(op, url, data=b'{"type":6}' + RS.encode(), method="POST", timeout=15)
                except Exception:
                    return
        threading.Thread(target=pinger, daemon=True).start()

        self.last_msg = time.time()
        while not self._stop.is_set():
            st, body = self._req(op, url, timeout=120)
            if time.time() - self.last_msg > 150:  # server pings every ~15 s; silence this long = dead link
                raise RuntimeError("feed silent for 150s")
            if st == 204:
                raise RuntimeError("server closed connection")
            for raw in body.split(RS):
                if not raw.strip():
                    continue
                m = json.loads(raw)
                t = m.get("type")
                self.last_msg = time.time()
                if t == 3 and isinstance(m.get("result"), dict):
                    self.on_snapshot(m["result"])
                elif t == 1 and m.get("target") == "feed":
                    a = m.get("arguments") or []
                    if len(a) >= 2:
                        self.on_feed(a[0], a[1], a[2] if len(a) > 2 else utcnow())
                elif t == 7:
                    raise RuntimeError("server sent close: " + str(m.get("error")))


def session_slug(info):
    p = (info or {}).get("Path") or ""
    s = re.sub(r"[^A-Za-z0-9]+", "_", p).strip("_")
    return s or "unknown_session"


class Recorder:
    """Appends every message to data/rec/<session>.jsonl as [recv_utc, topic, data, feed_ts]."""

    def __init__(self):
        os.makedirs(REC_DIR, exist_ok=True)
        self.fh, self.slug = None, None
        self.last_topic = None
        self.lock = threading.Lock()

    def _open(self, info):
        slug = session_slug(info)
        if slug != self.slug:
            if self.fh:
                self.fh.close()
            self.slug = slug
            self.fh = open(os.path.join(REC_DIR, slug + ".jsonl"), "a", encoding="utf-8")

    def snapshot(self, snap):
        with self.lock:
            self._open(snap.get("SessionInfo"))
            if self.last_topic == "_snapshot":
                return  # idle reconnect: nothing happened since the last snapshot
            self.last_topic = "_snapshot"
            self.fh.write(json.dumps([utcnow(), "_snapshot", snap, utcnow()], separators=(",", ":")) + "\n")
            self.fh.flush()

    def feed(self, topic, data, ts, info=None):
        with self.lock:
            if topic == "SessionInfo":
                self._open(data)
            if not self.fh:
                return
            if topic != "Heartbeat":
                self.last_topic = topic
            self.fh.write(json.dumps([utcnow(), topic, data, ts], separators=(",", ":")) + "\n")
            self.fh.flush()


if __name__ == "__main__":
    import sys
    if sys.argv[1:] == ["record"]:
        rec = Recorder()
        c = SignalRClient(rec.snapshot, lambda t, d, ts: rec.feed(t, d, ts))
        c.run_forever()

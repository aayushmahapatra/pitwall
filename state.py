"""PITWALL engine: merges F1 live-timing topics and derives everything the dashboard shows.

Fed by the live SignalR client, by recorded .jsonl files (replay) or by the OpenF1 importer.
All derived timelines use the feed timestamps, so a replay gives the same answers as live.
"""
import base64
import json
import math
import os
import re
import zlib
from datetime import datetime, timezone
from statistics import median

ROOT = os.path.dirname(os.path.abspath(__file__))
CALIB_DIR = os.path.join(ROOT, "data", "calib")
SEG_PIT = 2064
SEG_PURPLE, SEG_GREEN, SEG_YELLOW = 2051, 2049, 2048
TRACK_STATUS = {"1": "GREEN", "2": "YELLOW", "3": "?", "4": "SAFETY CAR", "5": "RED FLAG", "6": "VSC", "7": "VSC ENDING"}

_TS = re.compile(r"(\d{4})-(\d\d)-(\d\d)T(\d\d):(\d\d):(\d\d)(?:\.(\d+))?")


def parse_ts(s):
    if isinstance(s, (int, float)):
        return float(s)
    m = _TS.match(s or "")
    if not m:
        return 0.0
    y, mo, d, h, mi, se = (int(m.group(i)) for i in range(1, 7))
    frac = float("0." + m.group(7)) if m.group(7) else 0.0
    return datetime(y, mo, d, h, mi, se, tzinfo=timezone.utc).timestamp() + frac


def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def secs(v):
    """'1:12.345' / '72.345' -> 72.345"""
    if v is None:
        return None
    v = str(v).strip()
    if not v:
        return None
    try:
        if ":" in v:
            m, s = v.split(":", 1)
            return int(m) * 60 + float(s)
        return float(v)
    except ValueError:
        return None


def gap_parse(v):
    """returns (seconds or None, laps_down)"""
    v = (v or "").strip() if isinstance(v, str) else ""
    if not v:
        return None, 0
    if v.upper().startswith(("LAP", "LEADER")):
        return 0.0, 0
    m = re.match(r"\+?(\d+)\s*L", v.upper())
    if m:
        return None, int(m.group(1))
    try:
        return float(v.lstrip("+")), 0
    except ValueError:
        return None, 0


def fmt_lap(s):
    if s is None:
        return ""
    m = int(s // 60)
    return f"{m}:{s - 60 * m:06.3f}" if m else f"{s:.3f}"


def _items(x):
    if isinstance(x, list):
        return list(enumerate(x))
    if isinstance(x, dict):
        return [(int(k), v) for k, v in x.items() if str(k).isdigit()]
    return []


def merge(base, delta):
    if isinstance(delta, dict) and isinstance(base, dict):
        for k in delta.get("_deleted", []) if isinstance(delta.get("_deleted"), list) else []:
            base.pop(str(k), None)
        for k, v in delta.items():
            if k == "_deleted":
                continue
            base[k] = merge(base.get(k), v)
        return base
    if isinstance(delta, dict) and isinstance(base, list):
        for k, v in delta.items():
            if not str(k).isdigit():
                continue
            i = int(k)
            while len(base) <= i:
                base.append({})
            base[i] = merge(base[i], v)
        return base
    if isinstance(delta, dict):
        return merge({}, delta)
    if isinstance(delta, list):
        return [merge(None, v) if isinstance(v, (dict, list)) else v for v in delta]
    return delta


def inflate(z):
    try:
        return json.loads(zlib.decompress(base64.b64decode(z), -zlib.MAX_WBITS))
    except Exception:
        return None


def lin_slope(xs, ys):
    n = len(xs)
    if n < 3:
        return None
    mx, my = sum(xs) / n, sum(ys) / n
    den = sum((x - mx) ** 2 for x in xs)
    return sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / den if den else None


class Engine:
    def __init__(self, live=False):
        self.live = live
        self.reset()

    # ------------------------------------------------------------ ingest
    def reset(self):
        self.S = {}
        self.t = 0.0
        self.session_key = None
        self.counts = None           # segments per sector
        self.seg = {}                # num -> {g, t, rate, st}
        self.trace = {}              # num -> {g: t} this lap
        self.lap_t0 = {}             # num -> line-crossing time that began this lap
        self.lap_has_pit = {}
        self.best_trace = {}         # num -> (lap seconds, [cum time at end of each segment])
        self.calib = {}              # boundary g -> [fractions]
        self.calib_saved = 0
        self.B = None
        self.laps = {}               # num -> [{lap, t, lt, pos, gap, int, cmp, age, pit_in, pit_out, sc}]
        self.pits = []
        self.events = []
        self.ts_hist = []
        self.gps, self.gps_prev = {}, {}
        self.car = {}
        self.kind = {}               # num -> out/lap/push/cool/in
        self.qlaps = []              # (t, part, num, laptime, kind)
        self.pit_in_t = {}
        self.pit_out_flag = {}
        self.fastest = None
        self.grid = {}

    def ingest_snapshot(self, snap):
        info = snap.get("SessionInfo") or {}
        if info.get("Key") and info.get("Key") != self.session_key:
            self.reset()
            self.session_key = info.get("Key")
        for k, v in snap.items():
            if k in ("Position.z", "CarData.z"):
                if isinstance(v, str):
                    self._zfeed(k, v)
                continue
            self.S[k] = merge(self.S.get(k) if isinstance(self.S.get(k), dict) else {}, v) if isinstance(v, dict) else v
        hb = (snap.get("Heartbeat") or {}).get("Utc")
        if hb:
            self.t = max(self.t, parse_ts(hb))
        self._seed_segments()
        ts = self.S.get("TrackStatus") or {}
        if ts.get("Status") and not self.ts_hist:
            self.ts_hist.append((self.t, ts.get("Status")))
        self._load_calib()

    def ingest(self, topic, data, ts):
        t = parse_ts(ts)
        if t <= 0:
            t = self.t
        self.t = max(self.t, t)
        if topic in ("Position.z", "CarData.z"):
            if isinstance(data, str):
                self._zfeed(topic, data)
            return
        if topic == "Position":
            self._pos(data)
            return
        if topic == "SessionInfo" and isinstance(data, dict) and data.get("Key") and data["Key"] != self.session_key:
            if self.session_key is not None:
                self.reset()
            self.session_key = data["Key"]
        if topic == "TimingData" and isinstance(data, dict):
            self._timing_pre(data, t)
        if topic == "TimingAppData" and isinstance(data, dict):
            for num, ld in (data.get("Lines") or {}).items():
                if isinstance(ld, dict) and ld.get("GridPos"):
                    self.grid[num] = int(ld["GridPos"]) if str(ld["GridPos"]).isdigit() else None
        old = self.S.get(topic)
        if isinstance(data, dict):
            self.S[topic] = merge(old if isinstance(old, (dict, list)) else {}, data)
        else:
            self.S[topic] = data
        if topic == "TimingData" and isinstance(data, dict):
            self._timing_post(data, t)
        elif topic == "TrackStatus":
            code = (self.S.get("TrackStatus") or {}).get("Status")
            if code and (not self.ts_hist or self.ts_hist[-1][1] != code):
                self.ts_hist.append((t, code))
                if code in ("4", "5", "6"):
                    self.events.append({"t": t, "k": "flag", "txt": TRACK_STATUS.get(code, code)})
        elif topic == "RaceControlMessages" and isinstance(data, dict):
            msgs = data.get("Messages")
            for _, m in _items(msgs) if isinstance(msgs, (dict, list)) else []:
                if isinstance(m, dict) and re.search(r"PENALTY|INVESTIGATION|DELETED|DISQUALIFIED", m.get("Message", "")):
                    self.events.append({"t": t, "k": "steward", "txt": m.get("Message", "")})
        elif topic == "PitLaneTimeCollection" and isinstance(data, dict):
            for num, p in (data.get("PitTimes") or {}).items():
                if isinstance(p, dict) and p.get("Duration"):
                    for ps in reversed(self.pits):
                        if ps["num"] == num:
                            ps["lane"] = secs(p.get("Duration"))
                            break

    def _zfeed(self, topic, z):
        d = inflate(z)
        if not d:
            return
        if topic == "Position.z":
            self._pos(d)
        else:
            for e in d.get("Entries") or []:
                for num, c in (e.get("Cars") or {}).items():
                    ch = c.get("Channels") or {}
                    self.car[num] = {"rpm": ch.get("0"), "kph": ch.get("2"), "gear": ch.get("3"),
                                     "thr": ch.get("4"), "brk": ch.get("5")}

    def _pos(self, d):
        for e in d.get("Position") or []:
            t = parse_ts(e.get("Timestamp"))
            for num, p in (e.get("Entries") or {}).items():
                if not isinstance(p, dict) or p.get("X") is None:
                    continue
                if num in self.gps:
                    self.gps_prev[num] = self.gps[num]
                self.gps[num] = (t, p["X"], p["Y"], p.get("Status", "OnTrack"))

    # ------------------------------------------------------------ segments
    def _segcounts(self):
        if self.counts:
            return self.counts
        for ld in ((self.S.get("TimingData") or {}).get("Lines") or {}).values():
            secs_ = ld.get("Sectors") if isinstance(ld, dict) else None
            if isinstance(secs_, list) and len(secs_) == 3:
                c = [len(s.get("Segments") or []) if isinstance(s, dict) else 0 for s in secs_]
                if all(c):
                    self.counts = c
                    return c
        return None

    def bounds(self):
        """time-fraction of the lap at the start of each segment g (len N+1)."""
        c = self._segcounts() or [7, 8, 7]
        N = sum(c)
        if self.B and len(self.B) == N + 1:
            return self.B
        fr = self._sector_fracs()
        B, acc = [], 0.0
        for si, n in enumerate(c):
            for k in range(n):
                B.append(acc + fr[si] * k / n)
            acc += fr[si]
        B.append(1.0)
        if len(self.calib) >= N - 1 and all(len(self.calib.get(g, [])) >= 3 for g in range(1, N)):
            B = [0.0] + [median(self.calib[g]) for g in range(1, N)] + [1.0]
            for i in range(1, len(B)):
                B[i] = max(B[i], B[i - 1] + 0.002)
            self.B = B
        return B

    def _sector_fracs(self):
        best = [None, None, None]
        for ld in ((self.S.get("TimingStats") or {}).get("Lines") or {}).values():
            for i, s in _items(ld.get("BestSectors") if isinstance(ld, dict) else None):
                v = secs(s.get("Value")) if isinstance(s, dict) else None
                if v and i < 3 and (best[i] is None or v < best[i]):
                    best[i] = v
        if all(best):
            tot = sum(best)
            return [b / tot for b in best]
        return [1 / 3] * 3

    def _calib_path(self):
        ck = (((self.S.get("SessionInfo") or {}).get("Meeting") or {}).get("Circuit") or {}).get("Key")
        return os.path.join(CALIB_DIR, f"{ck}.json") if ck else None

    def _load_calib(self):
        p = self._calib_path()
        if p and os.path.exists(p) and not self.calib:
            try:
                with open(p) as f:
                    self.calib = {int(k): v for k, v in json.load(f).items()}
            except Exception:
                pass

    def _save_calib(self):
        p = self._calib_path()
        if not self.live or not p or self.t - self.calib_saved < 60:
            return
        self.calib_saved = self.t
        os.makedirs(CALIB_DIR, exist_ok=True)
        try:
            with open(p, "w") as f:
                json.dump({g: v[-60:] for g, v in self.calib.items()}, f)
        except Exception:
            pass

    def _seed_segments(self):
        c = self._segcounts()
        if not c:
            return
        off = [0, c[0], c[0] + c[1]]
        for num, ld in ((self.S.get("TimingData") or {}).get("Lines") or {}).items():
            if num in self.seg or not isinstance(ld, dict):
                continue
            secs_ = ld.get("Sectors") or []
            sts = []
            for si, sd in _items(secs_):
                for k, sg in _items(sd.get("Segments") if isinstance(sd, dict) else None):
                    sts.append((off[si] + k, sg.get("Status", 0) if isinstance(sg, dict) else 0))
            sts.sort()
            g = -1
            for gi, st in sts:
                if st:
                    g = gi
                else:
                    break
            if g >= 0 and not ld.get("InPit"):
                self.seg[num] = {"g": g, "t": self.t, "rate": None, "st": sts[g][1] if g < len(sts) else 0, "seed": True}

    def ref_lap(self, num=None):
        if num:
            lts = [l["lt"] for l in self.laps.get(num, [])[-6:] if l.get("lt") and not l.get("pit_in") and not l.get("pit_out")]
            if lts:
                return median(lts[-3:])
        allb = [l["lt"] for ls in self.laps.values() for l in ls if l.get("lt")]
        if allb:
            return min(allb) * 1.04
        return 85.0

    def _seg_event(self, num, g, st, t):
        c = self._segcounts()
        if not c:
            return
        N = sum(c)
        s = self.seg.get(num)
        if s and g == s["g"]:
            return
        new_lap = False
        if s and g < s["g"]:
            if s["g"] - g < N / 2 and not s.get("seed"):
                return  # stale / out-of-order
            new_lap = True
        B = self.bounds()
        rate = None
        if s and not new_lap and g == s["g"] + 1 and not s.get("seed"):
            dt = t - s["t"]
            if 0.4 < dt < 90:
                rate = (B[g + 1] - B[g]) / dt
        elif s and new_lap and g == 0 and s["g"] == N - 1 and not s.get("seed"):
            dt = t - s["t"]
            if 0.4 < dt < 90:
                rate = (B[1] - B[0]) / dt
        ref = self.ref_lap(num)
        if rate:
            rate = max(0.25 / ref, min(1.6 / ref, rate))
        self.seg[num] = {"g": g, "t": t, "rate": rate, "st": st}
        tr = self.trace.setdefault(num, {})
        if new_lap and g != 0:
            self.trace[num] = tr = {}
        tr[g] = t
        if st == SEG_PIT:
            self.lap_has_pit[num] = True
        if g == N - 1:
            self._line_cross(num, t, N)

    def _line_cross(self, num, t, N):
        t0 = self.lap_t0.get(num)
        tr = self.trace.get(num, {})
        if t0 and len(tr) >= N - 1 and not self.lap_has_pit.get(num):
            L = t - t0
            ref = self.ref_lap(num)
            if 0.85 * ref < L < 1.12 * ref:
                for g in range(1, N):
                    if (g - 1) in tr:
                        f = (tr[g - 1] - t0) / L
                        if 0 < f < 1:
                            self.calib.setdefault(g, []).append(f)
                            if len(self.calib[g]) > 80:
                                self.calib[g] = self.calib[g][-80:]
                self.B = None
                self._save_calib()
            if len(tr) >= N - 1:
                cum = [tr.get(g, 0) - t0 for g in range(N)]
                bt = self.best_trace.get(num)
                if (not bt or L < bt[0]) and L > 0:
                    self.best_trace[num] = (L, cum)
        self.lap_t0[num] = t
        self.trace[num] = {}
        self.lap_has_pit[num] = False
        k = self.kind.get(num)
        self.kind[num] = "lap" if k in ("out", "push", "lap") else ("lap" if k is None else "lap")

    # ------------------------------------------------------------ timing hooks
    def _timing_pre(self, d, t):
        lines = d.get("Lines") or {}
        old_lines = (self.S.get("TimingData") or {}).get("Lines") or {}
        self._pre_old = {}
        c = self._segcounts()
        for num, ld in lines.items():
            if not isinstance(ld, dict):
                continue
            old = old_lines.get(num) or {}
            self._pre_old[num] = {"laps": old.get("NumberOfLaps"), "pos": old.get("Position"),
                                  "inpit": old.get("InPit"), "pitout": old.get("PitOut"),
                                  "best": secs((old.get("BestLapTime") or {}).get("Value"))}
            if c and ld.get("Sectors") is not None:
                off = [0, c[0], c[0] + c[1]]
                evs = []
                for si, sd in _items(ld["Sectors"]):
                    if not isinstance(sd, dict) or si > 2:
                        continue
                    for k, sg in _items(sd.get("Segments")):
                        st = sg.get("Status", 0) if isinstance(sg, dict) else 0
                        if st and k < c[si]:
                            evs.append((off[si] + k, st))
                if evs:
                    s = self.seg.get(num)
                    cur = s["g"] if s else -1
                    N = sum(c)
                    # a delta can carry segments after a lap wrap: order them relative to the current one
                    evs.sort(key=lambda e: (e[0] - cur - 1) % N)
                    for g, st in evs:
                        self._seg_event(num, g, st, t)

    def _timing_post(self, d, t):
        lines = d.get("Lines") or {}
        cur = (self.S.get("TimingData") or {}).get("Lines") or {}
        app = (self.S.get("TimingAppData") or {}).get("Lines") or {}
        part = (self.S.get("TimingData") or {}).get("SessionPart")
        status = (self.S.get("TrackStatus") or {}).get("Status", "1")
        dl = self.S.get("DriverList") or {}
        for num, ld in lines.items():
            if not isinstance(ld, dict):
                continue
            L = cur.get(num) or {}
            old = getattr(self, "_pre_old", {}).get(num, {})
            # pits
            if "InPit" in ld:
                if ld["InPit"] and not old.get("inpit"):
                    self.pit_in_t[num] = t
                    self.kind[num] = "in"
                    for l in self.laps.get(num, [])[-1:]:
                        if t - l["t"] < 40:
                            l["pit_in"] = True
                elif not ld["InPit"] and old.get("inpit"):
                    tin = self.pit_in_t.pop(num, None)
                    lap = L.get("NumberOfLaps")
                    if self._is_race() and tin is not None:
                        self.pits.append({"num": num, "lap": lap, "t_in": tin, "t_out": t, "lane": round(t - tin, 1),
                                          "tla": (dl.get(num) or {}).get("Tla", num)})
                        self.events.append({"t": t, "k": "pit", "num": num,
                                            "txt": f"{(dl.get(num) or {}).get('Tla', num)} pits (lap {lap}, lane {t - tin:.1f}s)"})
                    self.kind[num] = "out"
                    self.pit_out_flag[num] = True
            if ld.get("PitOut"):
                self.kind[num] = "out"
                self.pit_out_flag[num] = True
            # retirements
            if ld.get("Retired") and self._is_race():
                self.events.append({"t": t, "k": "out", "num": num, "txt": f"{(dl.get(num) or {}).get('Tla', num)} retires"})
            # lap completed
            if "NumberOfLaps" in ld and ld["NumberOfLaps"] != old.get("laps"):
                n = ld["NumberOfLaps"]
                lt = secs((L.get("LastLapTime") or {}).get("Value"))
                stints = (app.get(num) or {}).get("Stints") or []
                st = stints[-1] if stints and isinstance(stints[-1], dict) else {}
                gs, ld_ = gap_parse(L.get("GapToLeader"))
                iv, _ = gap_parse((L.get("IntervalToPositionAhead") or {}).get("Value"))
                row = {"lap": n, "t": t, "lt": lt, "pos": int(L["Position"]) if str(L.get("Position", "")).isdigit() else None,
                       "gap": gs, "down": ld_, "int": iv, "cmp": st.get("Compound"), "age": st.get("TotalLaps"),
                       "pit_out": bool(self.pit_out_flag.pop(num, False)), "pit_in": bool(L.get("InPit")),
                       "sc": status in ("4", "6", "7", "5"),
                       "s": [secs(s.get("Value")) if isinstance(s, dict) else None for s in (L.get("Sectors") or [])[:3]]}
                self.laps.setdefault(num, []).append(row)
                if lt and self._is_race() and (self.fastest is None or lt < self.fastest[1]) and n > 1:
                    self.fastest = (num, lt, n)
                    self.events.append({"t": t, "k": "fl", "num": num,
                                        "txt": f"Fastest lap {(dl.get(num) or {}).get('Tla', num)} {fmt_lap(lt)} (lap {n})"})
                if lt and not self._is_race():
                    self.qlaps.append((t, part, num, lt, self.kind.get(num)))
            elif "LastLapTime" in ld and secs((ld.get("LastLapTime") or {}).get("Value")):
                lt = secs(ld["LastLapTime"]["Value"])
                rows = self.laps.get(num) or []
                if rows and not rows[-1].get("lt") and t - rows[-1]["t"] < 6:
                    rows[-1]["lt"] = lt
                    if not self._is_race():
                        self.qlaps.append((t, part, num, lt, self.kind.get(num)))
            # gap / interval / position deltas that trail the line crossing belong to the lap just completed
            if "NumberOfLaps" not in ld and any(k in ld for k in ("GapToLeader", "IntervalToPositionAhead", "Position")):
                rows = self.laps.get(num) or []
                if rows and 0 <= t - rows[-1]["t"] < 3:
                    r = rows[-1]
                    if "GapToLeader" in ld:
                        r["gap"], r["down"] = gap_parse(L.get("GapToLeader"))
                    if "IntervalToPositionAhead" in ld:
                        r["int"] = gap_parse((L.get("IntervalToPositionAhead") or {}).get("Value"))[0]
                    if "Position" in ld and str(L.get("Position", "")).isdigit():
                        r["pos"] = int(L["Position"])
            # overtakes (race, on track only)
            if self._is_race() and "Position" in ld and old.get("pos") and ld["Position"] != old.get("pos"):
                try:
                    newp, oldp = int(ld["Position"]), int(old["pos"])
                except (TypeError, ValueError):
                    newp = oldp = 0
                if 0 < newp < oldp and not L.get("InPit") and not L.get("PitOut") and self._lap() > 1:
                    victim = None
                    for n2, L2 in cur.items():
                        if n2 != num and str(L2.get("Position")) == str(newp + 1):
                            victim = n2
                    V = cur.get(victim) or {}
                    if victim and not V.get("InPit") and not V.get("PitOut") and not V.get("Retired") and not self.pit_out_flag.get(victim):
                        self.events.append({"t": t, "k": "pass", "num": num,
                                            "txt": f"{(dl.get(num) or {}).get('Tla', num)} passes {(dl.get(victim) or {}).get('Tla', victim)} for P{newp}"})
        if len(self.events) > 400:
            self.events = self.events[-400:]

    # ------------------------------------------------------------ helpers
    def _info(self):
        return self.S.get("SessionInfo") or {}

    def _type(self):
        i = self._info()
        typ, name = i.get("Type", ""), i.get("Name", "")
        if typ == "Race":
            return "sprint" if "Sprint" in name else "race"
        if typ == "Qualifying":
            return "sprint_quali" if "Sprint" in name else "quali"
        return "practice" if typ else "unknown"

    def _is_race(self):
        return self._type() in ("race", "sprint")

    def _lap(self):
        lc = self.S.get("LapCount") or {}
        return lc.get("CurrentLap") or 0

    def _clock(self, now):
        c = self.S.get("ExtrapolatedClock") or {}
        rem = c.get("Remaining")
        if not rem:
            return None
        try:
            h, m, s = (int(x) for x in rem.split(":"))
        except ValueError:
            return None
        r = h * 3600 + m * 60 + s
        if c.get("Extrapolating"):
            r -= max(0, now - parse_ts(c.get("Utc")))
        return max(0, r)

    def _prog(self, num, now, L):
        s = self.seg.get(num)
        c = self._segcounts()
        if not s or not c:
            return None
        N = sum(c)
        B = self.bounds()
        g = s["g"]
        base = B[g + 1] if g + 1 < N else 1.0
        nxt = (g + 1) % N
        seglen = B[nxt + 1] - B[nxt]
        ref = self.ref_lap(num)
        rate = s["rate"] or 1.0 / ref
        if L.get("InPit") or L.get("Stopped") or L.get("Retired"):
            idle = now - s["t"]
            if L.get("Stopped") or L.get("Retired") or idle > 25:
                rate = 0.0
            else:
                rate = min(rate, 0.55 / ref)
        cap = base + seglen * 0.96
        return {"base": round(base, 5), "t0": s["t"], "rate": round(rate, 6), "cap": round(cap, 5),
                "pit": s["st"] == SEG_PIT}

    # ------------------------------------------------------------ view
    def view(self, now=None):
        now = now or self.t
        info = self._info()
        td = self.S.get("TimingData") or {}
        lines = td.get("Lines") or {}
        app = (self.S.get("TimingAppData") or {}).get("Lines") or {}
        stats = (self.S.get("TimingStats") or {}).get("Lines") or {}
        dl = self.S.get("DriverList") or {}
        typ = self._type()
        part = td.get("SessionPart")
        tsd = self.S.get("TrackStatus") or {}
        meeting = info.get("Meeting") or {}
        w = self.S.get("WeatherData") or {}
        lc = self.S.get("LapCount") or {}
        sd = self.S.get("SessionData") or {}
        status = info.get("SessionStatus")
        for e in reversed(_items(sd.get("StatusSeries")) if sd.get("StatusSeries") else []):
            if isinstance(e[1], dict) and e[1].get("SessionStatus"):
                status = e[1]["SessionStatus"]
                break
        drivers = []
        for num, L in lines.items():
            if not isinstance(L, dict):
                continue
            D = dl.get(num) or {}
            A = app.get(num) or {}
            T = stats.get(num) or {}
            stints = [s for s in (A.get("Stints") or []) if isinstance(s, dict)]
            tyre = None
            if stints:
                s = stints[-1]
                tot = s.get("TotalLaps") or 0
                tyre = {"c": s.get("Compound"), "new": str(s.get("New")).lower() == "true", "age": tot}
            st_out, lap0 = [], 1
            for s in stints:
                n = max(0, (s.get("TotalLaps") or 0) - (s.get("StartLaps") or 0))
                st_out.append({"c": s.get("Compound"), "new": str(s.get("New")).lower() == "true", "from": lap0, "laps": n,
                               "start_age": s.get("StartLaps") or 0})
                lap0 += n
            sectors = []
            for i, sc in enumerate((L.get("Sectors") or [])[:3]):
                if not isinstance(sc, dict):
                    sc = {}
                sectors.append({"v": sc.get("Value") or "", "prev": sc.get("PreviousValue") or "",
                                "pb": bool(sc.get("PersonalFastest")), "ob": bool(sc.get("OverallFastest")),
                                "segs": [sg.get("Status", 0) if isinstance(sg, dict) else 0 for sg in (sc.get("Segments") or [])]})
            gs, down = gap_parse(L.get("GapToLeader"))
            iv, idown = gap_parse((L.get("IntervalToPositionAhead") or {}).get("Value"))
            sp = L.get("Speeds") or {}
            best = L.get("BestLapTime") or {}
            last = L.get("LastLapTime") or {}
            pos = L.get("Position")
            row = {
                "num": num, "tla": D.get("Tla", num), "name": D.get("FullName", ""), "first": D.get("FirstName", ""),
                "last": D.get("LastName", ""), "team": D.get("TeamName", ""), "color": "#" + (D.get("TeamColour") or "888888"),
                "pos": int(pos) if str(pos or "").isdigit() else None, "line": L.get("Line"),
                "gap": L.get("GapToLeader") or "", "gap_s": gs, "down": down,
                "int": (L.get("IntervalToPositionAhead") or {}).get("Value") or "", "int_s": iv,
                "catching": bool((L.get("IntervalToPositionAhead") or {}).get("Catching")),
                "last_lap": {"v": last.get("Value") or "", "pb": bool(last.get("PersonalFastest")), "ob": bool(last.get("OverallFastest"))},
                "best": {"v": best.get("Value") or "", "lap": best.get("Lap"), "s": secs(best.get("Value"))},
                "sectors": sectors,
                "speeds": {k: (sp.get(k) or {}).get("Value") or "" for k in ("I1", "I2", "FL", "ST")},
                "tyre": tyre, "stints": st_out, "pits": L.get("NumberOfPitStops") or 0,
                "laps": L.get("NumberOfLaps") or 0,
                "in_pit": bool(L.get("InPit")), "pit_out": bool(L.get("PitOut")), "retired": bool(L.get("Retired")),
                "stopped": bool(L.get("Stopped")), "ko": bool(L.get("KnockedOut")), "cutoff": bool(L.get("Cutoff")),
                "grid": self.grid.get(num),
                "pb_sectors": [secs((s or {}).get("Value")) for s in (T.get("BestSectors") or [])[:3]] if T else [],
                "best_speed_st": ((T.get("BestSpeeds") or {}).get("ST") or {}).get("Value") if T else None,
                "kind": self.kind.get(num),
            }
            if part and L.get("BestLapTimes"):
                row["q_best"] = [secs((b or {}).get("Value")) if isinstance(b, dict) else None for b in L["BestLapTimes"]]
            pr = self._prog(num, now, L)
            if pr:
                row["prog"] = pr
            gp = self.gps.get(num)
            if gp and now - gp[0] < 10:
                row["xy"] = [gp[1], gp[2], gp[0]]
                pv = self.gps_prev.get(num)
                if pv:
                    row["xy_prev"] = [pv[1], pv[2], pv[0]]
            if num in self.car:
                row["car"] = self.car[num]
            drivers.append(row)
        drivers.sort(key=lambda r: (r["pos"] or 99, r.get("line") or 99))
        clock = self._clock(now)
        rcm = [m for _, m in _items((self.S.get("RaceControlMessages") or {}).get("Messages"))][-40:]
        out = {
            "now": now, "data_t": self.t, "live": self.live,
            "session": {
                "key": info.get("Key"), "type": typ, "name": info.get("Name", ""), "meeting": meeting.get("Name", ""),
                "official": meeting.get("OfficialName", ""), "circuit": (meeting.get("Circuit") or {}).get("ShortName", ""),
                "circuit_key": (meeting.get("Circuit") or {}).get("Key"), "country": (meeting.get("Country") or {}).get("Code", ""),
                "start": info.get("StartDate"), "gmt": info.get("GmtOffset"), "status": status,
                "year": (info.get("StartDate") or "")[:4],
                "part": part, "entries": td.get("NoEntries"), "clock": clock,
                "lap": lc.get("CurrentLap"), "total_laps": lc.get("TotalLaps"),
                "track": {"code": tsd.get("Status"), "label": TRACK_STATUS.get(tsd.get("Status"), tsd.get("Message", ""))},
                "weather": {k: w.get(k) for k in ("AirTemp", "TrackTemp", "Humidity", "Rainfall", "WindSpeed", "WindDirection")},
                "segcounts": self._segcounts(), "calibrated": bool(self.B),
                "sectors_at": self._sectors_at(),
            },
            "drivers": drivers,
            "rcm": rcm,
            "events": self.events[-60:],
            "gps": bool(self.gps),
        }
        if typ in ("race", "sprint"):
            out["race"] = self._race(drivers, now)
        else:
            out["quali"] = self._quali(drivers, now, part, td)
        return out

    def _sectors_at(self):
        c = self._segcounts() or [7, 8, 7]
        B = self.bounds()
        return [round(B[c[0]], 4), round(B[c[0] + c[1]], 4)]

    # ------------------------------------------------------------ race analytics
    def _race(self, drivers, now):
        status = (self.S.get("TrackStatus") or {}).get("Status", "1")
        pl = self._pitloss()
        loss = pl.get("normal", 22.0)
        if status == "4":
            loss = pl.get("sc", loss * 0.65)
        elif status in ("6", "7"):
            loss = pl.get("vsc", loss * 0.7)
        lapchart, gaps, ltimes = {}, {}, {}
        for num, rows in self.laps.items():
            lapchart[num] = [[r["lap"], r["pos"]] for r in rows if r.get("pos")]
            gaps[num] = [[r["lap"], r["gap"]] for r in rows if r.get("gap") is not None]
            ltimes[num] = [[r["lap"], r["lt"], 1 if (r.get("pit_in") or r.get("pit_out")) else (2 if r.get("sc") else 0)]
                           for r in rows if r.get("lt")]
        # pace & degradation
        pace = {}
        for num, rows in self.laps.items():
            clean = [r for r in rows if r.get("lt") and not r.get("pit_in") and not r.get("pit_out") and not r.get("sc") and r["lap"] > 1]
            if not clean:
                continue
            last5 = [r["lt"] for r in clean[-5:]]
            cmp_ = rows[-1].get("cmp")
            stint = [r for r in clean if r.get("cmp") == cmp_][-12:]
            deg = None
            if len(stint) >= 4:
                ys = [r["lt"] for r in stint]
                lo = median(ys)
                pts = [(r["lap"], r["lt"]) for r in stint if r["lt"] < lo * 1.03]
                if len(pts) >= 4:
                    deg = lin_slope([p[0] for p in pts], [p[1] for p in pts])
            pace[num] = {"p5": round(median(last5), 3), "deg": round(deg, 3) if deg is not None else None,
                         "n": len(clean)}
        # battles / catch projections / pit window
        order = [d for d in drivers if d["pos"] and not d["retired"]]
        battles, catch, window = [], [], []
        for i, d in enumerate(order):
            if i == 0:
                continue
            a = order[i - 1]
            iv = d.get("int_s")
            if iv is None or d["in_pit"] or a["in_pit"]:
                continue
            hist = [r.get("int") for r in self.laps.get(d["num"], [])[-4:] if r.get("int") is not None]
            trend = round(hist[-1] - hist[0], 2) if len(hist) >= 2 else None
            close_laps = 0
            for r in reversed(self.laps.get(d["num"], [])):
                if r.get("int") is not None and r["int"] < 1.0:
                    close_laps += 1
                else:
                    break
            if iv < 1.0:
                battles.append({"att": d["num"], "def": a["num"], "pos": a["pos"], "int": iv, "trend": trend, "laps": close_laps})
            pa, pd = pace.get(a["num"]), pace.get(d["num"])
            if pa and pd and iv < 15:
                delta = pa["p5"] - pd["p5"]
                if delta > 0.05:
                    catch.append({"num": d["num"], "target": a["num"], "int": iv, "per_lap": round(delta, 3),
                                  "laps": round(iv / delta, 1)})
        # pit rejoin projection
        lead_gap = [(d["num"], d["gap_s"]) for d in order if d.get("gap_s") is not None]
        for d in order:
            if d.get("gap_s") is None or d["in_pit"]:
                continue
            after = d["gap_s"] + loss
            ahead = [n for n, g in lead_gap if n != d["num"] and g <= after]
            proj = len(ahead) + 1
            behind_car = None
            in_front = None
            for n, g in lead_gap:
                if n == d["num"]:
                    continue
                if g <= after and (in_front is None or g > in_front[1]):
                    in_front = (n, g)
                if g > after and (behind_car is None or g < behind_car[1]):
                    behind_car = (n, g)
            window.append({"num": d["num"], "pos": d["pos"], "proj": proj, "lose": proj - d["pos"],
                           "ahead": in_front[0] if in_front else None, "gap_ahead": round(after - in_front[1], 1) if in_front else None,
                           "behind": behind_car[0] if behind_car else None,
                           "gap_behind": round(behind_car[1] - after, 1) if behind_car else None})
        catch.sort(key=lambda c: c["laps"])
        battles = battles[:8]
        return {"lapchart": lapchart, "gaps": gaps, "laptimes": ltimes, "pace": pace, "battles": battles,
                "catch": catch[:8], "window": window, "pitloss": round(loss, 1), "pitloss_tbl": pl,
                "pits": self.pits[-40:], "fastest": {"num": self.fastest[0], "lt": self.fastest[1], "lap": self.fastest[2]} if self.fastest else None,
                "ts_hist": [[t, c] for t, c in self.ts_hist][-50:]}

    def _pitloss(self):
        return getattr(self, "pitloss", None) or {}

    # ------------------------------------------------------------ quali analytics
    def _quali(self, drivers, now, part, td):
        part = part or 0
        entries = td.get("NoEntries") or []
        adv = entries[part] if part and part < len(entries) else None
        live, ideal = [], []
        # best per driver in this part
        def pbest(d):
            if part and d.get("q_best") and len(d["q_best"]) >= part:
                return d["q_best"][part - 1]
            return d["best"]["s"]
        ranked = sorted([d for d in drivers if pbest(d)], key=pbest)
        p1 = pbest(ranked[0]) if ranked else None
        cut_t = None
        if adv and len(ranked) >= adv:
            cut_t = pbest(ranked[adv - 1])
        drop_t = pbest(ranked[adv]) if adv and len(ranked) > adv else None
        overall_best_sec = [None, None, None]
        for d in drivers:
            for i, v in enumerate(d.get("pb_sectors") or []):
                if v and (overall_best_sec[i] is None or v < overall_best_sec[i]):
                    overall_best_sec[i] = v
        c = self._segcounts() or [7, 8, 7]
        N = sum(c)
        ends = [c[0] - 1, c[0] + c[1] - 1, N - 1]
        for d in drivers:
            num = d["num"]
            b = pbest(d)
            d["q"] = {"best": b, "gap_p1": round(b - p1, 3) if b and p1 else None,
                      "gap_cut": round(b - cut_t, 3) if b and cut_t else None, "safe": None}
            pbs = d.get("pb_sectors") or []
            if len(pbs) == 3 and all(pbs):
                ideal_t = sum(pbs)
                pb_lap = d["best"]["s"]
                if pb_lap:
                    ideal.append({"num": num, "ideal": round(ideal_t, 3), "best": pb_lap, "left": round(pb_lap - ideal_t, 3)})
            # live lap
            s = self.seg.get(num)
            t0 = self.lap_t0.get(num)
            tr = self.trace.get(num) or {}
            if not s or d["in_pit"] or d["ko"] or d["retired"] or now - s["t"] > 40:
                continue
            g = s["g"]
            if g == N - 1:  # just crossed the line: a new lap with nothing known yet
                d["kind"] = "lap"
                continue
            run = s["t"] - t0 if t0 else 0.0
            segs_done = [st for sc in d["sectors"] for st in sc["segs"]][: g + 1] if g < N else []
            good = sum(1 for st in segs_done if st in (SEG_GREEN, SEG_PURPLE))
            pit_seg = any(st == SEG_PIT for st in segs_done)
            s1_done = bool(t0) and ends[0] in tr
            s1 = (tr[ends[0]] - t0) if s1_done else None
            kind = self.kind.get(num)
            push = False
            if pit_seg or kind == "out":
                kind = "out"
            else:
                ref_s1 = min([v for v in (overall_best_sec[0], (pbs[0] if pbs else None)) if v] or [0])
                if s1 and ref_s1:
                    push = s1 <= ref_s1 * 1.05
                elif segs_done:
                    push = good >= max(2, 0.35 * len(segs_done))
                kind = "push" if push else "cool"
            d["kind"] = kind
            if kind != "push" or not t0:
                continue
            delta, proj = None, None
            bt = self.best_trace.get(num)
            if bt and g < len(bt[1]) and bt[1][g] > 0:
                delta = run - bt[1][g]
                if b:
                    proj = b + delta
            if proj is None and pbs and all(pbs):
                done = [i for i in range(3) if ends[i] in tr]
                if done:
                    k = max(done)
                    proj = (tr[ends[k]] - t0) + sum(pbs[k + 1:])
            pos = None
            if proj:
                others = [pbest(o) for o in drivers if o["num"] != num and pbest(o)]
                pos = 1 + sum(1 for o in others if o < proj)
            live.append({"num": num, "g": g, "N": N, "run": round(run, 2), "delta": round(delta, 3) if delta is not None else None,
                         "proj": round(proj, 3) if proj else None, "proj_pos": pos, "good": good, "done": len(segs_done)})
        ideal.sort(key=lambda r: r["ideal"])
        # danger: drivers below/at cutoff
        danger = []
        if adv:
            for i, d in enumerate(ranked):
                if i >= adv - 3:
                    b = pbest(d)
                    threats = [l for l in live if l.get("proj") and pbest(next(x for x in drivers if x["num"] == l["num"])) and
                               l["proj"] < b and (pbest(next(x for x in drivers if x["num"] == l["num"])) or 999) > b]
                    danger.append({"num": d["num"], "rank": i + 1, "best": b, "out": i + 1 > adv,
                                   "need": round(b - cut_t, 3) if i + 1 > adv and cut_t else None,
                                   "margin": round(drop_t - b, 3) if i + 1 <= adv and drop_t else None,
                                   "threats": [l["num"] for l in threats]})
        evo = [[t, p, n, lt] for t, p, n, lt, k in self.qlaps if lt]
        traps = sorted([{"num": d["num"], "st": int(d["best_speed_st"])} for d in drivers if str(d.get("best_speed_st") or "").isdigit()],
                       key=lambda r: -r["st"])
        sector_kings = []
        for i in range(3):
            best = None
            for d in drivers:
                v = (d.get("pb_sectors") or [None] * 3)[i] if len(d.get("pb_sectors") or []) > i else None
                if v and (best is None or v < best[1]):
                    best = (d["num"], v)
            sector_kings.append({"num": best[0], "v": best[1]} if best else None)
        # teammates
        teams = {}
        for d in drivers:
            if pbest(d):
                teams.setdefault(d["team"], []).append(d)
        mates = []
        for tm, ds in teams.items():
            if len(ds) == 2:
                a, b2 = sorted(ds, key=pbest)
                mates.append({"team": tm, "a": a["num"], "b": b2["num"], "gap": round(pbest(b2) - pbest(a), 3)})
        mates.sort(key=lambda m: m["gap"])
        return {"part": part, "adv": adv, "entries": entries, "p1": p1, "cut": cut_t, "drop": drop_t, "live": live,
                "ideal": ideal, "danger": danger, "evo": evo[-600:], "traps": traps, "kings": sector_kings, "mates": mates,
                "obs": overall_best_sec}

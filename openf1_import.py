"""Turn a past OpenF1 session into a PITWALL recording (same topics as the live feed, plus real GPS).

    python3 openf1_import.py <session_key>

OpenF1 locks *all* access while a session is live, so import between sessions.
"""
import json
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, ROOT)
from state import fmt_lap, iso, parse_ts  # noqa: E402

API = "https://api.openf1.org/v1"
REC_DIR = os.path.join(ROOT, "data", "rec")
RAW_DIR = os.path.join(ROOT, "data", "openf1")
UA = "pitwall-local/1.0"
_last = [0.0]


def _fetch(url, deadline):
    """urlopen with a hard wall-clock deadline (its own timeout misses DNS / stalled TLS)."""
    box = {}

    def run():
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=min(60, deadline)) as r:
                box["body"] = r.read()
        except Exception as e:  # handed back to the caller
            box["err"] = e
    th = threading.Thread(target=run, daemon=True)
    th.start()
    th.join(deadline)
    if th.is_alive():
        raise TimeoutError(f"no response in {deadline}s")
    if "err" in box:
        raise box["err"]
    return box["body"]


def get(path, cache=None, tries=6):
    if cache and os.path.exists(cache):
        with open(cache) as f:
            return json.load(f)
    for i in range(tries):
        wait = 0.4 - (time.time() - _last[0])
        if wait > 0:
            time.sleep(wait)
        _last[0] = time.time()
        try:
            d = json.loads(_fetch(API + path, 240 if "/location" in path else 90).decode("utf-8"))
            if isinstance(d, dict) and d.get("detail"):
                raise RuntimeError(d["detail"])
            if cache:
                os.makedirs(os.path.dirname(cache), exist_ok=True)
                with open(cache, "w") as f:
                    json.dump(d, f)
            return d
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", "replace")[:300]
            if e.code == 404:
                return []
            if e.code in (429, 500, 502, 503, 504) and i < tries - 1:
                time.sleep(2 + 3 * i)
                continue
            raise RuntimeError(f"OpenF1 {e.code}: {body}")
        except (TimeoutError, urllib.error.URLError, ConnectionError, OSError) as e:
            if i < tries - 1:
                time.sleep(3 + 3 * i)
                continue
            raise RuntimeError(f"OpenF1 unreachable: {e}")
    return []


def slug_for(s):
    return re.sub(r"[^A-Za-z0-9]+", "_", f"openf1_{s['session_key']}_{s.get('year')}_{s.get('country_name', '')}_{s.get('session_name', '')}").strip("_")


def list_sessions(year):
    ss = get(f"/sessions?year={year}")
    ms = {m["meeting_key"]: m for m in get(f"/meetings?year={year}")}
    now = time.time()
    have = {fn[:-6] for fn in os.listdir(REC_DIR)} if os.path.isdir(REC_DIR) else set()
    out = []
    for s in ss:
        if parse_ts(s.get("date_end") or s.get("date_start")) > now:
            continue
        sl = slug_for(s)
        out.append({"session_key": s["session_key"], "meeting": (ms.get(s["meeting_key"]) or {}).get("meeting_name") or s.get("country_name"),
                    "name": s.get("session_name"), "type": s.get("session_type"), "date": s.get("date_start"),
                    "slug": sl if sl in have else None})
    out.sort(key=lambda r: r["date"] or "", reverse=True)
    return out


def _gapfmt(v):
    if v is None:
        return ""
    if isinstance(v, str):
        m = re.match(r"\+?(\d+)", v)
        return f"{m.group(1)}L" if m and "LAP" in v.upper() else v
    return f"+{v:.3f}"


def import_session(session_key, progress=print):
    sk = int(session_key)
    raw = os.path.join(RAW_DIR, str(sk))
    C = lambda n: os.path.join(raw, n + ".json")  # noqa: E731
    progress("session info")
    s = get(f"/sessions?session_key={sk}", C("session"))[0]
    meet = (get(f"/meetings?meeting_key={s['meeting_key']}", C("meeting")) or [{}])[0]
    progress("drivers")
    drivers = get(f"/drivers?session_key={sk}", C("drivers"))
    progress("laps")
    laps = get(f"/laps?session_key={sk}", C("laps"))
    progress("positions / intervals")
    pos = get(f"/position?session_key={sk}", C("position"))
    is_race = s.get("session_type") == "Race"
    ivs = get(f"/intervals?session_key={sk}", C("intervals")) if is_race else []
    progress("stints / pits / race control / weather")
    stints = get(f"/stints?session_key={sk}", C("stints"))
    pits = get(f"/pit?session_key={sk}", C("pit"))
    rcm = get(f"/race_control?session_key={sk}", C("race_control"))
    weather = get(f"/weather?session_key={sk}", C("weather"))
    grid = get(f"/starting_grid?session_key={sk}", C("grid")) if is_race else []

    t_start, t_end = parse_ts(s["date_start"]), parse_ts(s["date_end"])
    nums = sorted({str(d["driver_number"]) for d in drivers}, key=int)
    loc = {}
    for i, n in enumerate(nums):
        progress(f"GPS {i + 1}/{len(nums)}")
        rows = get(f"/location?session_key={sk}&driver_number={n}"
                   f"&date>={iso(t_start - 600)[:-1]}&date<={iso(t_end + 900)[:-1]}", C(f"loc_{n}"))
        loc[n] = rows
    progress("building replay")

    msgs = []  # (t, topic, data)

    def add(t, topic, data):
        msgs.append((t, topic, data))

    def line(t, n, d):
        add(t, "TimingData", {"Lines": {n: d}})

    # ---- skeleton snapshot
    segc = [7, 8, 7]
    for l in laps:
        a = [len(l.get(f"segments_sector_{k}") or []) for k in (1, 2, 3)]
        if all(a):
            segc = a
            break
    sess_type = {"Race": "Race", "Qualifying": "Qualifying"}.get(s.get("session_type"), "Practice")
    gmt = s.get("gmt_offset") or "00:00:00"
    info = {"Meeting": {"Key": s["meeting_key"], "Name": meet.get("meeting_name") or s.get("country_name"),
                        "OfficialName": meet.get("meeting_official_name", ""), "Location": s.get("location"),
                        "Country": {"Code": s.get("country_code"), "Name": s.get("country_name")},
                        "Circuit": {"Key": s.get("circuit_key"), "ShortName": s.get("circuit_short_name")}},
            "SessionStatus": "Inactive", "Key": sk, "Type": sess_type, "Name": s.get("session_name"),
            "StartDate": datetime.fromtimestamp(t_start + _gmt_secs(gmt), timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"),
            "EndDate": datetime.fromtimestamp(t_end + _gmt_secs(gmt), timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"),
            "GmtOffset": gmt if gmt.startswith("-") else gmt, "Path": f"openf1/{sk}/"}
    dl = {}
    for d in drivers:
        n = str(d["driver_number"])
        dl[n] = {"RacingNumber": n, "BroadcastName": d.get("broadcast_name"), "FullName": d.get("full_name"),
                 "Tla": d.get("name_acronym"), "TeamName": d.get("team_name"), "TeamColour": (d.get("team_colour") or "888888"),
                 "FirstName": d.get("first_name"), "LastName": d.get("last_name"), "HeadshotUrl": d.get("headshot_url")}
    lines, app = {}, {}
    gridpos = {str(g["driver_number"]): g.get("position") for g in grid if g.get("position")}
    first_pos = {}
    for p in sorted(pos, key=lambda r: r["date"]):
        first_pos.setdefault(str(p["driver_number"]), p["position"])
    for i, n in enumerate(nums):
        lines[n] = {"RacingNumber": n, "Line": first_pos.get(n, i + 1), "Position": str(first_pos.get(n, i + 1)),
                    "NumberOfLaps": 0, "NumberOfPitStops": 0, "InPit": True, "PitOut": False, "Retired": False, "Stopped": False,
                    "Sectors": [{"Value": "", "Segments": [{"Status": 0} for _ in range(c)]} for c in segc],
                    "Speeds": {k: {"Value": ""} for k in ("I1", "I2", "FL", "ST")},
                    "BestLapTime": {"Value": ""}, "LastLapTime": {"Value": ""}, "GapToLeader": "",
                    "IntervalToPositionAhead": {"Value": ""}}
        if sess_type == "Qualifying":
            lines[n].update({"BestLapTimes": [{"Value": ""}, {"Value": ""}, {"Value": ""}], "KnockedOut": False})
        app[n] = {"RacingNumber": n, "Stints": [], "GridPos": str(gridpos.get(n) or first_pos.get(n) or "")}
    entries = [len(nums), max(len(nums) - 6 if len(nums) > 20 else len(nums) - 5, 10), 10]
    td = {"Lines": lines}
    if sess_type == "Qualifying":
        td.update({"NoEntries": entries, "SessionPart": 1})
    total_laps = max([l["lap_number"] for l in laps] or [0]) if is_race else None
    snap = {"Heartbeat": {"Utc": iso(t_start - 300)}, "SessionInfo": info, "DriverList": dl, "TimingData": td,
            "TimingAppData": {"Lines": app}, "TimingStats": {"Lines": {n: {"BestSectors": [{"Value": ""}] * 3, "BestSpeeds": {}} for n in nums}},
            "TrackStatus": {"Status": "1", "Message": "AllClear"}, "RaceControlMessages": {"Messages": []},
            "SessionData": {"Series": [], "StatusSeries": []}}
    if is_race:
        snap["LapCount"] = {"CurrentLap": 0, "TotalLaps": total_laps}
    add(t_start - 300, "_snapshot", snap)

    # ---- quali parts from chequered flags
    chq = sorted(parse_ts(r["date"]) for r in rcm if (r.get("flag") or "") == "CHEQUERED")
    def part_at(t):
        return 1 + sum(1 for c in chq if c < t) if sess_type == "Qualifying" else None

    # ---- session status
    first_lap_t = min([parse_ts(l["date_start"]) for l in laps if l.get("date_start")] or [t_start])
    add(t_start, "SessionData", {"StatusSeries": {"0": {"Utc": iso(t_start), "SessionStatus": "Started"}}})
    add(t_start, "SessionInfo", {"SessionStatus": "Started"})
    if sess_type == "Qualifying":
        starts = [t_start]
        for i, c in enumerate(chq[:2]):
            nxt = [parse_ts(l["date_start"]) for l in laps if l.get("date_start") and parse_ts(l["date_start"]) > c + 240]
            if nxt:
                starts.append(min(nxt) - 60)
        dur = [18 * 60, 15 * 60, 12 * 60]
        for i, st in enumerate(starts[:3]):
            add(st, "SessionData", {"Series": {str(i): {"Utc": iso(st), "QualifyingPart": i + 1}}})
            add(st, "TimingData", {"SessionPart": i + 1})
            add(st, "ExtrapolatedClock", {"Utc": iso(st), "Remaining": f"00:{dur[i] // 60:02d}:00", "Extrapolating": True})
    else:
        secs_left = int(t_end - t_start)
        add(t_start, "ExtrapolatedClock", {"Utc": iso(t_start), "Remaining": f"{secs_left // 3600:02d}:{secs_left % 3600 // 60:02d}:{secs_left % 60:02d}",
                                           "Extrapolating": not is_race})
    if chq:
        add(chq[-1], "SessionData", {"StatusSeries": {"1": {"Utc": iso(chq[-1]), "SessionStatus": "Finished"}}})

    # ---- positions, intervals
    for p in pos:
        n = str(p["driver_number"])
        line(parse_ts(p["date"]), n, {"Position": str(p["position"]), "Line": p["position"]})
    leader_lap = {"v": 0}
    for v in ivs:
        n = str(v["driver_number"])
        g = v.get("gap_to_leader")
        d = {"GapToLeader": _gapfmt(g) if g not in (0, 0.0) else "LEADER", "IntervalToPositionAhead": {"Value": _gapfmt(v.get("interval")) if g not in (0, 0.0) else ""}}
        line(parse_ts(v["date"]), n, d)

    # ---- laps, sectors, segments, stints
    st_by = {}
    for s_ in stints:
        st_by.setdefault(str(s_["driver_number"]), []).append(s_)
    for v in st_by.values():
        v.sort(key=lambda r: r["stint_number"])
    by_drv = {}
    for l in laps:
        by_drv.setdefault(str(l["driver_number"]), []).append(l)
    best_overall = {"lap": 1e9, "s": [1e9] * 3}
    all_laps = sorted(laps, key=lambda l: parse_ts(l.get("date_start")) if l.get("date_start") else 0)
    pb = {n: {"lap": 1e9, "s": [1e9] * 3, "part": {}} for n in nums}
    lap_ends = {}
    for l in all_laps:
        n = str(l["driver_number"])
        if n not in pb or not l.get("date_start"):
            continue
        t0 = parse_ts(l["date_start"])
        sd = [l.get("duration_sector_1"), l.get("duration_sector_2"), l.get("duration_sector_3")]
        lt = l.get("lap_duration")
        if lt and not all(sd):
            sd = [lt / 3] * 3 if not any(sd) else [x or (lt - sum(y for y in sd if y)) / max(1, sum(1 for y in sd if not y)) for x in sd]
        if not lt and all(sd):
            lt = sum(sd)
        if not lt:
            lt = 120.0
            sd = [40.0] * 3
        t = t0
        for k in range(3):
            segs = l.get(f"segments_sector_{k + 1}") or []
            dur = sd[k] or lt / 3
            nseg = segc[k]
            for j in range(nseg):
                stt = segs[j] if j < len(segs) and segs[j] else 2048
                ts = t + dur * (j + 1) / nseg
                add(ts, "TimingData", {"Lines": {n: {"Sectors": {str(k): {"Segments": {str(j): {"Status": stt}}}}}}})
            t += dur
            if sd[k]:
                v = sd[k]
                is_pb = v < pb[n]["s"][k]
                is_ob = v < best_overall["s"][k]
                if is_pb:
                    pb[n]["s"][k] = v
                if is_ob:
                    best_overall["s"][k] = v
                add(t, "TimingData", {"Lines": {n: {"Sectors": {str(k): {"Value": f"{v:.3f}", "PersonalFastest": is_pb, "OverallFastest": is_ob}}}}})
                if is_pb:
                    add(t, "TimingStats", {"Lines": {n: {"BestSectors": {str(k): {"Value": f"{v:.3f}"}}}}})
        tend = t0 + lt
        lap_ends.setdefault(n, []).append((l["lap_number"], t0, tend))
        upd = {"NumberOfLaps": l["lap_number"]}
        if l.get("lap_duration"):
            is_pb = lt < pb[n]["lap"]
            is_ob = lt < best_overall["lap"]
            upd["LastLapTime"] = {"Value": fmt_lap(lt), "PersonalFastest": is_pb, "OverallFastest": is_ob}
            if is_pb:
                pb[n]["lap"] = lt
                upd["BestLapTime"] = {"Value": fmt_lap(lt), "Lap": l["lap_number"]}
                add(tend, "TimingStats", {"Lines": {n: {"PersonalBestLapTime": {"Value": fmt_lap(lt)}}}})
            if is_ob:
                best_overall["lap"] = lt
            prt = part_at(t0)
            if prt and prt <= 3 and lt < pb[n]["part"].get(prt, 1e9):
                pb[n]["part"][prt] = lt
                upd["BestLapTimes"] = {str(prt - 1): {"Value": fmt_lap(lt)}}
        if l.get("st_speed"):
            upd["Speeds"] = {"ST": {"Value": str(l["st_speed"])}}
            add(tend, "TimingStats", {"Lines": {n: {"BestSpeeds": {"ST": {"Value": str(l["st_speed"])}}}}})
        line(tend, n, upd)
        if is_race and l["lap_number"] > leader_lap["v"]:
            leader_lap["v"] = l["lap_number"]
            add(t0, "LapCount", {"CurrentLap": l["lap_number"], "TotalLaps": total_laps})
        # stint bookkeeping
        for s_ in st_by.get(n, []):
            if s_.get("lap_start") == l["lap_number"]:
                idx = s_["stint_number"] - 1
                age = s_.get("tyre_age_at_start") or 0
                add(t0 - 0.01, "TimingAppData", {"Lines": {n: {"Stints": {str(idx): {"Compound": s_.get("compound") or "UNKNOWN",
                                                                              "New": "true" if age == 0 else "false", "StartLaps": age, "TotalLaps": age}}}}})
            if (s_.get("lap_start") or 0) <= l["lap_number"] <= (s_.get("lap_end") or 0):
                idx = s_["stint_number"] - 1
                add(tend, "TimingAppData", {"Lines": {n: {"Stints": {str(idx): {"TotalLaps": (s_.get("tyre_age_at_start") or 0) + l["lap_number"] - s_["lap_start"] + 1}}}}})

    # ---- pit in/out
    if is_race:
        cnt = {}
        for p in pits:
            n = str(p["driver_number"])
            tin = parse_ts(p["date"])
            lane = p.get("lane_duration") or p.get("pit_duration") or 22.0
            if lane > 120:  # red-flag garage time etc.
                lane = 120
            cnt[n] = cnt.get(n, 0) + 1
            line(tin, n, {"InPit": True})
            line(tin + lane, n, {"InPit": False, "PitOut": True, "NumberOfPitStops": cnt[n]})
            line(tin + lane + 25, n, {"PitOut": False})
        # cars start the race on track
        for n in nums:
            line(first_lap_t - 120, n, {"InPit": False})
    else:
        for n, le in lap_ends.items():
            le.sort()
            out_laps = {l["lap_number"] for l in by_drv.get(n, []) if l.get("is_pit_out_lap")}
            for i, (ln, t0, tend) in enumerate(le):
                if ln in out_laps or i == 0:
                    line(t0, n, {"InPit": False, "PitOut": True})
                    line(t0 + 15, n, {"PitOut": False})
                nxt = le[i + 1][0] if i + 1 < len(le) else None
                if nxt is None or nxt in out_laps:
                    line(tend + 20, n, {"InPit": True})
        if sess_type == "Qualifying" and len(chq) >= 1:
            # knock-outs at the end of Q1 / Q2
            for pi, c in enumerate(chq[:2]):
                prt = pi + 1
                ranked = sorted([n for n in nums if pb[n]["part"].get(prt)], key=lambda n: pb[n]["part"][prt])
                keep = entries[prt] if prt < len(entries) else 10
                for n in [n for n in nums if n not in ranked[:keep]]:
                    line(c + 200, n, {"KnockedOut": True})

    # ---- race control, track status, weather
    status = "1"
    for i, r in enumerate(sorted(rcm, key=lambda r: r["date"])):
        t = parse_ts(r["date"])
        m = {"Utc": r["date"][:19], "Category": r.get("category"), "Message": r.get("message")}
        for k_src, k_dst in (("flag", "Flag"), ("scope", "Scope"), ("sector", "Sector"), ("lap_number", "Lap")):
            if r.get(k_src) is not None:
                m[k_dst] = r[k_src]
        add(t, "RaceControlMessages", {"Messages": {str(i): m}})
        msg, fl, sc = (r.get("message") or "").upper(), (r.get("flag") or "").upper(), (r.get("scope") or "")
        new = status
        if "VIRTUAL SAFETY CAR DEPLOYED" in msg:
            new = "6"
        elif "VIRTUAL SAFETY CAR ENDING" in msg:
            new = "7"
        elif "SAFETY CAR DEPLOYED" in msg:
            new = "4"
        elif fl == "RED":
            new = "5"
        elif fl in ("GREEN", "CLEAR") and sc == "Track":
            new = "1"
        elif fl == "YELLOW" and status == "1":
            new = "2"
        elif fl in ("GREEN", "CLEAR") and status == "2":
            new = "1"
        if new != status:
            status = new
            add(t, "TrackStatus", {"Status": status, "Message": {"1": "AllClear", "2": "Yellow", "4": "SCDeployed", "5": "Red", "6": "VSCDeployed", "7": "VSCEnding"}[status]})
    for w in weather:
        add(parse_ts(w["date"]), "WeatherData", {"AirTemp": str(w.get("air_temperature")), "TrackTemp": str(w.get("track_temperature")),
                                                 "Humidity": str(w.get("humidity")), "Rainfall": str(w.get("rainfall") or 0),
                                                 "WindSpeed": str(w.get("wind_speed")), "WindDirection": str(w.get("wind_direction"))})

    # ---- GPS, bucketed to 0.5 s
    buckets = {}
    for n, rows in loc.items():
        for r in rows:
            x, y = r.get("x"), r.get("y")
            if x is None or (x == 0 and y == 0):
                continue
            t = parse_ts(r["date"])
            b = round(t * 2) / 2
            buckets.setdefault(b, {})[n] = {"X": x, "Y": y, "Z": r.get("z", 0)}
    for b in sorted(buckets):
        add(b, "Position", {"Position": [{"Timestamp": iso(b), "Entries": buckets[b]}]})

    msgs.sort(key=lambda m: m[0])
    slug = slug_for(s)
    os.makedirs(REC_DIR, exist_ok=True)
    path = os.path.join(REC_DIR, slug + ".jsonl")
    with open(path + ".tmp", "w", encoding="utf-8") as f:
        for t, topic, data in msgs:
            f.write(json.dumps([iso(t), topic, data, iso(t)], separators=(",", ":")) + "\n")
    os.replace(path + ".tmp", path)
    with open(path[:-6] + ".meta.json", "w") as f:
        json.dump({"name": f"{info['Meeting']['Name']} · {s.get('session_name')} ({s.get('year')})", "type": sess_type,
                   "start": info["StartDate"], "source": "openf1"}, f)
    progress("done")
    return slug


def _gmt_secs(g):
    m = re.match(r"(-?)(\d+):(\d+)", g or "")
    if not m:
        return 0
    v = int(m.group(2)) * 3600 + int(m.group(3)) * 60
    return -v if m.group(1) else v


if __name__ == "__main__":
    print(import_session(sys.argv[1]))

# PITWALL: live F1 dashboard

```
git clone https://github.com/aayushmahapatra/pitwall.git
cd pitwall
python3 serve.py        # http://localhost:8328
```

Python 3.10+, stdlib only (no pip installs). Connects to F1's live-timing feed (SignalR, anonymous) on start and records every session it sees
to `data/rec/<session>.jsonl`, so anything watched live can be replayed later.

## Two windows
**RACE** (also used for Sprint): live track map, timing tower (gap, interval, last/best lap, tyre + age, stops,
places gained), lap chart, gap-to-leader chart, pace chart, tyre strategy, battles (within 1 s), "catching"
projections from last-5-lap pace, **Pit now?** (where each car would rejoin, using MultiViewer pit loss, adjusted
for SC/VSC), pace and degradation per stint, race feed (passes, stops, fastest laps, flags, stewards), race control.

**QUALI** (also used for practice): part + clock, drop-zone line, best/gap/Δ-to-cut, live sector colours and
mini-sectors, push/out/in/cool lap detection, live delta vs personal best with projected position, drop-zone
watch (who's out, what they need, who on track threatens them), ideal lap vs best ("time left on the table"),
track evolution, sector kings, speed trap, teammate gaps, Q1/Q2/Q3 grid.

The window switches automatically from the session type; the RACE / QUALI toggle overrides it.

## Car positions on the map
F1's free feed has no GPS (`Position.z` needs an F1 TV token). Live, cars are placed from their last mini-sector
crossing plus their current pace through the previous mini-sector, which follows SC/VSC slow-downs. Boundaries
self-calibrate from clean laps and are saved per circuit in `data/calib/`, so a race uses what quali learned.
Replays imported from OpenF1 use real GPS. Optional: `F1TV_TOKEN=<subscription token>` to request the GPS
topics live (untested).

## Replays
- Any recorded session appears in the source dropdown. Scrub, play at 1-60x, jump to Q1/Q2/Q3/start markers.
  URL: `?src=<recording>&t=<seconds>`.
- **Past sessions…** imports any 2023+ session from OpenF1 (≈1-3 min, includes GPS). OpenF1 blocks all
  access while a session is live, so import between sessions. Or: `python3 openf1_import.py <session_key>`.

## Notes
- Keep the server running from before lights out: lap/gap/pace history is built from what it sees (or replay
  the recording afterwards).
- Track layouts and pit-loss come from the MultiViewer API (`data/tracks/`).
- Phone: the server listens on your LAN (`HOST=127.0.0.1` to keep it local).
- During a race, keep the machine awake (`caffeinate -i python3 serve.py` on macOS) or the feed will have gaps.
- Everything under `data/` (recordings, OpenF1 cache, track layouts, calibration) is created locally and is not in the repo.

Unofficial project, not affiliated with Formula 1. F1 timing data © Formula One World Championship Limited; replay data from [OpenF1](https://openf1.org), track outlines from [MultiViewer](https://multiviewer.app).

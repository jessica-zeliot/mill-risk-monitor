"""Risk score + alert: mill.signals -> mill.risk and mill.alerts

Keeps the latest NWS alert set and a 30-hour stage history per gauge for
every mill, and turns them into a 0-100 downtime-risk score with the reasons
behind it. Weather and river scores compound: a hurricane warning on its own
is High, a hurricane warning while the river next to the mill is climbing
fast is Severe.

  weather  points for the worst active alert at the mill (table below; any
           other alert scores by NWS severity), +5 for each extra alert
  river    rise over 24 h and 6 h at the nearest gauges; if config pins a
           gauge's NWS flood stage, distance to that stage as well
  total    max(weather, river) + half of the smaller one, capped at 100
  level    Low <25 · Elevated 25-49 · High 50-74 · Severe 75+

`mill.alerts` gets `raised` when a mill reaches High and `cleared` when it
drops back below Elevated (hysteresis, so a score hovering near 50 does not
flap). Mirrors Condense's Alert utility: Group By mill_id, rule score >= 50.
The scoring is a custom transform (~120 lines) built in the Condense IDE.
"""
import os
import time
from collections import deque

from common import run_transform
from mills import load

IN = os.getenv("INPUT_TOPIC", "mill.signals")
OUT_RISK = os.getenv("RISK_TOPIC", "mill.risk")
OUT_ALERT = os.getenv("ALERT_TOPIC", "mill.alerts")
H = 3600_000
CFG = load()
FLOOD_STAGE = CFG.get("flood_stage_ft", {})

EVENTS = {   # NWS event name -> points. Why each one stops a mill is in README.
    "Hurricane Warning": 70, "Extreme Wind Warning": 70, "Storm Surge Warning": 60,
    "Tornado Warning": 60, "Flash Flood Warning": 55, "Ice Storm Warning": 55,
    "Flood Warning": 50, "Blizzard Warning": 45, "Tropical Storm Warning": 45,
    "Hurricane Watch": 40, "Storm Surge Watch": 35, "Winter Storm Warning": 35,
    "High Wind Warning": 30, "Extreme Cold Warning": 30, "Severe Thunderstorm Warning": 30,
    "Flood Watch": 25, "Flash Flood Watch": 25, "Tropical Storm Watch": 25, "Tornado Watch": 25,
    "Extreme Heat Warning": 20, "Excessive Heat Warning": 20, "Winter Storm Watch": 20,
    "Hard Freeze Warning": 15, "Severe Thunderstorm Watch": 12, "Flood Advisory": 10,
    "Winter Weather Advisory": 10,
}
BY_SEVERITY = {"Extreme": 45, "Severe": 30, "Moderate": 15, "Minor": 5}
LEVELS = [(75, "Severe"), (50, "High"), (25, "Elevated"), (0, "Low")]

mills = {m["id"]: {"alerts": [], "gauges": {}, "clock": 0, "raised": False,
                   "flagged_at": None, "level_since": None, "level": "Low"}
         for m in CFG["mills"]}
dirty, last_flush = set(), [0.0]


def level_of(score):
    return next(name for floor, name in LEVELS if score >= floor)


def stage_at(hist, t):
    """Stage at or just after time t (history is time-ordered)."""
    for ts, ft in hist:
        if ts >= t:
            return ts, ft
    return None


def score(mid):
    st = mills[mid]
    now = st["clock"]
    drivers = []

    live = [a for a in st["alerts"] if not a["ends"] or a["ends"] > now]
    pts = sorted(((EVENTS.get(a["event"], BY_SEVERITY.get(a["severity"], 3)), a) for a in live),
                 key=lambda x: -x[0])
    weather = 0
    if pts:
        weather = min(100, pts[0][0] + 5 * min(3, len(pts) - 1))
        for p, a in pts[:3]:
            when = ""
            if a["onset"] and a["onset"] > now:
                when = f"starts in {max(1, round((a['onset'] - now) / H))} h"
            drivers.append({"source": "NWS", "label": a["event"], "points": p,
                            "detail": when or (a["severity"] or "").lower()})

    river, gauges = 0, []
    for gid, g in st["gauges"].items():
        hist = g["hist"]
        if not hist or now - hist[-1][0] > 6 * H:
            continue  # stale gauge, ignore rather than guess
        t_now, ft = hist[-1]
        r24 = r6 = None
        a = stage_at(hist, t_now - 24 * H)
        if a and t_now - a[0] >= 6 * H:
            r24 = ft - a[1]
        b = stage_at(hist, t_now - 6 * H)
        if b and t_now - b[0] >= 2 * H:
            r6 = ft - b[1]
        p, why = 0, []
        rise = r24 if r24 is not None else r6
        if rise is not None:
            for lim, pp in ((8, 45), (5, 35), (3, 25), (1.5, 10)):
                if rise >= lim:
                    p, why = pp, [f"+{rise:.1f} ft in {24 if r24 is not None else 6} h"]
                    break
        if r6 is not None and r6 >= 2:
            p += 10
            why.append(f"+{r6:.1f} ft in 6 h")
        fs = FLOOD_STAGE.get(gid) or g.get("flood_stage")
        if fs:
            for gap, pp, txt in ((0, 60, "above flood stage"), (2, 40, "within 2 ft of flood stage"),
                                 (5, 20, "within 5 ft of flood stage")):
                if ft >= fs - gap:
                    if pp > p:
                        p = pp
                    why.insert(0, txt)
                    break
        gauges.append({"id": gid, "name": g["name"], "lat": g["lat"], "lon": g["lon"],
                       "stage_ft": ft, "rise24": None if r24 is None else round(r24, 2),
                       "rise6": None if r6 is None else round(r6, 2), "flood_stage": fs,
                       "points": p, "ts": t_now, "dist_km": g["dist_km"]})
        if p:
            drivers.append({"source": "USGS", "label": g["name"], "points": p, "detail": ", ".join(why)})
        river = max(river, p)

    total = min(100, max(weather, river) + min(weather, river) // 2)
    drivers.sort(key=lambda d: -d["points"])
    return total, weather, river, drivers, live, gauges


def evaluate(mid):
    st = mills[mid]
    total, weather, river, drivers, live, gauges = score(mid)
    lvl = level_of(total)
    now = st["clock"]
    if lvl != st["level"]:
        st["level"], st["level_since"] = lvl, now
    out = []
    if total >= 50 and not st["raised"]:
        st["raised"], st["flagged_at"] = True, now
        future = [a["onset"] for a in live if a["onset"] and a["onset"] > now]
        lead_h = round((min(future) - now) / H, 1) if future else None
        out.append((OUT_ALERT, mid, {"state": "raised", "mill_id": mid, "ts": now, "score": total,
                                     "level": lvl, "drivers": drivers[:3], "lead_h": lead_h}))
    elif total < 25 and st["raised"]:
        out.append((OUT_ALERT, mid, {"state": "cleared", "mill_id": mid, "ts": now, "score": total,
                                     "level": lvl, "flagged_at": st["flagged_at"],
                                     "held_h": round((now - st["flagged_at"]) / H, 1)}))
        st["raised"], st["flagged_at"] = False, None
    out.append((OUT_RISK, mid, {
        "mill_id": mid, "ts": now, "score": total, "level": lvl, "weather": weather, "river": river,
        "drivers": drivers, "level_since": st["level_since"], "flagged_at": st["flagged_at"],
        "alerts": [{k: a[k] for k in ("event", "severity", "headline", "onset", "ends", "sender")} for a in live],
        "gauges": gauges, "wall_ts": int(time.time() * 1000)}))
    return out


def fn(r):
    st = mills.get(r.get("mill_id"))
    if st is None or r.get("ts") is None:
        return
    st["clock"] = max(st["clock"], r["ts"])
    if r["kind"] == "weather_alerts":
        st["alerts"] = r["alerts"]
    elif r["kind"] == "river_stage":
        g = st["gauges"].setdefault(r["gauge_id"], {"name": r["gauge_name"], "lat": r["lat"], "lon": r["lon"],
                                                    "dist_km": r["dist_km"], "hist": deque()})
        h = g["hist"]
        if h and r["ts"] <= h[-1][0]:
            return
        h.append((r["ts"], r["stage_ft"]))
        while h and h[0][0] < r["ts"] - 30 * H:
            h.popleft()
        if r.get("backfill"):
            dirty.add(r["mill_id"])  # score once the backfill burst is done, not per reading
            return
    yield from evaluate(r["mill_id"])


def idle():
    """Score mills touched only by backfill, and re-publish every mill twice
    a minute so a dashboard that joins late has the full picture."""
    for mid in list(dirty):
        dirty.discard(mid)
        yield from evaluate(mid)
    if time.time() - last_flush[0] >= 30:
        last_flush[0] = time.time()
        for mid, st in mills.items():
            if st["clock"]:
                yield from (x for x in evaluate(mid) if x[0] == OUT_RISK)


if __name__ == "__main__":
    run_transform("risk", "risk", [IN], [OUT_RISK, OUT_ALERT], fn, idle, from_latest=False)

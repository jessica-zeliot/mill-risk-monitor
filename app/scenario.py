"""Storm scenario: an in-process stand-in for api.weather.gov and
api.waterdata.usgs.gov.

Answers the same paths with the same JSON shapes the two input connectors
request, so the connectors and every transform run unchanged; only the base
URLs differ (sim://nws and sim://usgs, see mills.get_json).
It plays a scripted 48-hour storm cycle on a fast clock (SIM_SPEED, default
240x, so the full cycle takes 12 minutes and then repeats):

  h 2-9    hurricane watches, then warnings, for Pensacola and Bogalusa
  h 4-16   ice storm warning at Valliant, OK
  h 6-22   winter storm watch, then warning, at Cedar Rapids, IA
  h 8-30   tropical storm and flood watches along the Alabama River mills
  h 18-40  rivers at Pensacola and Bogalusa climb past flood stage,
           river flood warnings follow, then everything recedes

Every gauge id contains SIM and every name says "simulated"; timestamps are
scenario time, which starts at the real current time and runs fast.
"""
import math
import os
import time
import uuid
from datetime import datetime, timezone

from mills import km, load

SPEED = float(os.getenv("SIM_SPEED", "240"))
CYCLE_H = 48
START_H = float(os.getenv("SIM_START_H", "0"))
T0_WALL = time.time()
T0_SCEN = T0_WALL - START_H * 3600
CFG = load()
M = CFG["by_id"]


def scen_s():
    return T0_SCEN + START_H * 3600 + (time.time() - T0_WALL) * SPEED


def phase_h(t):
    return ((t - T0_SCEN) / 3600) % CYCLE_H


def cycle_start(t):
    return t - phase_h(t) * 3600


def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S+00:00")


# (mill, event, severity, urgency, from_h, to_h, onset_h, ends_h, office)
ALERTS = [
    ("cantonment", "Hurricane Watch", "Severe", "Future", 2, 8, 20, 30, "NWS Mobile AL"),
    ("cantonment", "Hurricane Warning", "Extreme", "Expected", 8, 30, 20, 30, "NWS Mobile AL"),
    ("cantonment", "Flash Flood Warning", "Severe", "Immediate", 18, 28, 18, 28, "NWS Mobile AL"),
    ("cantonment", "Flood Warning", "Severe", "Expected", 26, 40, 28, 40, "NWS Mobile AL"),
    ("bogalusa", "Hurricane Watch", "Severe", "Future", 3, 9, 22, 32, "NWS New Orleans LA"),
    ("bogalusa", "Hurricane Warning", "Extreme", "Expected", 9, 31, 22, 31, "NWS New Orleans LA"),
    ("bogalusa", "Flood Warning", "Severe", "Expected", 24, 42, 30, 42, "NWS New Orleans LA"),
    ("pine-hill", "Tropical Storm Watch", "Moderate", "Future", 8, 14, 24, 32, "NWS Birmingham AL"),
    ("pine-hill", "Tropical Storm Warning", "Severe", "Expected", 14, 30, 24, 30, "NWS Birmingham AL"),
    ("pine-hill", "Flood Watch", "Moderate", "Future", 12, 32, 22, 32, "NWS Birmingham AL"),
    ("riverdale", "Flood Watch", "Moderate", "Future", 14, 32, 24, 32, "NWS Birmingham AL"),
    ("prattville", "Flood Watch", "Moderate", "Future", 14, 32, 24, 32, "NWS Birmingham AL"),
    ("valliant", "Ice Storm Warning", "Severe", "Expected", 4, 16, 6, 16, "NWS Shreveport LA"),
    ("cedar-rapids", "Winter Storm Watch", "Moderate", "Future", 6, 12, 14, 22, "NWS Quad Cities IA/IL"),
    ("cedar-rapids", "Winter Storm Warning", "Severe", "Expected", 12, 22, 14, 22, "NWS Quad Cities IA/IL"),
]

# (mill, river, base ft, rise ft, start_h, peak_h, flood stage or None)
RIVERS = {
    "cantonment": ("Escambia River", 6.0, 15.0, 18, 32, 17.0),
    "bogalusa": ("Pearl River", 8.0, 13.0, 20, 36, 18.0),
    "pine-hill": ("Alabama River", 12.0, 9.0, 22, 38, None),
    "riverdale": ("Alabama River", 10.0, 5.0, 24, 38, None),
    "prattville": ("Alabama River", 9.0, 4.0, 24, 38, None),
    "cedar-rapids": ("Cedar River", 5.0, 0.8, 16, 26, None),
}
GAUGES = {}
for i, mill in enumerate(CFG["mills"]):
    river, base, rise, s, p, fs = RIVERS.get(mill["id"], (mill.get("river", "River").split(" /")[0], 4 + i % 5, 0.0, 0, 1, None))
    gid = f"USGS-SIM{i:03d}"
    GAUGES[gid] = {"id": gid, "mill": mill["id"], "lat": mill["lat"] + 0.06, "lon": mill["lon"] + 0.05,
                   "name": f"{river} near {mill['name'].split(' (')[0]}, {mill['state']} (simulated)",
                   "base": base, "rise": rise, "s": s, "p": p, "fs": fs, "seed": i}


def stage(g, t):
    h = phase_h(t)
    v = g["base"] + 0.06 * math.sin(2 * math.pi * (t / 86400) + g["seed"])
    if g["rise"] and t >= T0_SCEN:   # history before the scenario starts stays calm
        if g["s"] <= h < g["p"]:
            v += g["rise"] * (1 - math.cos(math.pi * (h - g["s"]) / (g["p"] - g["s"]))) / 2
        elif h >= g["p"]:
            v += g["rise"] * math.exp(-(h - g["p"]) / 5)
    return round(v, 2)


def q15(t):
    return t - t % 900


def nws_alerts(q):
    lat, lon = map(float, q["point"].split(","))
    mill = min(CFG["mills"], key=lambda m: km(m["lat"], m["lon"], lat, lon))
    t = scen_s()
    h, c0 = phase_h(t), cycle_start(t)
    feats = []
    for mid, ev, sev, urg, a, b, on, end, office in ALERTS:
        if mid == mill["id"] and a <= h < b:
            aid = f"urn:oid:sim.{mid}.{ev.replace(' ', '')}.{int(c0)}"
            feats.append({"id": aid, "type": "Feature", "geometry": None, "properties": {
                "id": aid, "areaDesc": f"Area around {mill['name']}, {mill['state']} (simulated)",
                "sent": iso(c0 + a * 3600), "effective": iso(c0 + a * 3600), "onset": iso(c0 + on * 3600),
                "expires": iso(c0 + b * 3600), "ends": iso(c0 + end * 3600), "status": "Actual",
                "messageType": "Alert", "category": "Met", "severity": sev, "certainty": "Likely",
                "urgency": urg, "event": ev, "senderName": office,
                "headline": f"{ev} issued for {mill['name']}, {mill['state']} by {office} (SIMULATED)"}})
    return {"type": "FeatureCollection", "features": feats, "title": "Simulated alerts", "updated": iso(t)}


def feature(g, t, with_geom=True):
    return {"type": "Feature", "id": f"{g['id']}-{int(t)}",
            "geometry": {"type": "Point", "coordinates": [g["lon"], g["lat"]]} if with_geom else None,
            "properties": {"monitoring_location_id": g["id"], "parameter_code": "00065", "statistic_id": "00011",
                           "time": iso(t), "value": f"{stage(g, t):.2f}", "unit_of_measure": "ft",
                           "approval_status": "Provisional", "qualifier": None}}


def latest(q):
    w, s, e, n = map(float, q["bbox"].split(","))
    t = q15(scen_s())
    feats = [feature(g, t) for g in GAUGES.values() if w <= g["lon"] <= e and s <= g["lat"] <= n]
    return {"type": "FeatureCollection", "features": feats, "numberReturned": len(feats)}


def continuous(q):
    g = GAUGES.get(q.get("monitoring_location_id"))
    if not g:
        return {"type": "FeatureCollection", "features": []}
    end = q15(scen_s())
    feats = [feature(g, end - k * 900, False) for k in range(26 * 4, -1, -1)]
    return {"type": "FeatureCollection", "features": feats, "numberReturned": len(feats)}


def location(gid):
    g = GAUGES.get(gid)
    if not g:
        raise LookupError(gid)
    return {"type": "Feature", "id": g["id"], "properties": {
        "monitoring_location_id": g["id"], "monitoring_location_name": g["name"]}}


def handle(url, params):
    """Route a sim:// request the way the real APIs would answer it."""
    path = url.split("://", 1)[1]
    if path.startswith("nws/alerts/active"):
        return nws_alerts(params)
    col = path.split("/collections/", 1)[1]
    if col.startswith("latest-continuous/items"):
        return latest(params)
    if col.startswith("continuous/items"):
        return continuous(params)
    if col.startswith("monitoring-locations/items/"):
        return location(col.rsplit("/", 1)[1])
    raise LookupError(path)

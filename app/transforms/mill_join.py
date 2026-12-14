"""Custom transform: two agencies' schemas -> one mill-keyed signal stream.

nws.alerts.raw + usgs.gauges.raw -> mill.signals

NWS and USGS describe the world differently: NWS sends alert sets with ISO
times and severity words, USGS sends one reading per gauge with ids like
USGS-02489500, values as text and units as codes. This stage maps both onto
one schema keyed by mill id, converts units to feet and epoch ms, attaches
the gauge's distance to the mill, and drops anything not tied to a mill.

On Condense: a custom transform built in the IDE from this file (~70 lines).
"""
import os
from datetime import datetime

from common import run_transform
from mills import km, load

INS = os.getenv("INPUT_TOPICS", "nws.alerts.raw,usgs.gauges.raw").split(",")
OUT = os.getenv("OUTPUT_TOPIC", "mill.signals")
CFG = load()
MILLS = CFG["by_id"]
TO_FT = {"ft": 1.0, "feet": 1.0, "m": 3.28084, "meters": 3.28084}


def ms(s):
    if s is None:
        return None
    try:
        return int(datetime.fromisoformat(str(s).replace("Z", "+00:00")).timestamp() * 1000)
    except ValueError:
        return None


def nws(r):
    mill = MILLS.get(r.get("site_id"))
    if not mill:
        return
    alerts = [{"event": a.get("event"), "severity": a.get("severity") or "Unknown",
               "urgency": a.get("urgency"), "certainty": a.get("certainty"),
               "headline": a.get("headline"), "sender": a.get("senderName"),
               "onset": ms(a.get("onset") or a.get("effective")),
               "ends": ms(a.get("ends") or a.get("expires")), "id": a.get("id")}
              for a in r.get("alerts", [])]
    yield OUT, mill["id"], {"mill_id": mill["id"], "source": "nws", "kind": "weather_alerts",
                            "ts": r["ts"], "ingest_ts": r.get("ingest_ts"), "alerts": alerts}


def usgs(r):
    if r.get("parameter_code") != "00065":
        return
    try:
        stage = float(r["value"]) * TO_FT.get((r.get("unit_of_measure") or "ft").lower(), 1.0)
    except (TypeError, ValueError):
        return
    # nearest mill wins if a gauge sits inside two mills' search radius
    mill = min(CFG["mills"], key=lambda m: km(m["lat"], m["lon"], r["lat"], r["lon"]))
    dist = km(mill["lat"], mill["lon"], r["lat"], r["lon"])
    if dist > CFG.get("gauge_radius_km", 40) * 1.5:
        return
    yield OUT, mill["id"], {"mill_id": mill["id"], "source": "usgs", "kind": "river_stage",
                            "ts": ms(r["time"]), "ingest_ts": r.get("ingest_ts"),
                            "gauge_id": r["monitoring_location_id"],
                            "gauge_name": r.get("monitoring_location_name"),
                            "stage_ft": round(stage, 2), "lat": r["lat"], "lon": r["lon"],
                            "dist_km": round(dist, 1), "backfill": r.get("backfill", False)}


def fn(r):
    if "alerts" in r:
        yield from nws(r)
    elif "monitoring_location_id" in r:
        yield from usgs(r)


if __name__ == "__main__":
    run_transform("mill-join", "mill-join", INS, [OUT], fn, from_latest=False)

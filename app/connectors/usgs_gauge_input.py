"""Input connector: USGS river gauges near each mill -> Kafka.

Uses the USGS Water Data OGC API (api.waterdata.usgs.gov), the replacement
for the legacy waterservices.usgs.gov /nwis/iv service:
  https://api.waterdata.usgs.gov/docs/ogcapi/

  start-up  latest-continuous?bbox=<mill box>&parameter_code=00065
            finds every gauge reporting gage height (ft) near each mill,
            then continuous?monitoring_location_id=..&time=<last 24 h>
            backfills a day of readings so rate-of-rise works immediately
  steady    latest-continuous?bbox=... every USGS_POLL_S (gauges report
            every 15 min, usually transmitted hourly)

Each reading goes to `usgs.gauges.raw` as USGS sends it (its own field names,
ids like USGS-02489500, value as text, ISO time), keyed by gauge id. Readings
already sent are skipped, so polling faster than the gauges update is harmless.

Without a key USGS allows only a few requests an hour; set USGS_API_KEY
(free at https://api.waterdata.usgs.gov/signup) for anything beyond a
quick run. On Condense this is a custom input connector from Applications.
"""
import os
import re
import time
from datetime import datetime, timedelta, timezone

from common import Metrics, dumps, ensure_topics, producer, running
from mills import bbox, get_json, km, load

BASE = (os.getenv("USGS_BASE_URL") or "https://api.waterdata.usgs.gov/ogcapi/v0").rstrip("/")
KEY = (os.getenv("USGS_API_KEY") or "")
POLL_S = float((os.getenv("USGS_POLL_S") or "900"))
MAX_GAUGES = int((os.getenv("USGS_MAX_GAUGES_PER_MILL") or "3"))
BACKFILL_H = float((os.getenv("USGS_BACKFILL_H") or "26"))
# Gauges at locks and dams read the pool, which jumps by feet whenever the
# lock or gates are operated; that is not a flood signal, so skip them.
SKIP = re.compile(os.getenv("USGS_SKIP_NAMES") or r"\b(lock|dam)\b", re.I)
PARAM = "00065"   # gage height, feet
OUT = (os.getenv("OUTPUT_TOPIC") or "usgs.gauges.raw")
HDR = {"X-Api-Key": KEY} if KEY else {}


def items(collection, **params):
    params.setdefault("f", "json")
    return get_json(f"{BASE}/collections/{collection}/items", params, HDR).get("features", [])


def discover(cfg):
    """mill id -> [(gauge id, name, lat, lon)], nearest first."""
    out, radius = {}, cfg.get("gauge_radius_km", 40)
    for mill in cfg["mills"]:
        try:
            feats = items("latest-continuous", bbox=",".join(map(str, bbox(mill["lat"], mill["lon"], radius))),
                          parameter_code=PARAM, limit=100)
        except Exception as e:
            print(f"[usgs-input] discover {mill['id']}: {e}", flush=True)
            feats = []
        found = {}
        for f in feats:
            gid = f["properties"]["monitoring_location_id"]
            lon, lat = (f.get("geometry") or {}).get("coordinates", [None, None])[:2]
            if lat is None:
                continue
            found[gid] = (gid, lat, lon, km(mill["lat"], mill["lon"], lat, lon))
        near = sorted(found.values(), key=lambda g: g[3])
        gauges = []
        for gid, lat, lon, _ in near:
            if len(gauges) >= MAX_GAUGES:
                break
            name = gid
            try:
                loc = get_json(f"{BASE}/collections/monitoring-locations/items/{gid}", {"f": "json"}, HDR)
                name = loc.get("properties", {}).get("monitoring_location_name") or gid
            except Exception:
                pass
            if SKIP.search(name):
                print(f"[usgs-input] {mill['id']}: skipping {name} (lock/dam gauges jump when operated)", flush=True)
                continue
            gauges.append((gid, name, lat, lon))
        out[mill["id"]] = gauges
        print(f"[usgs-input] {mill['id']}: {[g[1] for g in gauges] or 'no gauges in range'}", flush=True)
    return out


def main():
    cfg = load()
    ensure_topics([OUT])
    prod = producer()
    m = Metrics("usgs-input", prod)
    m.extra = {"source": BASE}
    gauges = discover(cfg)
    meta = {g[0]: (mid, g) for mid, gs in gauges.items() for g in gs}
    m.extra["gauges"] = len(meta)
    last = {}   # gauge -> last time sent

    def send(props, gid, backfill=False):
        mid, (_, name, lat, lon) = meta[gid]
        t = props.get("time")
        if t is None or props.get("value") is None or (gid in last and t <= last[gid]):
            return 0
        last[gid] = t
        rec = {**{k: props.get(k) for k in ("monitoring_location_id", "parameter_code", "time",
                                            "value", "unit_of_measure", "approval_status")},
               "monitoring_location_name": name, "lat": lat, "lon": lon,
               "site_hint": mid, "backfill": backfill, "ingest_ts": int(time.time() * 1000)}
        prod.produce(OUT, dumps(rec), key=gid)
        return 1

    # one day of history so the risk stage can measure rise from the first minute
    end = datetime.now(timezone.utc)
    span = f"{(end - timedelta(hours=BACKFILL_H)).strftime('%Y-%m-%dT%H:%M:%SZ')}/{end.strftime('%Y-%m-%dT%H:%M:%SZ')}"
    for gid in meta:
        try:
            feats = items("continuous", monitoring_location_id=gid, parameter_code=PARAM,
                          time=span, limit=5000, skipGeometry="true", sortby="time")
            n = sum(send(f["properties"], gid, True) for f in feats)
            m.tick(len(feats), n)
        except Exception as e:
            print(f"[usgs-input] backfill {gid}: {e}", flush=True)
        prod.poll(0)
    print(f"[usgs-input] {len(meta)} gauges, polling every {POLL_S:.0f}s", flush=True)

    radius = cfg.get("gauge_radius_km", 40)
    while running():
        t0 = time.time()
        for mill in cfg["mills"]:
            if not gauges.get(mill["id"]):
                continue
            try:
                feats = items("latest-continuous", bbox=",".join(map(str, bbox(mill["lat"], mill["lon"], radius))),
                              parameter_code=PARAM, limit=100)
                n = sum(send(f["properties"], f["properties"]["monitoring_location_id"])
                        for f in feats if f["properties"].get("monitoring_location_id") in meta)
                m.tick(len(feats), n)
            except Exception as e:
                print(f"[usgs-input] poll {mill['id']}: {e}", flush=True)
            prod.poll(0)
        while running() and time.time() - t0 < POLL_S:
            m.tick()
            time.sleep(0.5)
    prod.flush(5)


if __name__ == "__main__":
    main()

"""Input connector: NWS active alerts for each mill -> Kafka.

Polls the National Weather Service alerts API (api.weather.gov, public, no
key) once per mill with that mill's coordinates, so every warning, watch and
advisory whose area covers the mill comes back:
  GET /alerts/active?point=<lat>,<lon>
Docs: https://www.weather.gov/documentation/services-web-api

One record per mill per poll goes to `nws.alerts.raw`, keyed by mill id. It
carries the full current set of alerts (an empty list means all clear), so a
downstream stage can tell when an alert has ended without tracking expiry.

On Condense this is a custom input connector published from Applications (or
the prebuilt HTTP/REST poller if your workspace has one); it reads only env vars.
"""
import os
import time
from datetime import datetime, timezone

from common import Metrics, dumps, ensure_topics, producer, running
from mills import get_json, load

BASE = os.getenv("NWS_BASE_URL", "https://api.weather.gov").rstrip("/")
POLL_S = float(os.getenv("NWS_POLL_S", "120"))
OUT = os.getenv("OUTPUT_TOPIC", "nws.alerts.raw")
KEEP = ["id", "event", "severity", "urgency", "certainty", "headline", "areaDesc",
        "onset", "effective", "expires", "ends", "senderName", "messageType", "status"]


def iso_ms(s):
    try:
        return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000)
    except (AttributeError, ValueError):
        return int(time.time() * 1000)


def main():
    cfg = load()
    ensure_topics([OUT])
    prod = producer()
    m = Metrics("nws-input", prod)
    m.extra = {"source": BASE, "sites": len(cfg["mills"])}
    print(f"[nws-input] {BASE} -> {OUT}, {len(cfg['mills'])} mills every {POLL_S:.0f}s", flush=True)
    gap = POLL_S / max(1, len(cfg["mills"]))   # spread requests across the interval
    while running():
        for mill in cfg["mills"]:
            if not running():
                break
            t0 = time.time()
            try:
                fc = get_json(f"{BASE}/alerts/active",
                              {"point": f"{mill['lat']:.4f},{mill['lon']:.4f}"})
                alerts = [{k: f["properties"].get(k) for k in KEEP}
                          for f in fc.get("features", [])
                          if f["properties"].get("status", "Actual") == "Actual"]
                rec = {"site_id": mill["id"], "source": "api.weather.gov",
                       "updated": fc.get("updated"), "ts": iso_ms(fc.get("updated")),
                       "ingest_ts": int(time.time() * 1000), "alerts": alerts}
                prod.produce(OUT, dumps(rec), key=mill["id"])
                m.tick(1, 1)
            except Exception as e:  # network blips must not kill the connector
                print(f"[nws-input] {mill['id']}: {e}", flush=True)
                m.tick(1, 0)
            prod.poll(0)
            time.sleep(max(0.0, gap - (time.time() - t0)))
    prod.flush(5)


if __name__ == "__main__":
    main()

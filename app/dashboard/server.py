"""Output side: consume the risk topics and stream them to a browser.

In a Condense deployment this is just another consumer of the workspace's
Kafka topics (or an HTTP output connector feeding your own app).
"""
import asyncio
import json
import os
import threading
import time
import uuid
from collections import deque
from pathlib import Path

from aiohttp import web

from common import consumer, ensure_topics, running
from mills import load

TOPICS = ["mill.risk", "mill.alerts", "condense.metrics"]
SOURCE_LABEL = (os.getenv("SOURCE_LABEL") or "LIVE: NWS + USGS public feeds")
STATIC = Path(__file__).parent / "static"
CFG = load()
MILLS = [{k: m.get(k) for k in ("id", "name", "state", "lat", "lon", "type", "river", "label")} for m in CFG["mills"]]

lock = threading.Lock()
S = {"risk": {}, "metrics": {}, "feed": deque(maxlen=40), "raised": 0, "best_lead_h": None,
     "started": time.time()}


def consume_loop():
    ensure_topics(TOPICS)
    cons = consumer(f"dashboard-{uuid.uuid4().hex[:8]}", TOPICS, from_latest=False)
    while running():
        batch = cons.consume(500, timeout=0.2)
        with lock:
            for m in batch:
                if m.error():
                    continue
                try:
                    r = json.loads(m.value())
                except ValueError:
                    continue
                t = m.topic()
                if t == "mill.risk":
                    old = S["risk"].get(r["mill_id"])
                    if not old or r["ts"] >= old["ts"]:
                        S["risk"][r["mill_id"]] = r
                elif t == "mill.alerts":
                    S["feed"].appendleft(r)
                    if r["state"] == "raised":
                        S["raised"] += 1
                        if r.get("lead_h") and (S["best_lead_h"] or 0) < r["lead_h"]:
                            S["best_lead_h"] = r["lead_h"]
                elif t == "condense.metrics":
                    S["metrics"][r["stage"]] = r
    cons.close()


def snapshot():
    with lock:
        risk = dict(S["risk"])
        return {"ts": int(time.time() * 1000), "source": SOURCE_LABEL, "mills": MILLS,
                "risk": risk, "metrics": dict(S["metrics"]), "feed": list(S["feed"])[:30],
                "raised": S["raised"], "best_lead_h": S["best_lead_h"],
                "data_ts": max((r["ts"] for r in risk.values()), default=None)}


async def events(request):
    resp = web.StreamResponse(headers={"Content-Type": "text/event-stream", "Cache-Control": "no-cache",
                                       "X-Accel-Buffering": "no"})  # stop proxies buffering the stream
    await resp.prepare(request)
    try:
        while True:
            await resp.write(b"data: " + json.dumps(snapshot(), separators=(",", ":")).encode() + b"\n\n")
            await asyncio.sleep(1)
    except (ConnectionResetError, asyncio.CancelledError):
        pass
    return resp


async def state(request):
    return web.json_response(snapshot())


async def index(request):
    return web.FileResponse(STATIC / "index.html")


def main():
    threading.Thread(target=consume_loop, daemon=True).start()
    app = web.Application()
    app.add_routes([web.get("/", index), web.get("/events", events),
                    web.get("/api/state", state), web.static("/static", STATIC)])
    port = int(os.getenv("PORT") or "8080")
    # bind every interface so the platform's ingress can reach the page
    web.run_app(app, host="0.0.0.0", port=port,
                print=lambda *_: print(f"[dashboard] listening on 0.0.0.0:{port}", flush=True))


if __name__ == "__main__":
    main()

"""Mill registry shared by every stage: config/mills.json plus geo helpers."""
import json
import math
import os
import urllib.parse
import urllib.request

PATH = os.getenv("MILLS_FILE", "/config/mills.json")


def load():
    with open(PATH) as f:
        cfg = json.load(f)
    cfg["by_id"] = {m["id"]: m for m in cfg["mills"]}
    return cfg


def km(lat1, lon1, lat2, lon2):
    p = math.pi / 180
    a = (math.sin((lat2 - lat1) * p / 2) ** 2 +
         math.cos(lat1 * p) * math.cos(lat2 * p) * math.sin((lon2 - lon1) * p / 2) ** 2)
    return 12742 * math.asin(math.sqrt(a))


def bbox(lat, lon, radius_km):
    dlat = radius_km / 111.0
    dlon = radius_km / (111.0 * max(0.2, math.cos(lat * math.pi / 180)))
    return [round(lon - dlon, 4), round(lat - dlat, 4), round(lon + dlon, 4), round(lat + dlat, 4)]


# Public APIs ask automated clients to identify themselves. Keep it generic;
# set HTTP_USER_AGENT to your own contact string for production use.
UA = os.getenv("HTTP_USER_AGENT", "condense-mill-risk-demo/1.0")


def get_json(url, params=None, headers=None, timeout=30):
    if url.startswith("sim://"):          # storm scenario, answered in-process
        import scenario
        return scenario.handle(url, {k: str(v) for k, v in (params or {}).items()})
    if params:
        url += ("&" if "?" in url else "?") + urllib.parse.urlencode(params, safe=",/:")
    h = {"User-Agent": UA, "Accept": "application/geo+json, application/json"}
    h.update(headers or {})
    with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=timeout) as r:
        return json.loads(r.read())

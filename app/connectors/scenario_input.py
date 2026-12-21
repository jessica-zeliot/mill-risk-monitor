"""Input connector: storm scenario replay (no internet needed).

Runs the NWS and USGS connectors unchanged, side by side, against the
in-process scenario in scenario.py instead of the public APIs. Use it for a
rehearsed demo: within about a minute a hurricane threatens the Gulf mills,
and over the next ten minutes rivers rise past flood stage and recede. The
48-hour storm cycle runs at SIM_SPEED (default 240x) and repeats.

Every record is marked simulated (gauge ids contain SIM, names and alert
headlines say so). On Condense, deploy this in place of the two live
connectors, or alongside them in a second workspace.
"""
import os
import threading

os.environ["NWS_BASE_URL"] = "sim://nws"
os.environ["USGS_BASE_URL"] = "sim://usgs/ogcapi/v0"
speed = float(os.getenv("SIM_SPEED", "240"))
# poll every 15 scenario-minutes, like the real gauges report
os.environ.setdefault("NWS_POLL_S", str(max(2.0, 900 / speed)))
os.environ.setdefault("USGS_POLL_S", str(max(2.0, 900 / speed)))

import scenario  # noqa: E402  (fixes the scenario clock before the connectors start)
from connectors import nws_alerts_input, usgs_gauge_input  # noqa: E402

if __name__ == "__main__":
    t = threading.Thread(target=usgs_gauge_input.main, daemon=True)
    t.start()
    nws_alerts_input.main()
    t.join(5)

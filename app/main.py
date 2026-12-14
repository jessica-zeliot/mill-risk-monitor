"""One image, one Condense application per role.

Condense builds a custom application from a Git repo. Publish this repo once
per role below and set APP in that application's ENVs panel:

  APP=nws-input       Input connector   NWS alerts at each mill  -> nws.alerts.raw
  APP=usgs-input      Input connector   USGS river gauges        -> usgs.gauges.raw
  APP=scenario-input  Input connector   storm replay of both     -> both raw topics
  APP=mill-join       Transform         both raw topics          -> mill.signals
  APP=risk            Transform         mill.signals             -> mill.risk, mill.alerts
  APP=dashboard       Output connector  mill.risk, mill.alerts   -> web page on :8080
                                        (enable Expose HTTP(s) Server)
"""
import os
import runpy
import sys

ROLES = {
    "nws-input": "connectors.nws_alerts_input",
    "usgs-input": "connectors.usgs_gauge_input",
    "scenario-input": "connectors.scenario_input",
    "mill-join": "transforms.mill_join",
    "risk": "transforms.risk_score",
    "dashboard": "dashboard.server",
}

if __name__ == "__main__":
    role = os.getenv("APP") or (sys.argv[1] if len(sys.argv) > 1 else "")
    if role not in ROLES:
        sys.exit(f"Set APP to one of: {', '.join(ROLES)}")
    print(f"[main] starting {role}", flush=True)
    runpy.run_module(ROLES[role], run_name="__main__")

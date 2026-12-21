# Mill downtime risk monitor on Condense

Watches every International Paper mill in the US for the two things that most
often stop a mill from outside its fence: severe weather and rising rivers.
Live National Weather Service alerts and USGS river gauges stream into
Condense, one transform maps both agencies' data onto each mill, and a second
scores each mill's downtime risk from 0 to 100 with the reasons behind it. A
map page shows the mills by risk and raises an alert when a mill reaches High.

```
NWS alerts API ──► nws-input ──► nws.alerts.raw ──┐
                                                  ├─► mill-join ──► mill.signals ──► risk ──┬─► mill.risk ───┐
USGS Water Data ─► usgs-input ─► usgs.gauges.raw ─┘   (transform)                 (transform)└─► mill.alerts ─┴─► dashboard (map page)
```

For a rehearsed demo, `scenario-input` replaces both input connectors and
plays a 48-hour storm in 12 minutes: a hurricane threatens Pensacola and
Bogalusa, an ice storm hits Valliant, a winter storm hits Cedar Rapids, and
rivers climb past flood stage before receding. Everything it produces is
labelled simulated.

## Build it in Condense

Condense has no prebuilt connector for weather or river APIs, so these are
custom applications built in Condense from this repository. One repository,
one image: the `APP` env var picks the role (see `app/main.py`). You publish
three applications, one per Condense type, and deploy them several times with
different ENVs.

### 1. Workspace

Use a workspace with a deployed environment (for example a new one called
`Mill Risk`). If **+ Add Connector** is greyed out, the workspace has no
environment yet.

### 2. Create and publish the three applications

For each row: **Applications → Create Application**, connect GitHub and pick
this repository and branch `main`, fill **Application Info**, then
**Develop Application → Build Application → Publish Application**.

| Application name | Publish as | Version |
|---|---|---|
| `mill-risk-input` | Input Connector | v1 |
| `mill-risk-transform` | Transform | v1 |
| `mill-risk-dashboard` | Output Connector | v1, and turn on **Expose HTTP(s) Server**, port 8080 |

The Dockerfile at the repository root builds all three. In the IDE you can
test a role before publishing: set `APP` in the ENVs panel and use **Test Your
Application**.

**ENVs.** `env_variables.json` at the repository root declares every ENV the
three applications read, with its type, whether it is required, its default
and what it does; Condense shows these in the deployment form. Every role
needs `APP` and the workspace Kafka settings `KAFKA_BROKERS`,
`KAFKA_USERNAME` and `KAFKA_PASSWORD` (SCRAM-SHA-512 over SASL_PLAINTEXT
unless `KAFKA_SECURITY_PROTOCOL` / `KAFKA_SASL_MECHANISM` say otherwise).
`KAFKA_BOOTSTRAP` and `KAFKA_SASL_*` still work for local runs. An ENV left
empty falls back to its default.

### 3. Deploy the pipeline

Deploy in this order. Each line is one deployment with these ENVs.

**Inputs** (Connectors → Custom → `mill-risk-input` → Input):

| Deployment | ENVs |
|---|---|
| NWS alerts (live) | `APP=nws-input`, `OUTPUT_TOPIC=nws.alerts.raw`, optional `HTTP_USER_AGENT=<your app name and contact email>` |
| USGS gauges (live) | `APP=usgs-input`, `OUTPUT_TOPIC=usgs.gauges.raw`, `USGS_API_KEY=<free key>` |
| *or* Storm scenario | `APP=scenario-input` (writes both raw topics; `SIM_SPEED=240` by default) |

Get a free USGS key at https://api.waterdata.usgs.gov/signup. Without one,
USGS allows only a few requests an hour, and this connector makes about 60.
NWS needs no key.

**Transforms** (pipeline editor → Add Transform → Custom → `mill-risk-transform`):

| Deployment | ENVs |
|---|---|
| Mill join | `APP=mill-join`, `INPUT_TOPICS=nws.alerts.raw,usgs.gauges.raw`, `OUTPUT_TOPIC=mill.signals` |
| Risk score | `APP=risk`, `INPUT_TOPIC=mill.signals`, `RISK_TOPIC=mill.risk`, `ALERT_TOPIC=mill.alerts` |

**Output** (Connectors → Custom → `mill-risk-dashboard` → Output):
`APP=dashboard`, `SOURCE_LABEL=LIVE: NWS + USGS public feeds` (or
`SIMULATED: storm scenario replay` with the scenario input). Open the URL
Condense gives the exposed HTTP server.

Every stage also writes its message rate to `condense.metrics`, which the
page draws as the pipeline strip along the top. Condense's own pipeline view
shows the same flow.

### Settings worth knowing

| ENV | Role | Default | What it does |
|---|---|---|---|
| `NWS_POLL_S` | nws-input | 120 | seconds between full sweeps of all mills |
| `USGS_POLL_S` | usgs-input | 900 | seconds between gauge polls (gauges report every 15 min) |
| `USGS_MAX_GAUGES_PER_MILL` | usgs-input | 3 | nearest gauges kept per mill |
| `USGS_SKIP_NAMES` | usgs-input | `\b(lock\|dam)\b` | regex of gauge names to skip; lock and dam gauges jump when operated, which is not a flood signal |
| `SIM_SPEED` | scenario-input | 240 | scenario clock speed; 240 runs the 48-hour cycle in 12 minutes |
| `SIM_START_H` | scenario-input | 0 | start partway into the storm, for example 8 for warnings already up |

## How risk is scored

* **Weather**: points for the worst NWS alert covering the mill, for example
  Hurricane Warning 70, Ice Storm Warning 55, Flood Warning 50, Winter Storm
  Warning 35, Flood Watch 25 (full table in `app/transforms/risk_score.py`;
  anything else scores by NWS severity). +5 for each extra alert. Why these
  matter to a mill: power and steam loss, wood and chemical deliveries cut
  off, flooded wood yards and effluent systems, frozen process water.
* **River**: the nearest USGS gauges' rise over 24 h (1.5 ft → 10 up to
  8 ft → 45) plus 10 for 2 ft in 6 h. If `config/mills.json` pins a gauge's
  NWS flood stage, being above it scores 60 and within 2 ft scores 40.
* **Total**: the larger of the two plus half the smaller, capped at 100.
  Levels: Low under 25, Elevated 25-49, High 50-74, Severe 75+.
* **Alert**: `mill.alerts` gets `raised` when a mill reaches High, with the
  hours until the earliest alert's onset (the warning's lead time), and
  `cleared` when it falls below Elevated.

These weights are a demo starting point, not a calibrated model; the point is
that changing them is a one-file edit and a rebuild in Condense.

## Mills

`config/mills.json` lists 14 US mills from public sources, checked December
2026: Bogalusa LA, Pensacola (Cantonment) FL, Cedar Rapids IA, Henderson KY,
Mansfield LA, Maysville KY, Pine Hill AL, Prattville AL, Riverdale (Selma) AL,
Rome GA, Springfield OR, Valliant OK, Vicksburg MS, and Reading PA (from the
2025 DS Smith acquisition). Coordinates are approximate, to about 2 km. Mills
closed in 2025 (Red River, Savannah, Riceboro) and those sold with the Global
Cellulose Fibers business are left out. Edit the file to add a site; every
stage reads it at start-up.

## Files

```
Dockerfile                    one image for all roles
env_variables.json            ENVs declared for Condense's deployment form
app/main.py                   APP=<role> dispatcher
app/connectors/nws_alerts_input.py    api.weather.gov /alerts/active?point=
app/connectors/usgs_gauge_input.py    api.waterdata.usgs.gov OGC API (latest-continuous, continuous)
app/connectors/scenario_input.py      both connectors against the storm scenario
app/scenario.py               in-process stand-in for both APIs (scripted storm)
app/transforms/mill_join.py   two schemas -> one mill-keyed stream
app/transforms/risk_score.py  scoring + raise/clear alerts
app/dashboard/                map page (server.py + static/index.html)
app/common.py, app/mills.py   Kafka helpers, mill registry, HTTP helper
config/mills.json             mills, gauge search radius, pinned flood stages
```

## Data and licences

Weather alerts: National Weather Service API, public domain
(https://www.weather.gov/documentation/services-web-api). River gauges: USGS
Water Data OGC API, public domain (https://api.waterdata.usgs.gov/docs/ogcapi/),
which replaces the legacy waterservices.usgs.gov service due to be retired in
early 2027. Map tiles © OpenStreetMap contributors (tile.openstreetmap.org, no key needed), darkened in CSS. Leaflet 1.9.4
(BSD-2) is bundled under `app/dashboard/static/vendor/`. Not affiliated with
International Paper.

## How it was tested

The full pipeline (scenario connector, both transforms and the map page) ran
against a local Kafka broker through two complete storm cycles. Hurricane
risk at Pensacola and Bogalusa was raised 12 to 13 scenario-hours before the
storm's onset, Pensacola peaked at 100 when the Escambia passed flood stage,
and every alert cleared as the rivers receded. The live NWS and USGS
connectors could not be run from the build environment, which blocks those
hosts, so their first live run will be in Condense. Watch their logs on the
first deploy.

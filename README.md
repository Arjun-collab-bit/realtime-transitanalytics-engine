# Real-Time Public Transport Analytics — Phase 3 Implementation

Serving layer, live GIS dashboard, automated alerting and deployment for the
streaming transit pipeline designed in Phases 1 and 2 (Data Engineering,
DLMDSEDE02). Everything in this folder runs locally with one command.

## What runs

```
 simulator ──► Kafka (Redpanda) ──► stream processor ──► Redis hot cache ──► API ──► WebSocket ──► dashboard
 300 buses      positions topic      map matching,        (live state,        FastAPI   0.5 s frames   MapLibre + deck.gl
 40 routes      6 partitions         delay, rules,         pub/sub)           REST      JWT            live map, KPIs,
 1 Hz GPS                            z-score               ClickHouse ◄────── history   rate limit     drill-down
                                        │                  (history)
                                        └──► alerts topic ──► alert dispatcher ──► Slack / PagerDuty / webhook / dashboard
                                                             Redis dedupe + 15 min cooldown
 Prometheus scrapes every service ──► Grafana "Transit Pipeline" dashboard
```

| Service | Folder | Role |
|---|---|---|
| simulator | `services/simulator` | Synthetic fleet on a 40-route Berlin network. Publishes one GPS ping per bus per second and injects late departures, breakdowns, long dwells, detours, signal loss, malformed and duplicate messages. |
| processor | `services/processor` + `common/transit_common/engine.py` | Local stand-in for the Phase 2 Flink job. Validates every event, map-matches GPS onto the route, computes delay against the schedule, evaluates the alert rules and the z-score anomaly check, writes Redis + ClickHouse, emits alerts. |
| api | `services/api` | FastAPI: JWT login, REST history endpoints, WebSocket live feed, Redis sliding-window rate limiter, Redis query cache, `/metrics`, `/docs`. Also serves the dashboard. |
| dispatcher | `services/dispatcher` | Consumes alerts, deduplicates, applies the 15-minute cooldown, routes by severity to Slack / PagerDuty / webhook / dashboard. |
| dashboard | `dashboard/` | Live fleet map (WebGL), status colours, segment congestion, delay heatmap, on-time gauge, route table, alert feed, vehicle drill-down with stringline and stop delay histogram. |
| monitoring | `monitoring/` | Prometheus scrape config and SRE alert rules, Grafana dashboard provisioned automatically. |
| deploy | `deploy/`, `.github/workflows/ci.yml` | Kubernetes manifests (Kustomize), KEDA autoscalers, Strimzi Kafka, ArgoCD application, CI/CD pipeline. |

## Requirements

* Docker Desktop (or Docker Engine + Compose v2) with **at least 4 GB memory** for the VM
* Free ports: 8000, 8123, 6379, 19092, 9090, 3000
* Internet access in the browser (the base map and deck.gl load from a CDN)
* For tests on the host: Python 3.11

## Run it

```bash
cp .env.example .env
docker compose up -d --build
```

First start downloads about 2 GB of images. After ~1 minute:

| What | Where |
|---|---|
| Live dashboard | http://localhost:8000 — sign in as `dispatcher` / `dispatcher123` |
| API docs (OpenAPI / Swagger) | http://localhost:8000/docs |
| Grafana | http://localhost:3000 (`admin` / `admin`), folder *Transit* |
| Prometheus | http://localhost:9090 (Status → Rules for platform alerts) |

Stop with `docker compose down` (add `-v` to delete the data volumes).

### Use the API directly

```bash
TOKEN=$(curl -s -X POST localhost:8000/api/v1/auth/token -d 'username=dispatcher&password=dispatcher123' | python3 -c 'import sys,json;print(json.load(sys.stdin)["access_token"])')
curl -s -H "Authorization: Bearer $TOKEN" localhost:8000/api/v1/network/performance | python3 -m json.tool | head -30
```

| Endpoint | Source | Purpose |
|---|---|---|
| `POST /api/v1/auth/token` | — | Login, returns a JWT (1 h) |
| `GET /api/v1/routes`, `/spatial/shapes/{route}` | network | Routes, GeoJSON line + stops |
| `GET /api/v1/vehicles`, `/fleet/status` | Redis | Live state of every bus |
| `GET /api/v1/routes/{route}/performance` | ClickHouse | On-time %, average / p90 delay over a window |
| `GET /api/v1/network/performance` | ClickHouse | The same for every route |
| `GET /api/v1/segments/congestion` | ClickHouse | Average speed per stop-to-stop segment (10 min) |
| `GET /api/v1/routes/{route}/stringline` | ClickHouse | Time–distance diagram, actual vs scheduled |
| `GET /api/v1/stops/{stop}/delay-distribution` | ClickHouse | Delay histogram at a stop (24 h) |
| `GET /api/v1/vehicles/{id}/trace` | ClickHouse | A bus's path and delays |
| `GET /api/v1/alerts/recent`, `/alerts` | Redis / ClickHouse | Recent and historical alerts |
| `WS /ws/live/{route or all}?token=` | Redis pub/sub | Live positions, one frame every 0.5 s |
| `WS /ws/alerts?token=` | Redis pub/sub | Alerts as they are dispatched |

## Alert rules

| Incident | Trigger | Severity → channels |
|---|---|---|
| Severe delay | delay > 10 min on 3 consecutive pings | HIGH → Slack, dashboard |
| Off-route | > 200 m from the route on 3 consecutive pings | CRITICAL → PagerDuty, Slack, dashboard |
| Excessive dwell | stationary inside a stop geofence > 5 min | MEDIUM → webhook, dashboard |
| Signal loss | no ping for > 5 min during a trip | HIGH → Slack, dashboard |
| Bus bunching | scheduled-time gap to the bus ahead < 90 s | MEDIUM → webhook, dashboard |
| Delay anomaly | z-score > 3 against the route / segment / hour baseline | HIGH → Slack, dashboard |

Thresholds are environment variables (`.env`). Without `SLACK_WEBHOOK_URL`,
`PAGERDUTY_ROUTING_KEY` or `OPS_WEBHOOK_URL` the dispatcher logs what it would
send (`docker compose logs -f dispatcher`), so no accounts are needed.

## Failure handling and data integrity

| Risk | How it is handled | Where |
|---|---|---|
| Malformed / invalid message | Pydantic schema validation; rejected messages go to `transit.rt.dead_letter` with the reason | `models.py`, processor |
| Duplicate delivery (producer retry, replay) | Idempotent producer (`acks=all`); per-vehicle sequence numbers drop duplicates; ClickHouse `ReplacingMergeTree` keyed on `event_id` | engine, `init.sql` |
| Out-of-order events | Event-time checks per vehicle (older pings dropped and counted) | engine |
| Processor crash | Offsets committed only after Redis, ClickHouse and Kafka writes succeed; replay into idempotent sinks; state restored from a Redis checkpoint | processor |
| ClickHouse outage | Rows spooled to a local file and replayed when it returns; the live map keeps working | processor |
| ClickHouse power loss | `fsync_after_insert`: an insert is acknowledged only once it is on disk | `init.sql` |
| Redis outage | Broadcaster reconnects; rate limiter fails open; query cache falls back to ClickHouse | api |
| Alert replay / dispatcher crash | Deterministic alert ids; `alert:sent` marker written after delivery; cooldown key holds the alert id, so a replay of the claiming alert is still delivered; PagerDuty `dedup_key` | dispatcher |
| Notification sink down | 3 retries with backoff, then parked in Redis `alerts:failed` | dispatcher |
| Slow WebSocket client | Bounded queue, oldest frame dropped, client closed after repeated drops | broadcaster |
| Abuse / overload | JWT on REST and WebSocket upgrade, Redis sliding-window rate limit (429 + Retry-After), max routes per socket | api |

## Tests

```bash
python3.11 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
.venv/bin/pytest                                  # 47 unit tests, no Docker needed
.venv/bin/python scripts/smoke_test.py            # 15 end-to-end checks on the running stack
.venv/bin/python scripts/failure_drills.py        # 5 chaos drills, writes results/failure_drills.json
```

Load test (the stack must be running). All virtual users share one account and
one IP, so raise the per-user rate limit for the run:

```bash
RATE_LIMIT_PER_MIN=1000000 docker compose up -d api
.venv/bin/locust -f tests/load/locustfile.py --host http://localhost:8000 --headless -u 200 -r 20 -t 2m --csv results/load
docker compose up -d api                          # back to the normal limit
```

## Measured results

Measured on a MacBook (8 GB RAM, Docker VM 3.8 GB, everything including the
load generator on the same machine), 300 buses at 1 Hz. Raw files are in `results/`.

**End-to-end checks** (`results/smoke_test.txt`): 15/15 passed — auth
accepted and rejected, live cache fresh (< 1 s), WebSocket push, ClickHouse
history, congestion, stringline, alerts, no duplicate notifications, no
duplicate rows, rate limit 429 after 120 requests/min.

**Load test** (`results/load_200users_stats.csv`), 200 concurrent clients for 2 min
(180 riders on one route, 20 dispatchers on the whole fleet polling analytics):

| Metric | p50 | p95 | p99 |
|---|---|---|---|
| Update age: GPS event → client browser (includes 0.5 s broadcast tick) | 0.54 s | 0.95 s | 1.5 s |
| `GET /routes/{id}/performance` | 14 ms | 660 ms | 1.5 s |
| `GET /network/performance` | 11 ms | 850 ms | 1.5 s |

23,441 requests, 4 failures (0.02 %, connection closed by keep-alive timeout;
the keep-alive was raised to 75 s afterwards). The < 2 s end-to-end latency
target holds at p99 for this load. Larger loads were limited by the laptop
(Docker VM memory), not measured here.

**Failure drills** (`results/failure_drills.json`). For each drill every valid
event Kafka holds for the window is compared with ClickHouse:

| Drill | Recovery | Events in Kafka | In ClickHouse | Missing | Duplicates |
|---|---|---|---|---|---|
| Processor killed (SIGKILL), down 20 s | fresh 3.1 s after restart | 13,200 | 13,200 | 0 | 0 |
| ClickHouse stopped 45 s | live map stayed fresh (0.14 s old) during the outage; spool replayed | 24,480 | 24,480 | 0 | 0 |
| Redis restarted | fresh 0.1 s after restart | 4,470 | 4,470 | 0 | 0 |
| Kafka broker restarted | fresh immediately after restart | 5,958 | 5,958 | 0 | 0 |
| Dispatcher killed, down 30 s | — | alerts replayed | — | — | 0 notifications sent twice |

Problems found and fixed while testing (kept here because they shaped the design):

* A forced Docker VM kill left ClickHouse with empty, already-acknowledged
  parts → enabled `fsync_after_insert`.
* During a ClickHouse outage every batch waited for retries and the live map
  went 4.7 s stale → circuit breaker; then the ClickHouse write moved to a
  separate task so slow inserts never delay the live path.
* Forwarding every Redis message to every socket overloaded the API at 500
  clients → per-tick coalesced frames built once and shared by all clients,
  plus a Redis cache with single-flight for OLAP queries.
* 300 buses on 6 routes produced constant bunching alerts (40 s headways) →
  40-route network with realistic 8-minute headways.

## Deploying to Kubernetes

The manifests in `deploy/k8s` are written for a cluster with the Strimzi,
Altinity ClickHouse and KEDA operators and an NGINX ingress. They render with
`kubectl kustomize deploy/k8s/overlays/production` (checked in CI) but have
**not been deployed to a real cluster** as part of this project.

* `base/` — namespaces, config, API (2+ replicas, probes, PDB, ingress with
  long WebSocket timeouts, non-root read-only containers), processor,
  dispatcher, simulator, KEDA scalers (Kafka lag for processor and dispatcher,
  WebSocket connections for the API)
* `infra/` — Kafka (3 brokers, KRaft, `min.insync.replicas=2`), topics, Redis, ClickHouse
* `overlays/production` — image tag written by CI; ArgoCD (`deploy/argocd-application.yaml`) syncs it

CI (`.github/workflows/ci.yml`): lint + unit tests → full Docker Compose stack
+ smoke test → image build, push to GHCR and Trivy scan → GitOps tag update.

## Differences from the Phase 1–3 design documents

* **Stream processing runs in a Python service, not Apache Flink.** It keeps
  the same contract (keyed per-vehicle state, event-time checks, checkpoint +
  replay, idempotent sinks) so the serving layer and dashboard are unchanged
  when the Flink job of Phase 2 replaces it. Parallelism is limited to the
  six Kafka partitions; messages are keyed by route so that one instance sees
  every bus of a route (needed for bunching).
* **Redpanda instead of Apache Kafka** locally: Kafka-API compatible, one
  container. Production manifests use Kafka (Strimzi).
* **Dashboard in plain JavaScript** (MapLibre GL + deck.gl from a CDN) rather
  than React, so it needs no build step and no Mapbox token.
* **Scale**: the laptop setup runs 300 buses at 1 Hz. The 50,000-vehicle target
  of the design needs the Kubernetes deployment; it was not measured here.
* **Synthetic data**: routes connect real Berlin districts with simplified
  geometry; schedules follow the GTFS stop_times model.

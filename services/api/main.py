"""Real-time serving layer: REST for history, WebSockets for live state.

REST endpoints read pre-processed history from ClickHouse and static
geography from the shared network module. WebSocket endpoints push live
vehicle states and alerts that the processor and dispatcher publish to Redis.
OpenAPI docs: /docs. Prometheus metrics: /metrics. Dashboard: /
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path

import clickhouse_connect
import redis.asyncio as aioredis
from fastapi import Depends, FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse, Response
from fastapi.security import OAuth2PasswordRequestForm
from fastapi.staticfiles import StaticFiles
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel

from auth import authenticate, current_user, decode_token, issue_token
from broadcaster import MAX_ROUTES_PER_SOCKET, Broadcaster, Client
from ratelimit import RateLimiter, enforce
from transit_common.network import get_shape, load_network, route_geojson, segment_path

log = logging.getLogger("api")

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
CH = dict(host=os.getenv("CLICKHOUSE_HOST", "localhost"), port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
          username=os.getenv("CLICKHOUSE_USER", "transit"), password=os.getenv("CLICKHOUSE_PASSWORD", "transit"),
          database=os.getenv("CLICKHOUSE_DB", "transit"))
DASHBOARD_DIR = Path(os.getenv("DASHBOARD_DIR", Path(__file__).resolve().parents[2] / "dashboard"))

HTTP_REQUESTS = Counter("http_requests_total", "HTTP requests", ["method", "route", "status"])
CACHE = Counter("api_query_cache_total", "OLAP query cache lookups", ["result"])
HTTP_LATENCY = Histogram("http_request_duration_seconds", "HTTP request latency", ["route"],
                         buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5))


class State:
    redis: aioredis.Redis
    ch = None
    broadcaster: Broadcaster
    limiter: RateLimiter


S = State()


async def _connect_clickhouse():
    for _ in range(60):
        try:
            return await clickhouse_connect.get_async_client(**CH)
        except Exception as exc:
            log.warning("clickhouse not ready (%s)", exc)
            await asyncio.sleep(2)
    raise RuntimeError("clickhouse unavailable")


@asynccontextmanager
async def lifespan(app: FastAPI):
    S.redis = aioredis.from_url(REDIS_URL, decode_responses=True, health_check_interval=10)
    S.ch = await _connect_clickhouse()
    S.limiter = RateLimiter(S.redis)
    S.broadcaster = Broadcaster(S.redis)
    S.broadcaster.start()
    yield
    await S.broadcaster.stop()
    await S.redis.aclose()


app = FastAPI(
    title="Transit Real-Time Serving API",
    version="1.0.0",
    description="Historical route performance (REST) and live vehicle telemetry (WebSocket) "
                "for the real-time public transport analytics pipeline.",
    lifespan=lifespan,
)


@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    route = request.scope.get("route")
    path = getattr(route, "path", "static")
    HTTP_LATENCY.labels(path).observe(time.perf_counter() - start)
    HTTP_REQUESTS.labels(request.method, path, str(response.status_code)).inc()
    return response


async def limited_user(request: Request, user: dict = Depends(current_user)) -> dict:
    """Authenticated and rate-limited: the dependency for every data endpoint."""
    await enforce(S.limiter, request, user)
    return user


async def ch_rows(sql: str, **params) -> list[dict]:
    try:
        res = await S.ch.query(sql, parameters=params)
    except Exception as exc:
        log.warning("clickhouse query failed: %s", exc)
        raise HTTPException(503, "historical store unavailable")
    return list(res.named_results())


_inflight: dict[str, asyncio.Future] = {}


async def cached(key: str, ttl: int, factory):
    """Short-lived shared cache for OLAP results.

    Hundreds of dashboards ask the same aggregate every few seconds. The
    result is kept in Redis for ttl seconds (shared by all API replicas), and
    concurrent misses in one process wait for a single ClickHouse query
    (single flight) instead of each running their own.
    """
    key = "cache:" + key
    try:
        hit = await S.redis.get(key)
        if hit is not None:
            CACHE.labels("hit").inc()
            return json.loads(hit)
    except Exception:
        pass                                   # cache down: go to ClickHouse
    if key in _inflight:
        CACHE.labels("shared").inc()
        return await asyncio.shield(_inflight[key])
    CACHE.labels("miss").inc()
    fut = asyncio.get_running_loop().create_future()
    _inflight[key] = fut
    try:
        value = await factory()
        fut.set_result(value)
    except Exception as exc:
        fut.set_exception(exc)
        fut.exception()                        # mark retrieved
        raise
    finally:
        _inflight.pop(key, None)
    try:
        await S.redis.set(key, json.dumps(value, default=str), ex=ttl)
    except Exception:
        pass
    return value


def _route_or_404(route_id: str) -> None:
    if route_id not in load_network():
        raise HTTPException(404, f"unknown route {route_id}")


# ---------------------------------------------------------------- health, auth, metrics
@app.get("/healthz", tags=["ops"])
async def healthz():
    return {"status": "ok"}


@app.get("/readyz", tags=["ops"])
async def readyz():
    checks = {}
    try:
        checks["redis"] = bool(await S.redis.ping())
    except Exception:
        checks["redis"] = False
    try:
        await S.ch.query("SELECT 1")
        checks["clickhouse"] = True
    except Exception:
        checks["clickhouse"] = False
    ok = all(checks.values())
    return JSONResponse({"ready": ok, **checks}, status_code=200 if ok else 503)


@app.get("/metrics", include_in_schema=False)
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


class Token(BaseModel):
    access_token: str
    token_type: str = "bearer"
    role: str
    expires_in: int


@app.post("/api/v1/auth/token", response_model=Token, tags=["auth"])
async def login(request: Request, form: OAuth2PasswordRequestForm = Depends()):
    await enforce(S.limiter, request, None)       # brute-force protection by IP
    role = authenticate(form.username, form.password)
    if role is None:
        raise HTTPException(401, "invalid username or password")
    from auth import TOKEN_TTL_S
    return Token(access_token=issue_token(form.username, role), role=role, expires_in=TOKEN_TTL_S)


# ---------------------------------------------------------------- static geography
@app.get("/api/v1/routes", tags=["network"])
async def routes(user: dict = Depends(limited_user)):
    return [{"route_id": r.route_id, "name": r.name, "color": r.color,
             "length_m": round(r.shapes[0].polyline.length_m), "stops": len(r.shapes[0].stops)}
            for r in load_network().values()]


@app.get("/api/v1/spatial/shapes/{route_id}", tags=["network"])
async def shapes(route_id: str, user: dict = Depends(limited_user)):
    _route_or_404(route_id)
    return route_geojson(route_id)


# ---------------------------------------------------------------- live state (Redis)
async def _live_states(route_id: str | None = None) -> list[dict]:
    ids = await S.redis.smembers("vehicles:active")
    if not ids:
        return []
    ids = sorted(ids)
    raws = await S.redis.mget([f"vehicle:live:{i}" for i in ids])
    out, gone = [], []
    for vid, raw in zip(ids, raws):
        if raw is None:
            gone.append(vid)
            continue
        v = json.loads(raw)
        if route_id is None or v["route_id"] == route_id:
            out.append(v)
    if gone:
        await S.redis.srem("vehicles:active", *gone)
    return out


@app.get("/api/v1/vehicles", tags=["live"])
async def vehicles(route_id: str | None = None, user: dict = Depends(limited_user)):
    return await _live_states(route_id)


@app.get("/api/v1/fleet/status", tags=["live"])
async def fleet_status(user: dict = Depends(limited_user)):
    """Active fleet count and status ratio from the hot cache (1 Hz)."""
    states = await _live_states()
    counts: dict[str, int] = {}
    for v in states:
        counts[v["status"]] = counts.get(v["status"], 0) + 1
    return {"active_vehicles": len(states), "by_status": counts, "ts": time.time()}


# ---------------------------------------------------------------- history (ClickHouse)
PERF_SQL = """
SELECT
    route_id,
    count()                                                     AS samples,
    uniqExact(vehicle_id)                                       AS vehicles,
    round(countIf(status = 'ON_TIME') / greatest(countIf(status IN ('EARLY','ON_TIME','MINOR_DELAY','SEVERE_DELAY')), 1) * 100, 2)
                                                                AS on_time_percentage,
    round(avgIf(delay_s, status != 'OFF_ROUTE'), 1)             AS average_delay_seconds,
    round(quantileIf(0.9)(delay_s, status != 'OFF_ROUTE'), 1)   AS p90_delay_seconds,
    countIf(status = 'SEVERE_DELAY')                            AS severe_samples
FROM vehicle_positions FINAL
WHERE event_time >= now64(3) - toIntervalMinute({m:UInt32}) {route_filter}
GROUP BY route_id
ORDER BY route_id
"""


async def _all_route_performance(window_minutes: int) -> list[dict]:
    """One cached query for every route: route endpoints read from it too."""
    return await cached(f"netperf:{window_minutes}", 10,
                        lambda: ch_rows(PERF_SQL.replace("{route_filter}", ""), m=window_minutes))


@app.get("/api/v1/routes/{route_id}/performance", tags=["history"])
async def route_performance(route_id: str, window_minutes: int = Query(15, ge=1, le=1440),
                            user: dict = Depends(limited_user)):
    _route_or_404(route_id)
    rows = [r for r in await _all_route_performance(window_minutes) if r["route_id"] == route_id]
    if not rows:
        return {"route_id": route_id, "window_minutes": window_minutes, "samples": 0}
    return {**rows[0], "window_minutes": window_minutes}


@app.get("/api/v1/network/performance", tags=["history"])
async def network_performance(window_minutes: int = Query(15, ge=1, le=1440), user: dict = Depends(limited_user)):
    rows = await _all_route_performance(window_minutes)
    total = sum(r["samples"] for r in rows) or 1
    otp = sum(r["on_time_percentage"] * r["samples"] for r in rows) / total
    return {"window_minutes": window_minutes, "network_on_time_percentage": round(otp, 2), "routes": rows}


@app.get("/api/v1/segments/congestion", tags=["history"])
async def congestion(minutes: int = Query(10, ge=1, le=120), user: dict = Depends(limited_user)):
    """Average moving speed per stop-to-stop segment over a sliding window."""
    return await cached(f"congestion:{minutes}", 15, lambda: _congestion(minutes))


async def _congestion(minutes: int) -> list[dict]:
    rows = await ch_rows("""
        SELECT route_id, direction, stop_idx,
               round(avgIf(speed_mps, speed_mps > 0.5) * 3.6, 1) AS avg_speed_kmh,
               round(countIf(speed_mps <= 0.5) / count(), 3) AS stopped_share,
               count() AS samples
        FROM vehicle_positions FINAL
        WHERE event_time >= now64(3) - toIntervalMinute({m:UInt32}) AND status != 'OFF_ROUTE'
        GROUP BY route_id, direction, stop_idx
        HAVING stop_idx > 0
    """, m=minutes)
    for r in rows:
        r["path"] = segment_path(get_shape(r["route_id"], r["direction"]), r["stop_idx"])
        if r["avg_speed_kmh"] != r["avg_speed_kmh"]:  # NaN when nothing moved
            r["avg_speed_kmh"] = 0.0
    return rows


@app.get("/api/v1/routes/{route_id}/stringline", tags=["history"])
async def stringline(route_id: str, direction: int = Query(0, ge=0, le=1),
                     minutes: int = Query(30, ge=5, le=240), user: dict = Depends(limited_user)):
    """Time-distance diagram: actual (ts, dist) and scheduled (ts - delay, dist) per trip."""
    _route_or_404(route_id)
    return await cached(f"stringline:{route_id}:{direction}:{minutes}", 15,
                        lambda: _stringline(route_id, direction, minutes))


async def _stringline(route_id: str, direction: int, minutes: int) -> dict:
    rows = await ch_rows("""
        SELECT trip_id, any(vehicle_id) AS vehicle_id,
               arraySort(x -> x.1, groupArray((round(ts), round(dist_along_m), round(ts - delay_s)))) AS points
        FROM vehicle_positions FINAL
        WHERE route_id = {r:String} AND direction = {d:UInt8}
          AND event_time >= now64(3) - toIntervalMinute({m:UInt32})
          AND toUInt32(ts) % 15 = 0 AND status != 'OFF_ROUTE'
        GROUP BY trip_id
    """, r=route_id, d=direction, m=minutes)
    shape = get_shape(route_id, direction)
    return {"route_id": route_id, "direction": direction, "length_m": round(shape.polyline.length_m),
            "stops": [{"stop_id": s.stop_id, "dist_m": round(s.dist_m)} for s in shape.stops],
            "trips": [{"trip_id": r["trip_id"], "vehicle_id": r["vehicle_id"],
                       "points": [list(p) for p in r["points"]]} for r in rows]}


@app.get("/api/v1/stops/{stop_id}/delay-distribution", tags=["history"])
async def stop_delays(stop_id: str, hours: int = Query(24, ge=1, le=168), user: dict = Depends(limited_user)):
    """Histogram (1-minute buckets) of delays observed approaching a stop."""
    try:
        route_id, direction, idx = stop_id.rsplit("-", 2)
        direction, idx = int(direction), int(idx)
        get_shape(route_id, direction).stops[idx]
    except (ValueError, KeyError, IndexError):
        raise HTTPException(404, f"unknown stop {stop_id}")
    rows = await cached(f"stopdelay:{stop_id}:{hours}", 60, lambda: ch_rows("""
        SELECT toInt32(floor(delay_s / 60)) AS delay_minute, count() AS samples
        FROM vehicle_positions FINAL
        WHERE route_id = {r:String} AND direction = {d:UInt8} AND stop_idx = {i:UInt16}
          AND event_time >= now64(3) - toIntervalHour({h:UInt32}) AND status != 'OFF_ROUTE'
        GROUP BY delay_minute ORDER BY delay_minute
    """, r=route_id, d=direction, i=idx, h=hours))
    return {"stop_id": stop_id, "hours": hours, "histogram": rows}


@app.get("/api/v1/vehicles/{vehicle_id}/trace", tags=["history"])
async def vehicle_trace(vehicle_id: str, hours: int = Query(24, ge=1, le=72), user: dict = Depends(limited_user)):
    rows = await ch_rows("""
        SELECT round(ts) AS ts, lat, lon, delay_s, status
        FROM vehicle_positions FINAL
        WHERE vehicle_id = {v:String} AND event_time >= now64(3) - toIntervalHour({h:UInt32})
          AND toUInt32(ts) % 10 = 0
        ORDER BY ts
    """, v=vehicle_id, h=hours)
    return {"vehicle_id": vehicle_id, "points": rows}


@app.get("/api/v1/alerts/recent", tags=["alerts"])
async def recent_alerts(limit: int = Query(50, ge=1, le=200), user: dict = Depends(limited_user)):
    raws = await S.redis.lrange("alerts:recent", 0, limit - 1)
    return [json.loads(r) for r in raws]


@app.get("/api/v1/alerts", tags=["alerts"])
async def alert_history(hours: int = Query(24, ge=1, le=168), user: dict = Depends(limited_user)):
    return await ch_rows("""
        SELECT alert_id, alert_type, severity, vehicle_id, route_id, ts, message, channels
        FROM alerts FINAL WHERE created_at >= now() - toIntervalHour({h:UInt32})
        ORDER BY ts DESC LIMIT 500
    """, h=hours)


# ---------------------------------------------------------------- WebSockets
async def _ws_session(ws: WebSocket, client: Client) -> None:
    """Pump the client's queue to the socket and read subscription messages."""
    S.broadcaster.register(client)

    async def reader():
        while True:
            msg = json.loads(await ws.receive_text())
            action = msg.get("action")
            if action == "subscribe":
                routes = set(msg.get("routes") or [])
                if len(routes) > MAX_ROUTES_PER_SOCKET:
                    await ws.send_json({"error": f"at most {MAX_ROUTES_PER_SOCKET} routes per socket"})
                    continue
                client.routes = routes
            elif action == "bbox":
                bb = msg.get("bbox")
                client.bbox = tuple(map(float, bb)) if bb else None
            elif action == "ping":
                await ws.send_json({"type": "pong", "ts": time.time()})

    async def writer():
        while True:
            data = await client.queue.get()
            if client.too_slow:
                await ws.close(code=1013)          # try again later
                return
            await ws.send_text(data)

    tasks = [asyncio.create_task(reader()), asyncio.create_task(writer())]
    try:
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    except WebSocketDisconnect:
        pass
    finally:
        for t in tasks:
            t.cancel()
        S.broadcaster.unregister(client)


async def _authenticate_ws(ws: WebSocket, token: str | None) -> bool:
    """Validate the JWT during the upgrade, before a socket is allocated."""
    try:
        decode_token(token or ws.headers.get("authorization", "").removeprefix("Bearer ").strip() or None)
        return True
    except HTTPException:
        await ws.close(code=1008)                 # policy violation -> HTTP 403 on the upgrade
        return False


@app.websocket("/ws/live/{route_id}")
async def ws_live(ws: WebSocket, route_id: str, token: str | None = None):
    if not await _authenticate_ws(ws, token):
        return
    if route_id != "all" and route_id not in load_network():
        await ws.close(code=1008)
        return
    await ws.accept()
    client = Client("vehicles", set() if route_id == "all" else {route_id})
    # send the current snapshot so the map is filled immediately
    await ws.send_text(json.dumps(await _live_states(None if route_id == "all" else route_id)))
    await _ws_session(ws, client)


@app.websocket("/ws/fleet")
async def ws_fleet(ws: WebSocket, token: str | None = None):
    await ws_live(ws, "all", token)


@app.websocket("/ws/alerts")
async def ws_alerts(ws: WebSocket, token: str | None = None):
    if not await _authenticate_ws(ws, token):
        return
    await ws.accept()
    await _ws_session(ws, Client("alerts"))


# ---------------------------------------------------------------- dashboard
if DASHBOARD_DIR.exists():
    app.mount("/", StaticFiles(directory=str(DASHBOARD_DIR), html=True), name="dashboard")

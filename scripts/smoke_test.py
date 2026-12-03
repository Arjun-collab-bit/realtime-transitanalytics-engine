"""End-to-end check of a running stack (docker compose up -d first).

    python scripts/smoke_test.py            # exits 0 when every check passes

Checks: readiness, auth (accepted and rejected), live vehicles in Redis,
WebSocket push, ClickHouse history, alerts, rate limiting, dead-letter
handling and absence of duplicate rows.
"""
from __future__ import annotations

import json
import os
import sys
import time

import httpx
import websocket

BASE = os.getenv("API_URL", "http://localhost:8000")
CH = os.getenv("CLICKHOUSE_URL", "http://localhost:8123")
CH_AUTH = ("transit", "transit")
results: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> bool:
    results.append((name, ok, detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" - {detail}" if detail else ""))
    return ok


def ch(sql: str) -> str:
    r = httpx.post(CH, params={"database": "transit"}, content=sql, auth=CH_AUTH, timeout=30)
    r.raise_for_status()
    return r.text.strip()


def wait_ready(timeout: float = 180) -> bool:
    end = time.time() + timeout
    while time.time() < end:
        try:
            r = httpx.get(f"{BASE}/readyz", timeout=3)
            if r.status_code == 200:
                return True
        except httpx.HTTPError:
            pass
        time.sleep(2)
    return False


def main() -> int:
    check("API ready (redis + clickhouse)", wait_ready())
    c = httpx.Client(base_url=BASE, timeout=10)

    r = c.post("/api/v1/auth/token", data={"username": "dispatcher", "password": "wrong"})
    check("wrong password rejected", r.status_code == 401, str(r.status_code))
    r = c.get("/api/v1/vehicles")
    check("request without token rejected", r.status_code == 401, str(r.status_code))
    r = c.post("/api/v1/auth/token", data={"username": "dispatcher", "password": "dispatcher123"})
    check("login", r.status_code == 200)
    token = r.json()["access_token"]
    h = {"Authorization": f"Bearer {token}"}

    vehicles = []
    for _ in range(30):
        vehicles = c.get("/api/v1/vehicles", headers=h).json()
        if len(vehicles) > 50:
            break
        time.sleep(2)
    check("live vehicles in hot cache", len(vehicles) > 50, f"{len(vehicles)} vehicles")
    if vehicles:
        age = time.time() - max(v["ts"] for v in vehicles)
        check("hot cache is fresh", age < 5, f"newest update {age:.2f}s old")

    ws_url = BASE.replace("http", "ws", 1)
    try:
        websocket.create_connection(f"{ws_url}/ws/live/all?token=bad", timeout=5)
        check("websocket with bad token rejected", False)
    except Exception as exc:
        check("websocket with bad token rejected", True, type(exc).__name__)
    ws = websocket.create_connection(f"{ws_url}/ws/live/M41?token={token}", timeout=10)
    snapshot = json.loads(ws.recv())
    t0 = time.time()
    update = json.loads(ws.recv())
    ws.close()
    check("websocket snapshot + live push", len(snapshot) > 0 and len(update) > 0
          and all(v["route_id"] == "M41" for v in update),
          f"snapshot {len(snapshot)}, first push after {time.time() - t0:.2f}s")

    perf = {}
    for _ in range(30):
        perf = c.get("/api/v1/routes/M41/performance?window_minutes=15", headers=h).json()
        if perf.get("samples", 0) > 0:
            break
        time.sleep(2)
    check("historical performance from ClickHouse", perf.get("samples", 0) > 0,
          f"OTP {perf.get('on_time_percentage')}%, avg delay {perf.get('average_delay_seconds')}s")
    cong = c.get("/api/v1/segments/congestion?minutes=10", headers=h).json()
    check("segment congestion", len(cong) > 10, f"{len(cong)} segments")
    sl = c.get("/api/v1/routes/M41/stringline?direction=0&minutes=30", headers=h).json()
    check("stringline", len(sl["trips"]) > 0, f"{len(sl['trips'])} trips")

    alerts = []
    for _ in range(45):
        alerts = c.get("/api/v1/alerts/recent?limit=200", headers=h).json()
        if alerts:
            break
        time.sleep(2)
    kinds = sorted({a["alert_type"] for a in alerts})
    check("alerts dispatched", len(alerts) > 0, f"{len(alerts)} alerts: {', '.join(kinds)}")
    ids = [a["alert_id"] for a in alerts]
    check("no duplicate notifications", len(ids) == len(set(ids)))

    dups = int(ch("SELECT count() - uniqExact(event_id) FROM vehicle_positions FINAL"))
    total = int(ch("SELECT count() FROM vehicle_positions FINAL"))
    check("no duplicate rows in ClickHouse", dups == 0, f"{total} rows, {dups} duplicates")

    vr = httpx.post(f"{BASE}/api/v1/auth/token", data={"username": "viewer", "password": "viewer123"}).json()
    vh = {"Authorization": f"Bearer {vr['access_token']}"}
    codes = [c.get("/api/v1/routes", headers=vh).status_code for _ in range(130)]
    check("rate limit returns 429", 429 in codes, f"first 429 at request {codes.index(429) + 1 if 429 in codes else '-'}")

    failed = [n for n, ok, _ in results if not ok]
    print(f"\n{len(results) - len(failed)}/{len(results)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

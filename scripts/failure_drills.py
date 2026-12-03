"""Chaos drills against the running Docker Compose stack.

    python scripts/failure_drills.py [drill ...]      # default: all drills

Each drill injects one failure, waits for recovery and then audits the data:

* completeness - every valid event Kafka holds for the drill window is in
  ClickHouse exactly once (Kafka is read directly as the source of truth)
* recovery time - from restart until the live cache is fresh again
* alerts - no alert id was delivered twice

Results are written to results/failure_drills.json.
"""
from __future__ import annotations

import asyncio
import json
import subprocess
import sys
import time
from pathlib import Path

import httpx
from aiokafka import AIOKafkaConsumer, TopicPartition

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "common"))
from transit_common.models import TOPIC_POSITIONS, VehiclePosition  # noqa: E402

API = "http://localhost:8000"
CH = "http://localhost:8123"
CH_AUTH = ("transit", "transit")
KAFKA = "localhost:19092"


def sh(*args: str) -> None:
    subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True, capture_output=True)


def ch(sql: str) -> str:
    r = httpx.post(CH, params={"database": "transit"}, content=sql, auth=CH_AUTH, timeout=180)
    r.raise_for_status()
    return r.text.strip()


def token() -> str:
    r = httpx.post(f"{API}/api/v1/auth/token", data={"username": "dispatcher", "password": "dispatcher123"}, timeout=10)
    return r.json()["access_token"]


def live_age() -> float | None:
    """Age in seconds of the newest vehicle update in the hot cache."""
    try:
        vs = httpx.get(f"{API}/api/v1/vehicles", headers={"Authorization": f"Bearer {token()}"}, timeout=5).json()
        return time.time() - max(v["ts"] for v in vs) if vs else None
    except Exception:
        return None


def wait_fresh(since: float, limit: float = 180) -> float | None:
    """Seconds from `since` until the live cache is fresh (< 3 s) again."""
    end = time.time() + limit
    while time.time() < end:
        age = live_age()
        if age is not None and age < 3:
            return round(time.time() - since, 1)
        time.sleep(0.5)
    return None


async def kafka_event_ids(t_start: float, t_end: float) -> set[str]:
    """All valid event ids with event time in [t_start, t_end], read from Kafka."""
    c = AIOKafkaConsumer(bootstrap_servers=KAFKA, enable_auto_commit=False)
    await c.start()
    try:
        parts = [TopicPartition(TOPIC_POSITIONS, p) for p in c.partitions_for_topic(TOPIC_POSITIONS) or []]
        c.assign(parts)
        starts = await c.offsets_for_times({tp: int((t_start - 30) * 1000) for tp in parts})
        ends = await c.end_offsets(parts)
        ids: set[str] = set()
        for tp in parts:
            if starts[tp] is None:
                continue
            c.seek(tp, starts[tp].offset)
        remaining = {tp for tp in parts if starts[tp] is not None and starts[tp].offset < ends[tp]}
        while remaining:
            batch = await c.getmany(*remaining, timeout_ms=1000, max_records=10000)
            for tp, recs in batch.items():
                for r in recs:
                    if r.offset >= ends[tp] - 1:
                        remaining.discard(tp)
                    if r.timestamp > (t_end + 30) * 1000:
                        remaining.discard(tp)
                        break
                    try:
                        p = VehiclePosition.model_validate_json(r.value)
                    except Exception:
                        continue                     # invalid -> dead-letter, not stored
                    if t_start <= p.ts <= t_end:
                        ids.add(p.event_id)
            if not batch:
                break
        return ids
    finally:
        await c.stop()


def audit(t_start: float, t_end: float) -> dict:
    # wait until the processor has caught up past the window
    time.sleep(15)
    kafka_ids = asyncio.run(kafka_event_ids(t_start, t_end))
    # event_time is in the sorting key (fast); ts gives the exact window
    where = (f"event_time BETWEEN toDateTime64({t_start - 1}, 3) AND toDateTime64({t_end + 1}, 3) "
             f"AND ts BETWEEN {t_start} AND {t_end}")
    stored = int(ch(f"SELECT uniqExact(event_id) FROM vehicle_positions WHERE {where}"))
    rows = int(ch(f"SELECT count() FROM vehicle_positions FINAL WHERE {where}"))
    return {"window_s": round(t_end - t_start), "kafka_valid_events": len(kafka_ids), "clickhouse_events": stored,
            "clickhouse_rows_final": rows, "missing": len(kafka_ids) - stored, "duplicates_after_final": rows - stored,
            "complete": stored == len(kafka_ids) and rows == stored}


def alert_duplicates() -> dict:
    total = int(ch("SELECT count() FROM alerts FINAL"))
    uniq = int(ch("SELECT uniqExact(alert_id) FROM alerts FINAL"))
    per_vehicle_window = int(ch("""SELECT count() FROM (SELECT vehicle_id, alert_type, intDiv(toUInt64(ts), 900) b,
                                   count() c FROM alerts FINAL GROUP BY vehicle_id, alert_type, b HAVING c > 1)"""))
    return {"alerts": total, "unique_alert_ids": uniq, "same_incident_notified_twice": per_vehicle_window}


# --------------------------------------------------------------------------- drills
def drill_processor_crash() -> dict:
    """kill -9 the stream processor for 20 s during live traffic."""
    t0 = time.time() - 10
    sh("kill", "-s", "SIGKILL", "processor")
    time.sleep(20)
    restart = time.time()
    sh("start", "processor")
    rec = wait_fresh(restart)
    t1 = time.time() + 10
    time.sleep(10)
    return {"failure": "processor SIGKILL, down 20 s", "recovery_s_after_restart": rec, **audit(t0, t1)}


def drill_clickhouse_outage() -> dict:
    """Stop ClickHouse for 45 s: live map must keep working, history must catch up."""
    t0 = time.time() - 10
    sh("stop", "clickhouse")
    time.sleep(5)
    age_during = live_age()
    time.sleep(40)
    sh("start", "clickhouse")
    time.sleep(30)                                   # health + spool replay (every 10 s)
    t1 = time.time() - 5
    return {"failure": "ClickHouse stopped 45 s",
            "live_cache_age_during_outage_s": None if age_during is None else round(age_during, 2),
            **audit(t0, t1)}


def drill_redis_restart() -> dict:
    """Restart Redis (hot cache, pub/sub, rate limiter)."""
    t0 = time.time() - 10
    sh("restart", "redis")
    restart = time.time()
    rec = wait_fresh(restart)
    t1 = time.time() + 5
    time.sleep(5)
    return {"failure": "Redis restart", "live_cache_fresh_again_s": rec, **audit(t0, t1)}


def drill_broker_restart() -> dict:
    """Restart the Kafka broker (Redpanda) under load."""
    t0 = time.time() - 10
    sh("restart", "redpanda")
    restart = time.time()
    rec = wait_fresh(restart, limit=240)
    t1 = time.time() + 10
    time.sleep(10)
    return {"failure": "Kafka broker (Redpanda) restart", "recovery_s_after_restart": rec, **audit(t0, t1)}


def drill_dispatcher_crash() -> dict:
    """kill -9 the alert dispatcher; replayed alerts must not notify twice."""
    before = alert_duplicates()
    sh("kill", "-s", "SIGKILL", "dispatcher")
    time.sleep(30)
    sh("start", "dispatcher")
    time.sleep(30)
    after = alert_duplicates()
    return {"failure": "dispatcher SIGKILL, down 30 s", "before": before, "after": after,
            "no_double_notifications": after["same_incident_notified_twice"] == 0
            and after["alerts"] == after["unique_alert_ids"]}


DRILLS = {
    "processor": drill_processor_crash,
    "clickhouse": drill_clickhouse_outage,
    "redis": drill_redis_restart,
    "broker": drill_broker_restart,
    "dispatcher": drill_dispatcher_crash,
}


def main() -> int:
    names = sys.argv[1:] or list(DRILLS)
    out_path = ROOT / "results" / "failure_drills.json"
    out_path.parent.mkdir(exist_ok=True)
    results = json.loads(out_path.read_text()) if out_path.exists() else {}
    ok = True
    for name in names:
        print(f"--- drill: {name}", flush=True)
        res = DRILLS[name]()
        res["run_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
        results[name] = res
        print(json.dumps(res, indent=2), flush=True)
        passed = res.get("complete", True) and res.get("no_double_notifications", True)
        ok &= passed
        out_path.write_text(json.dumps(results, indent=2))
        time.sleep(15)                                # let the system settle between drills
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())

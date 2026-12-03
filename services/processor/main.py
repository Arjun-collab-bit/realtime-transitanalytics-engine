"""Stream processor: Kafka -> enrichment and rules -> Redis, ClickHouse, Kafka alerts.

This is the local, single-process stand-in for the Phase 2 Flink job. It keeps
the same guarantees with simpler tools:

* The live path (Redis hot cache, alerts) runs first and never waits for
  ClickHouse. A separate writer task stores history and commits the Kafka
  offsets of a batch only after its rows are durable. A crash replays the
  uncommitted batches (at-least-once).
* Every sink write is idempotent, so a replay changes nothing:
  - Redis: SET of the latest state (last write wins)
  - ClickHouse: ReplacingMergeTree keyed on event_id
  - alerts: deterministic alert_id, deduplicated by the dispatcher
* Per-vehicle sequence numbers drop duplicate and out-of-order pings.
* Invalid messages go to a dead-letter topic with the reason.
* If ClickHouse is unreachable, rows are spooled to a local file and replayed
  later, so the live map keeps working (graceful degradation).
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from collections import defaultdict
from pathlib import Path

import clickhouse_connect
import redis.asyncio as aioredis
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from prometheus_client import Counter, Gauge, Histogram, start_http_server
from pydantic import ValidationError

from transit_common.engine import Engine, Welford
from transit_common.models import (
    TOPIC_ALERTS, TOPIC_DLQ, TOPIC_POSITIONS, DelayStatus, VehiclePosition,
)
from transit_common.network import get_shape

log = logging.getLogger("processor")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
CH_HOST = os.getenv("CLICKHOUSE_HOST", "localhost")
CH_PORT = int(os.getenv("CLICKHOUSE_PORT", "8123"))
CH_USER = os.getenv("CLICKHOUSE_USER", "transit")
CH_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "transit")
CH_DB = os.getenv("CLICKHOUSE_DB", "transit")
SPOOL = Path(os.getenv("SPOOL_DIR", "/tmp/spool")) / "clickhouse_rows.jsonl"
METRICS_PORT = int(os.getenv("METRICS_PORT", "9101"))
GROUP_ID = os.getenv("GROUP_ID", "transit-processor")
STATE_TTL_S = 1800
CH_BREAKER_S = 15

EVENTS = Counter("processor_events_total", "Events read from Kafka", ["result"])
ALERTS = Counter("processor_alerts_total", "Alerts emitted", ["alert_type"])
LATENCY = Histogram("processor_event_latency_seconds", "Event time to processed time",
                    buckets=(0.05, 0.1, 0.25, 0.5, 0.75, 1, 1.5, 2, 3, 5, 10, 30))
BATCH_SECONDS = Histogram("processor_batch_seconds", "Time to process and write one batch")
LAG = Gauge("processor_consumer_lag", "Messages not yet consumed", ["partition"])
SPOOLED = Gauge("processor_spooled_rows", "Rows waiting in the ClickHouse spool")
CH_FAIL = Counter("processor_clickhouse_failures_total", "Failed ClickHouse inserts")
CH_QUEUE = Gauge("processor_clickhouse_queue_batches", "Batches waiting for the ClickHouse writer")
CH_INSERT = Histogram("processor_clickhouse_insert_seconds", "ClickHouse insert duration",
                      buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5))
ACTIVE = Gauge("processor_tracked_vehicles", "Vehicles with state in the job")

CH_COLUMNS = ["event_id", "vehicle_id", "route_id", "direction", "trip_id", "ts", "lat", "lon",
              "speed_mps", "bearing", "delay_s", "status", "offset_m", "dist_along_m", "stop_idx",
              "processed_ts"]


def _ch_row(s, stop_idx: int, event_id: str) -> list:
    return [event_id, s.vehicle_id, s.route_id, s.direction, s.trip_id, s.ts, s.lat, s.lon,
            s.speed_mps, s.bearing, s.delay_s, s.status.value, s.offset_m, s.dist_along_m, stop_idx,
            s.processed_ts]


class Processor:
    def __init__(self) -> None:
        self.engine = Engine()
        self.redis = aioredis.from_url(REDIS_URL, decode_responses=True)
        self.ch = None
        self.ch_open_until = 0.0
        self.ch_queue: asyncio.Queue = asyncio.Queue(maxsize=50)
        self.consumer: AIOKafkaConsumer | None = None
        self.producer: AIOKafkaProducer | None = None

    async def connect(self) -> None:
        for _ in range(90):
            try:
                await self.redis.ping()
                self.ch = await clickhouse_connect.get_async_client(
                    host=CH_HOST, port=CH_PORT, username=CH_USER, password=CH_PASSWORD, database=CH_DB)
                self.producer = AIOKafkaProducer(bootstrap_servers=BOOTSTRAP, acks="all",
                                                 enable_idempotence=True, linger_ms=5)
                await self.producer.start()
                self.consumer = AIOKafkaConsumer(
                    TOPIC_POSITIONS, bootstrap_servers=BOOTSTRAP, group_id=GROUP_ID,
                    enable_auto_commit=False, auto_offset_reset="latest",
                    max_partition_fetch_bytes=4 * 1024 * 1024)
                await self.consumer.start()
                return
            except Exception as exc:
                log.warning("dependencies not ready (%s), retrying", exc)
                for c in (self.producer, self.consumer):
                    if c is not None:
                        try:
                            await c.stop()
                        except Exception:
                            pass
                self.producer = self.consumer = None
                await asyncio.sleep(2)
        raise SystemExit("could not connect to kafka / redis / clickhouse")

    async def restore(self) -> None:
        """Rebuild keyed state from the Redis checkpoint (fast restart)."""
        cps = await self.redis.hgetall("vehicle:checkpoint")
        for vid, raw in cps.items():
            c = json.loads(raw)
            self.engine.restore_track(vid, c["trip_id"], c["seq"], c["ts"], c["dist"], c["route_id"], c["direction"])
        bl = await self.redis.hgetall("baseline")
        for k, raw in bl.items():
            n, mean, m2 = json.loads(raw)
            self.engine.baselines[k] = Welford(n, mean, m2)
        log.info("restored %d vehicle tracks and %d baselines from checkpoint", len(cps), len(bl))

    # ------------------------------------------------------------------ sinks
    async def write_clickhouse(self, rows: list[list]) -> None:
        if not rows:
            return
        # circuit breaker: while ClickHouse is known to be down, spool at once
        # instead of making every batch (and so the live map) wait for retries
        if time.time() >= self.ch_open_until:
            for attempt in range(3):
                try:
                    with CH_INSERT.time():
                        await self.ch.insert("vehicle_positions", rows, column_names=CH_COLUMNS)
                    return
                except Exception as exc:
                    CH_FAIL.inc()
                    log.warning("clickhouse insert failed (attempt %d): %s", attempt + 1, exc)
                    if attempt < 2:
                        await asyncio.sleep(0.25 * (attempt + 1))
            self.ch_open_until = time.time() + CH_BREAKER_S
            log.error("clickhouse circuit open for %ds", CH_BREAKER_S)
        SPOOL.parent.mkdir(parents=True, exist_ok=True)
        with SPOOL.open("a") as f:                 # degrade: keep the rows, keep going
            for r in rows:
                f.write(json.dumps(r) + "\n")
        SPOOLED.inc(len(rows))
        log.info("clickhouse unavailable: spooled %d rows to %s", len(rows), SPOOL)

    async def drain_spool(self) -> None:
        while True:
            await asyncio.sleep(10)
            if not SPOOL.exists():
                continue
            tmp = SPOOL.with_suffix(".draining")
            SPOOL.rename(tmp)
            rows = [json.loads(line) for line in tmp.read_text().splitlines() if line.strip()]
            try:
                for i in range(0, len(rows), 5000):
                    await self.ch.insert("vehicle_positions", rows[i:i + 5000], column_names=CH_COLUMNS)
                tmp.unlink()
                SPOOLED.set(0)
                self.ch_open_until = 0.0           # ClickHouse is back: close the breaker
                log.info("replayed %d spooled rows into clickhouse", len(rows))
            except Exception as exc:
                with SPOOL.open("a") as f:         # put them back for the next try
                    f.write(tmp.read_text())
                tmp.unlink()
                log.warning("spool replay failed, will retry: %s", exc)

    async def write_redis(self, states) -> None:
        if not states:
            return
        pipe = self.redis.pipeline(transaction=False)
        by_route: dict[str, list] = defaultdict(list)
        for s in states:
            js = s.model_dump_json()
            pipe.set(f"vehicle:live:{s.vehicle_id}", js, ex=STATE_TTL_S)
            by_route[s.route_id].append(js)
        pipe.sadd("vehicles:active", *[s.vehicle_id for s in states])
        for route, items in by_route.items():
            pipe.publish(f"route_tracking:{route}", "[" + ",".join(items) + "]")
        await pipe.execute()

    # ------------------------------------------------------------------ loops
    async def run(self) -> None:
        await self.connect()
        await self.restore()
        asyncio.create_task(self.drain_spool())
        asyncio.create_task(self.ch_writer())
        asyncio.create_task(self.sweep_loop())
        asyncio.create_task(self.baseline_loop())
        asyncio.create_task(self.lag_loop())
        log.info("processing %s", TOPIC_POSITIONS)
        while True:
            batches = await self.consumer.getmany(timeout_ms=200, max_records=5000)
            if not batches:
                continue
            with BATCH_SECONDS.time():
                await self.handle(batches)

    async def handle(self, batches) -> None:
        states, rows, alerts, dlq = [], [], [], []
        checkpoints: dict[str, str] = {}
        latest: dict[str, object] = {}
        now = time.time()
        for _tp, records in batches.items():
            for rec in records:
                try:
                    pos = VehiclePosition.model_validate_json(rec.value)
                except (ValidationError, ValueError) as exc:
                    EVENTS.labels("invalid").inc()
                    dlq.append(json.dumps({"reason": str(exc)[:500], "raw": rec.value.decode(errors="replace"),
                                           "partition": rec.partition, "offset": rec.offset}).encode())
                    continue
                res = self.engine.process(pos, now)
                if res.dropped:
                    EVENTS.labels(res.dropped).inc()
                    continue
                EVENTS.labels("processed").inc()
                s = res.state
                LATENCY.observe(max(0.0, now - pos.ts))
                latest[s.vehicle_id] = s
                shape = get_shape(s.route_id, s.direction)
                rows.append(_ch_row(s, shape.stops.index(shape.next_stop(s.dist_along_m)), pos.event_id))
                t = self.engine.tracks[s.vehicle_id]
                t.partition = rec.partition
                checkpoints[s.vehicle_id] = json.dumps({
                    "trip_id": t.trip_id, "seq": t.last_seq, "ts": t.last_ts, "dist": t.dist_m,
                    "route_id": t.route_id, "direction": t.direction})
                alerts.extend(res.alerts)
        states = list(latest.values())
        # live path first: the map and the alerts never wait for ClickHouse
        await self.write_redis(states)
        for a in alerts:
            ALERTS.labels(a.alert_type.value).inc()
            await self.producer.send(TOPIC_ALERTS, a.model_dump_json().encode(), key=a.vehicle_id.encode())
        for d in dlq:
            await self.producer.send(TOPIC_DLQ, d)
        if alerts or dlq:
            await self.producer.flush()
        # history path: queued for the ClickHouse writer, which commits the
        # Kafka offsets of this batch only after its rows are stored
        offsets = {tp: recs[-1].offset + 1 for tp, recs in batches.items() if recs}
        await self.ch_queue.put((rows, checkpoints, offsets))   # blocks when ClickHouse falls far behind
        CH_QUEUE.set(self.ch_queue.qsize())
        ACTIVE.set(len(self.engine.tracks))

    async def ch_writer(self) -> None:
        """Store queued batches in ClickHouse, then checkpoint and commit them.

        Several queued batches are merged into one insert (fewer, larger
        parts). Offsets are committed in order, after the insert succeeded or
        the rows were spooled to disk, so a crash at any point replays only
        batches that are not yet durable (at-least-once into idempotent sinks).
        """
        from aiokafka.structs import OffsetAndMetadata
        while True:
            items = [await self.ch_queue.get()]
            while not self.ch_queue.empty() and sum(len(i[0]) for i in items) < 10000:
                items.append(self.ch_queue.get_nowait())
            rows = [r for it in items for r in it[0]]
            checkpoints: dict[str, str] = {}
            offsets: dict = {}
            for _, cp, off in items:
                checkpoints.update(cp)
                offsets.update(off)                # later batches have higher offsets
            await self.write_clickhouse(rows)
            # The replay checkpoint is written only after the rows are durable:
            # a crash before this replays the batch into idempotent sinks; a
            # crash after it drops the replay as duplicates, which is also safe.
            if checkpoints:
                await self.redis.hset("vehicle:checkpoint", mapping=checkpoints)
            try:
                await self.consumer.commit({tp: OffsetAndMetadata(o, "") for tp, o in offsets.items()})
            except Exception as exc:               # partition moved in a rebalance: new owner replays
                log.warning("offset commit failed (%s); batch will be replayed", exc)
            CH_QUEUE.set(self.ch_queue.qsize())

    async def sweep_loop(self) -> None:
        while True:
            await asyncio.sleep(5)
            try:
                owned = {tp.partition for tp in self.consumer.assignment()}
                for track, alert in self.engine.sweep(partitions=owned):
                    raw = await self.redis.get(f"vehicle:live:{track.vehicle_id}")
                    if raw:
                        st = json.loads(raw)
                        st["status"] = DelayStatus.STALE.value
                        js = json.dumps(st)
                        await self.redis.set(f"vehicle:live:{track.vehicle_id}", js, ex=STATE_TTL_S)
                        await self.redis.publish(f"route_tracking:{track.route_id}", f"[{js}]")
                    if alert:
                        ALERTS.labels(alert.alert_type.value).inc()
                        await self.producer.send_and_wait(TOPIC_ALERTS, alert.model_dump_json().encode(),
                                                          key=alert.vehicle_id.encode())
            except Exception:
                log.exception("sweep failed")

    async def baseline_loop(self) -> None:
        while True:
            await asyncio.sleep(30)
            try:
                if self.engine.baselines:
                    await self.redis.hset("baseline", mapping={
                        k: json.dumps([w.n, w.mean, w.m2]) for k, w in self.engine.baselines.items()})
            except Exception:
                log.exception("baseline checkpoint failed")

    async def lag_loop(self) -> None:
        while True:
            await asyncio.sleep(5)
            try:
                for tp in self.consumer.assignment():
                    hw = self.consumer.highwater(tp)
                    pos = await self.consumer.position(tp)
                    if hw is not None:
                        LAG.labels(str(tp.partition)).set(max(0, hw - pos))
            except Exception:
                pass


async def main() -> None:
    start_http_server(METRICS_PORT)
    await Processor().run()


if __name__ == "__main__":
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(name)s %(levelname)s %(message)s")
    logging.getLogger("aiokafka").setLevel(logging.WARNING)
    asyncio.run(main())

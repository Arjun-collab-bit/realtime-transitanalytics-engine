"""Alert dispatcher: Kafka alerts -> dedupe and cooldown in Redis -> notification sinks.

Routing by severity (Phase 3 design):

    CRITICAL -> PagerDuty + Slack + dashboard
    HIGH     -> Slack + dashboard
    MEDIUM   -> operations webhook + dashboard

Exactly-once notifications on top of at-least-once Kafka:
1. alert:sent:{alert_id} exists -> a replayed alert (same deterministic id)
   that was already delivered is dropped.
2. SET cooldown:{vehicle}:{type} NX EX 900 -> at most one notification per
   vehicle and incident type in 15 minutes, even across processor restarts.
   The key holds the alert_id, so a replay of the alert that made the claim
   is still delivered.
3. alert:sent:{alert_id} is written only after delivery.
Kafka offsets are committed after the alerts in a batch were handled.

External sinks are optional. Without SLACK_WEBHOOK_URL, PAGERDUTY_ROUTING_KEY
or OPS_WEBHOOK_URL the dispatcher logs what it would have sent, so the whole
flow runs locally without accounts. Failed deliveries are retried with
backoff and then parked in the Redis list alerts:failed for inspection.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time

import clickhouse_connect
import httpx
import redis.asyncio as aioredis
from aiokafka import AIOKafkaConsumer
from prometheus_client import Counter, start_http_server
from pydantic import ValidationError

from transit_common.models import ALERT_COOLDOWN_S, TOPIC_ALERTS, Alert, Severity

log = logging.getLogger("dispatcher")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
SLACK_WEBHOOK_URL = os.getenv("SLACK_WEBHOOK_URL", "")
PAGERDUTY_ROUTING_KEY = os.getenv("PAGERDUTY_ROUTING_KEY", "")
OPS_WEBHOOK_URL = os.getenv("OPS_WEBHOOK_URL", "")
METRICS_PORT = int(os.getenv("METRICS_PORT", "9102"))
COOLDOWN_S = int(os.getenv("ALERT_COOLDOWN_S", str(ALERT_COOLDOWN_S)))

RECEIVED = Counter("dispatcher_alerts_received_total", "Alerts read from Kafka")
SUPPRESSED = Counter("dispatcher_alerts_suppressed_total", "Alerts not sent", ["reason"])
SENT = Counter("dispatcher_notifications_total", "Notifications by channel and outcome", ["channel", "outcome"])

ROUTES = {
    Severity.CRITICAL: ["pagerduty", "slack", "dashboard"],
    Severity.HIGH: ["slack", "dashboard"],
    Severity.MEDIUM: ["webhook", "dashboard"],
}


class Dispatcher:
    def __init__(self) -> None:
        self.redis = aioredis.from_url(REDIS_URL, decode_responses=True)
        self.http = httpx.AsyncClient(timeout=5.0)
        self.ch = None
        self.consumer: AIOKafkaConsumer | None = None

    async def connect(self) -> None:
        for _ in range(90):
            try:
                await self.redis.ping()
                self.ch = await clickhouse_connect.get_async_client(
                    host=os.getenv("CLICKHOUSE_HOST", "localhost"), port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
                    username=os.getenv("CLICKHOUSE_USER", "transit"),
                    password=os.getenv("CLICKHOUSE_PASSWORD", "transit"),
                    database=os.getenv("CLICKHOUSE_DB", "transit"))
                self.consumer = AIOKafkaConsumer(
                    TOPIC_ALERTS, bootstrap_servers=BOOTSTRAP, group_id="alert-dispatch-group",
                    enable_auto_commit=False, auto_offset_reset="earliest")
                await self.consumer.start()
                return
            except Exception as exc:
                log.warning("dependencies not ready (%s), retrying", exc)
                if self.consumer is not None:
                    try:
                        await self.consumer.stop()
                    except Exception:
                        pass
                    self.consumer = None
                await asyncio.sleep(2)
        raise SystemExit("could not connect")

    # ------------------------------------------------------------------ sinks
    async def _post(self, channel: str, url: str, payload: dict) -> bool:
        for attempt in range(3):
            try:
                r = await self.http.post(url, json=payload)
                if r.status_code < 300:
                    return True
                log.warning("%s returned %s", channel, r.status_code)
            except httpx.HTTPError as exc:
                log.warning("%s delivery failed: %s", channel, exc)
            await asyncio.sleep(2 ** attempt)
        return False

    async def send(self, channel: str, a: Alert) -> bool:
        text = f"[{a.severity.value}] {a.alert_type.value} - {a.message} (route {a.route_id})"
        if channel == "dashboard":
            js = a.model_dump_json()
            pipe = self.redis.pipeline(transaction=False)
            pipe.lpush("alerts:recent", js)
            pipe.ltrim("alerts:recent", 0, 199)
            pipe.publish("alerts:live", js)
            await pipe.execute()
            return True
        if channel == "slack":
            if not SLACK_WEBHOOK_URL:
                log.info("SLACK (not configured, logged only): %s", text)
                return True
            return await self._post("slack", SLACK_WEBHOOK_URL, {"text": text})
        if channel == "pagerduty":
            if not PAGERDUTY_ROUTING_KEY:
                log.info("PAGERDUTY (not configured, logged only): %s", text)
                return True
            return await self._post("pagerduty", "https://events.pagerduty.com/v2/enqueue", {
                "routing_key": PAGERDUTY_ROUTING_KEY, "event_action": "trigger", "dedup_key": a.alert_id,
                "payload": {"summary": text, "source": a.vehicle_id, "severity": "critical",
                            "custom_details": a.details}})
        if channel == "webhook":
            if not OPS_WEBHOOK_URL:
                log.info("WEBHOOK (not configured, logged only): %s", text)
                return True
            return await self._post("webhook", OPS_WEBHOOK_URL, json.loads(a.model_dump_json()))
        return False

    # ------------------------------------------------------------------ main
    async def handle(self, a: Alert) -> None:
        RECEIVED.inc()
        sent_key = f"alert:sent:{a.alert_id}"
        if await self.redis.exists(sent_key):
            SUPPRESSED.labels("duplicate").inc()       # replay of an alert already delivered
            return
        cd_key = f"cooldown:{a.vehicle_id}:{a.alert_type.value}"
        if not await self.redis.set(cd_key, a.alert_id, nx=True, ex=COOLDOWN_S):
            # The claim may be our own from before a crash (same alert_id): then deliver.
            if await self.redis.get(cd_key) != a.alert_id:
                SUPPRESSED.labels("cooldown").inc()
                return
        channels = ROUTES[a.severity]
        results = await asyncio.gather(*(self.send(c, a) for c in channels), return_exceptions=True)
        delivered = []
        for c, ok in zip(channels, results):
            good = ok is True
            SENT.labels(c, "ok" if good else "failed").inc()
            if good:
                delivered.append(c)
            else:
                await self.redis.lpush("alerts:failed", json.dumps(
                    {"channel": c, "alert": json.loads(a.model_dump_json()), "error": str(ok), "ts": time.time()}))
        try:
            await self.ch.insert("alerts", [[a.alert_id, a.alert_type.value, a.severity.value, a.vehicle_id,
                                             a.route_id, a.ts, a.lat, a.lon, a.message, delivered]],
                                 column_names=["alert_id", "alert_type", "severity", "vehicle_id", "route_id",
                                               "ts", "lat", "lon", "message", "channels"])
        except Exception as exc:
            log.warning("could not store alert history: %s", exc)
        # marked as sent only after delivery: a crash before this line re-sends on
        # replay (PagerDuty also dedupes on dedup_key=alert_id), it never loses one
        await self.redis.set(sent_key, "1", ex=7 * 24 * 3600)
        log.info("dispatched %s %s %s via %s", a.severity.value, a.alert_type.value, a.vehicle_id, delivered)

    async def run(self) -> None:
        await self.connect()
        log.info("dispatching alerts from %s", TOPIC_ALERTS)
        while True:
            batches = await self.consumer.getmany(timeout_ms=500, max_records=500)
            for _tp, records in batches.items():
                for rec in records:
                    try:
                        alert = Alert.model_validate_json(rec.value)
                    except ValidationError as exc:
                        SUPPRESSED.labels("invalid").inc()
                        log.warning("invalid alert at offset %s: %s", rec.offset, exc)
                        continue
                    await self.handle(alert)
            if batches:
                await self.consumer.commit()


async def main() -> None:
    start_http_server(METRICS_PORT)
    await Dispatcher().run()


if __name__ == "__main__":
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(name)s %(levelname)s %(message)s")
    logging.getLogger("aiokafka").setLevel(logging.WARNING)
    asyncio.run(main())

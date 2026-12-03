"""One Redis Pub/Sub subscription per API process, fanned out to many sockets.

Design (and why):

* One subscription per process. A naive gateway opens one Redis subscription
  per WebSocket; with thousands of dashboards that multiplies connections.
* Coalescing. The processor publishes small batches several times a second
  per route. Forwarding each to every client costs (messages x clients)
  sends per second. Instead, updates are collected for FLUSH_S seconds and
  every client gets ONE frame per tick. The frame text for the full fleet,
  and the fragment for each route, is built once per tick and shared by
  every client that wants it, so the cost per client is a single send.
* Bounded queues. A slow client cannot make the server buffer without
  limit: if its queue is full, the oldest frame is dropped (a newer position
  supersedes an older one). Clients that keep falling behind are closed.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from collections import defaultdict
from dataclasses import dataclass, field

from prometheus_client import Counter, Gauge, Histogram

log = logging.getLogger("broadcaster")

WS_ACTIVE = Gauge("ws_active_connections", "Open WebSocket connections", ["stream"])
WS_SENT = Counter("ws_messages_sent_total", "Frames queued to WebSocket clients", ["stream"])
WS_DROPPED = Counter("ws_messages_dropped_total", "Frames dropped for slow clients", ["stream"])
FLUSH_SECONDS = Histogram("ws_flush_seconds", "Time to build and queue one broadcast tick",
                          buckets=(0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25))

FLUSH_S = float(os.getenv("WS_FLUSH_S", "0.5"))
QUEUE_SIZE = 8
MAX_DROPS_BEFORE_CLOSE = 120
MAX_ROUTES_PER_SOCKET = 10


@dataclass(eq=False)
class Client:
    stream: str                                   # "vehicles" or "alerts"
    routes: set[str] = field(default_factory=set)  # empty = all routes
    bbox: tuple[float, float, float, float] | None = None   # west, south, east, north
    queue: asyncio.Queue = field(default_factory=lambda: asyncio.Queue(maxsize=QUEUE_SIZE))
    dropped: int = 0
    too_slow: bool = False

    def offer(self, msg: str) -> None:
        if self.queue.full():
            try:
                self.queue.get_nowait()           # drop the oldest frame
            except asyncio.QueueEmpty:
                pass
            self.dropped += 1
            WS_DROPPED.labels(self.stream).inc()
            if self.dropped > MAX_DROPS_BEFORE_CLOSE:
                self.too_slow = True
        self.queue.put_nowait(msg)
        WS_SENT.labels(self.stream).inc()


class Broadcaster:
    def __init__(self, redis):
        self.redis = redis
        self.clients: set[Client] = set()
        self._pending: dict[str, list[str]] = defaultdict(list)   # route -> raw JSON arrays
        self._tasks: list[asyncio.Task] = []

    def start(self) -> None:
        self._tasks = [asyncio.create_task(self._listen()), asyncio.create_task(self._flush_loop())]

    async def stop(self) -> None:
        for t in self._tasks:
            t.cancel()

    def register(self, client: Client) -> None:
        self.clients.add(client)
        WS_ACTIVE.labels(client.stream).inc()

    def unregister(self, client: Client) -> None:
        if client in self.clients:
            self.clients.discard(client)
            WS_ACTIVE.labels(client.stream).dec()

    async def _listen(self) -> None:
        while True:
            try:
                pubsub = self.redis.pubsub()
                await pubsub.psubscribe("route_tracking:*")
                await pubsub.subscribe("alerts:live")
                log.info("broadcaster subscribed to redis")
                async for msg in pubsub.listen():
                    if msg["type"] not in ("message", "pmessage"):
                        continue
                    channel = msg["channel"]
                    if channel == "alerts:live":      # alerts are rare: send at once
                        for c in list(self.clients):
                            if c.stream == "alerts":
                                c.offer(msg["data"])
                    else:
                        self._pending[channel.split(":", 1)[1]].append(msg["data"])
            except asyncio.CancelledError:
                raise
            except Exception as exc:              # redis restart / failover
                log.warning("redis pubsub lost (%s); reconnecting in 1s", exc)
                await asyncio.sleep(1)

    async def _flush_loop(self) -> None:
        while True:
            await asyncio.sleep(FLUSH_S)
            if not self._pending:
                continue
            pending, self._pending = self._pending, defaultdict(list)
            with FLUSH_SECONDS.time():
                self._flush(pending)

    def _flush(self, pending: dict[str, list[str]]) -> None:
        # route -> "obj,obj,..." (array contents without brackets), built once
        fragments = {}
        for route, arrays in pending.items():
            parts = [a[1:-1] for a in arrays if len(a) > 2]
            if parts:
                fragments[route] = ",".join(parts)
        if not fragments:
            return
        full_frame = None
        parsed_all = None
        for c in list(self.clients):
            if c.stream != "vehicles":
                continue
            if c.bbox is not None:
                if parsed_all is None:
                    parsed_all = json.loads("[" + ",".join(fragments.values()) + "]")
                w, s, e, n = c.bbox
                inside = [v for v in parsed_all if (not c.routes or v["route_id"] in c.routes)
                          and w <= v["lon"] <= e and s <= v["lat"] <= n]
                if inside:
                    c.offer(json.dumps(inside))
            elif not c.routes:
                if full_frame is None:
                    full_frame = "[" + ",".join(fragments.values()) + "]"
                c.offer(full_frame)
            else:
                parts = [fragments[r] for r in c.routes if r in fragments]
                if parts:
                    c.offer("[" + ",".join(parts) + "]")

"""Synthetic fleet simulator (Phase 1 data generator, extended for Phase 3).

Drives NUM_VEHICLES buses along the route network and publishes one GPS ping
per vehicle per second to Kafka. To exercise every alert rule it injects:

* late departures  -> minor / severe delays and, through them, bus bunching
* breakdowns       -> vehicle stops on the road for several minutes
* long dwells      -> vehicle stays inside a stop geofence too long
* detours          -> vehicle leaves the route corridor (off-route)
* signal loss      -> vehicle stops sending for a while
* bad messages     -> malformed payloads (tests the dead-letter path)
* duplicates       -> the same ping sent twice (tests idempotent processing)
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import random
import time
import uuid
from dataclasses import dataclass

from aiokafka import AIOKafkaProducer

from transit_common.geo import offset_point
from transit_common.network import HEADWAY_S, SCHEDULED_SPEED_MPS, Shape, load_network
from transit_common.models import TOPIC_POSITIONS

log = logging.getLogger("simulator")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
NUM_VEHICLES = int(os.getenv("NUM_VEHICLES", "300"))
TICK_S = float(os.getenv("TICK_S", "1.0"))
SEED = int(os.getenv("SIM_SEED", "42"))
# incident rates are per vehicle per tick
P_BREAKDOWN = float(os.getenv("P_BREAKDOWN", "0.00008"))
P_LONG_DWELL = float(os.getenv("P_LONG_DWELL", "0.002"))     # per stop visit
P_DETOUR = float(os.getenv("P_DETOUR", "0.00006"))
P_SIGNAL_LOSS = float(os.getenv("P_SIGNAL_LOSS", "0.00005"))
P_BAD_MESSAGE = float(os.getenv("P_BAD_MESSAGE", "0.00002"))
P_DUPLICATE = float(os.getenv("P_DUPLICATE", "0.0005"))
LONG_DWELL_S = float(os.getenv("LONG_DWELL_S", "360"))
SIGNAL_LOSS_S = float(os.getenv("SIM_SIGNAL_LOSS_S", "400"))


@dataclass
class Vehicle:
    vehicle_id: str
    route_id: str
    direction: int
    shape: Shape
    trip_seq: int = 0
    trip_id: str = ""
    trip_start_ts: float = 0.0     # scheduled start
    depart_ts: float = 0.0         # actual start (later than scheduled when late)
    dist_m: float = 0.0
    speed_mps: float = 0.0
    seq: int = 0
    dwell_until: float = 0.0
    last_stop_idx: int = 0
    blocked_until: float = 0.0     # breakdown / long dwell
    detour_until: float = 0.0
    silent_until: float = 0.0
    pace: float = 1.0              # driver / traffic factor around the schedule
    finished_at: float = 0.0


class Fleet:
    def __init__(self, n: int, rng: random.Random):
        self.rng = rng
        self.vehicles: list[Vehicle] = []
        network = load_network()
        shapes = [s for r in network.values() for s in r.shapes.values()]
        now = time.time()
        per_shape = [0] * len(shapes)
        for i in range(n):
            per_shape[i % len(shapes)] += 1
        for i in range(n):
            si = i % len(shapes)
            shape = shapes[si]
            v = Vehicle(f"BUS-{i + 1:04d}", shape.route_id, shape.direction, shape)
            # spread a shape's buses evenly over one trip: headway = trip time / buses
            slot = i // len(shapes)
            headway = max(HEADWAY_S / 2, shape.trip_duration_s / per_shape[si])
            ago = (slot * headway) % shape.trip_duration_s + rng.uniform(0, 20)
            self._start_trip(v, now - ago, initial=True)
            self.vehicles.append(v)

    def _start_trip(self, v: Vehicle, sched_start: float, initial: bool = False) -> None:
        v.trip_seq += 1
        v.trip_id = f"{v.vehicle_id}-T{v.trip_seq:03d}-{int(sched_start)}"
        v.trip_start_ts = sched_start
        r = self.rng.random()                     # late departure distribution
        if r < 0.70:
            late = self.rng.uniform(-30, 90)
        elif r < 0.90:
            late = self.rng.uniform(150, 500)
        else:
            late = self.rng.uniform(650, 1000)
        v.depart_ts = sched_start + late
        v.pace = self.rng.uniform(0.9, 1.1)
        v.last_stop_idx = 0
        v.dwell_until = 0.0
        if initial:
            # place the vehicle where it would be now given its actual start
            elapsed = max(0.0, time.time() - v.depart_ts)
            v.dist_m = min(v.shape.polyline.length_m * 0.95, elapsed * SCHEDULED_SPEED_MPS * 0.8)
            v.last_stop_idx = sum(1 for s in v.shape.stops if s.dist_m <= v.dist_m) - 1
        else:
            v.dist_m = 0.0

    def step(self, v: Vehicle, now: float, dt: float) -> None:
        rng = self.rng
        shape = v.shape
        if v.finished_at:                         # layover, then the opposite direction
            if now - v.finished_at > 60:
                v.direction = 1 - v.direction
                v.shape = load_network()[v.route_id].shapes[v.direction]
                v.finished_at = 0.0
                self._start_trip(v, now - rng.uniform(-30, 120))
            v.speed_mps = 0.0
            return
        if now < v.depart_ts or now < v.blocked_until or now < v.dwell_until:
            v.speed_mps = 0.0
            return
        if rng.random() < P_BREAKDOWN:
            v.blocked_until = now + rng.uniform(240, 600)
            log.info("incident breakdown %s on %s", v.vehicle_id, v.route_id)
        if rng.random() < P_DETOUR:
            v.detour_until = now + rng.uniform(40, 90)
            log.info("incident detour %s on %s", v.vehicle_id, v.route_id)
        if rng.random() < P_SIGNAL_LOSS:
            v.silent_until = now + SIGNAL_LOSS_S
            log.info("incident signal-loss %s on %s", v.vehicle_id, v.route_id)
        target = SCHEDULED_SPEED_MPS * v.pace * rng.uniform(0.85, 1.15)
        v.speed_mps = v.speed_mps + (target - v.speed_mps) * 0.5
        v.dist_m += v.speed_mps * dt
        # arrive at the next stop: dwell
        nxt = v.last_stop_idx + 1
        if nxt < len(shape.stops) and v.dist_m >= shape.stops[nxt].dist_m:
            v.dist_m = shape.stops[nxt].dist_m
            v.last_stop_idx = nxt
            v.speed_mps = 0.0
            if rng.random() < P_LONG_DWELL:
                v.dwell_until = now + LONG_DWELL_S
                log.info("incident long-dwell %s at %s", v.vehicle_id, shape.stops[nxt].stop_id)
            else:
                v.dwell_until = now + rng.uniform(10, 35)
        if v.dist_m >= shape.polyline.length_m:
            v.dist_m = shape.polyline.length_m
            v.finished_at = now

    def ping(self, v: Vehicle, now: float) -> dict | None:
        if now < v.silent_until:
            return None
        lat, lon, brg = v.shape.polyline.point_at(v.dist_m)
        if now < v.detour_until:                  # drive ~300 m beside the corridor
            lat, lon = offset_point(lat, lon, (brg + 90) % 360, 300)
        # GPS noise of a few metres
        lat, lon = offset_point(lat, lon, self.rng.uniform(0, 360), abs(self.rng.gauss(0, 4)))
        v.seq += 1
        return {
            "event_id": uuid.uuid4().hex,
            "vehicle_id": v.vehicle_id,
            "route_id": v.route_id,
            "direction": v.direction,
            "trip_id": v.trip_id,
            "trip_start_ts": v.trip_start_ts,
            "ts": now,
            "seq": v.seq,
            "lat": round(lat, 6),
            "lon": round(lon, 6),
            "speed_mps": round(v.speed_mps, 2),
            "bearing": round(brg, 1),
        }


async def run() -> None:
    rng = random.Random(SEED)
    fleet = Fleet(NUM_VEHICLES, rng)
    producer = AIOKafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        acks="all",                    # wait for all in-sync replicas
        enable_idempotence=True,       # no duplicates from producer retries
        linger_ms=20,
        compression_type="lz4",
    )
    for attempt in range(60):
        try:
            await producer.start()
            break
        except Exception as exc:  # broker not ready yet
            log.warning("kafka not ready (%s), retrying", exc)
            await asyncio.sleep(2)
    else:
        raise SystemExit("could not connect to kafka")
    log.info("simulating %d vehicles on %d routes -> %s", NUM_VEHICLES, len(load_network()), TOPIC_POSITIONS)
    sent = 0
    last_report = time.time()
    try:
        while True:
            tick_start = time.time()
            futures = []
            for v in fleet.vehicles:
                fleet.step(v, tick_start, TICK_S)
                msg = fleet.ping(v, tick_start)
                if msg is None:
                    continue
                # keyed by route: all buses of a route land in one partition, so the
                # processor instance that owns it sees the whole route (bunching),
                # and each vehicle's pings stay in order
                key = v.route_id.encode()
                if rng.random() < P_BAD_MESSAGE:
                    bad = dict(msg, lat=999.0)            # invalid latitude
                    futures.append(await producer.send(TOPIC_POSITIONS, json.dumps(bad).encode(), key=key))
                payload = json.dumps(msg).encode()
                futures.append(await producer.send(TOPIC_POSITIONS, payload, key=key))
                if rng.random() < P_DUPLICATE:            # at-least-once redelivery
                    futures.append(await producer.send(TOPIC_POSITIONS, payload, key=key))
            await asyncio.gather(*futures)
            sent += len(futures)
            if tick_start - last_report >= 30:
                log.info("published %d messages in the last %.0fs", sent, tick_start - last_report)
                sent, last_report = 0, tick_start
            await asyncio.sleep(max(0.0, TICK_S - (time.time() - tick_start)))
    finally:
        await producer.stop()


if __name__ == "__main__":
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(name)s %(levelname)s %(message)s")
    logging.getLogger("aiokafka").setLevel(logging.WARNING)
    asyncio.run(run())

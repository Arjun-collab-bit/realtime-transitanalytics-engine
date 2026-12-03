"""Stream-processing logic: enrichment, delay, incident rules and anomaly scoring.

This module has no I/O. The processor service feeds it validated events and
writes what it returns to Redis, ClickHouse and Kafka. Keeping the logic pure
makes every rule unit-testable without Kafka or Docker.

Rules (Phase 3 design, Table "Rules Based Alerting"):

=================  ==========================================  ==========
Incident           Trigger                                     Severity
=================  ==========================================  ==========
SEVERE_DELAY       delay > 600 s for 3 consecutive pings       HIGH
OFF_ROUTE          > 200 m from the route for 3 pings          CRITICAL
EXCESSIVE_DWELL    speed ~0 inside a stop geofence > 300 s     MEDIUM
SIGNAL_LOSS        no ping for > 300 s during an active trip   HIGH
BUS_BUNCHING       scheduled headway to bus ahead < 90 s       MEDIUM
DELAY_ANOMALY      |z| > 3 against the route/segment/hour base HIGH
=================  ==========================================  ==========
"""
from __future__ import annotations

import math
import os
import time
from dataclasses import dataclass, field

from .models import (
    ALERT_COOLDOWN_S, SEVERITY_BY_TYPE, Alert, AlertType, DelayStatus,
    VehiclePosition, VehicleState, alert_id_for, classify_delay,
)
from .network import Shape, get_shape

OFF_ROUTE_M = float(os.getenv("OFF_ROUTE_M", "200"))
CONSECUTIVE_PINGS = int(os.getenv("CONSECUTIVE_PINGS", "3"))
DWELL_LIMIT_S = float(os.getenv("DWELL_LIMIT_S", "300"))
SIGNAL_LOSS_S = float(os.getenv("SIGNAL_LOSS_S", "300"))
BUNCHING_S = float(os.getenv("BUNCHING_S", "90"))
Z_THRESHOLD = float(os.getenv("Z_THRESHOLD", "3.0"))
Z_MIN_SAMPLES = int(os.getenv("Z_MIN_SAMPLES", "300"))
STOP_GEOFENCE_M = 30.0


@dataclass
class Welford:
    """Running mean and variance (Welford's algorithm), mergeable and serialisable."""
    n: int = 0
    mean: float = 0.0
    m2: float = 0.0

    def add(self, x: float) -> None:
        self.n += 1
        d = x - self.mean
        self.mean += d / self.n
        self.m2 += d * (x - self.mean)

    @property
    def std(self) -> float:
        return math.sqrt(self.m2 / (self.n - 1)) if self.n > 1 else 0.0

    def z(self, x: float) -> float:
        s = self.std
        return 0.0 if s == 0 else (x - self.mean) / s


@dataclass
class Track:
    """Per-vehicle state kept between pings (the 'keyed state' of the job)."""
    vehicle_id: str
    route_id: str = ""
    direction: int = 0
    trip_id: str = ""
    last_seq: int = -1
    last_ts: float = 0.0
    dist_m: float = 0.0
    speed_mps: float = 0.0
    lat: float = 0.0
    lon: float = 0.0
    off_route_count: int = 0
    severe_count: int = 0
    dwell_start: float | None = None
    signal_lost: bool = False
    partition: int | None = None   # Kafka partition that delivered the last ping
    last_alert: dict[str, float] = field(default_factory=dict)


class DropReason:
    DUPLICATE = "duplicate"
    OUT_OF_ORDER = "out_of_order"


@dataclass
class Result:
    state: VehicleState | None
    alerts: list[Alert]
    dropped: str | None = None


class Engine:
    def __init__(self) -> None:
        self.tracks: dict[str, Track] = {}
        self.baselines: dict[str, Welford] = {}
        # shape key -> vehicle_id -> track, for headway / bunching checks
        self.by_shape: dict[str, dict[str, Track]] = {}

    # ------------------------------------------------------------------ helpers
    def restore_track(self, vehicle_id: str, trip_id: str, last_seq: int, last_ts: float,
                      dist_m: float, route_id: str, direction: int) -> None:
        """Seed a track from the Redis checkpoint after a restart."""
        t = Track(vehicle_id, route_id, direction, trip_id, last_seq, last_ts, dist_m)
        self.tracks[vehicle_id] = t
        self.by_shape.setdefault(f"{route_id}:{direction}", {})[vehicle_id] = t

    def _baseline_key(self, route_id: str, direction: int, stop_idx: int, ts: float) -> str:
        hour = time.gmtime(ts).tm_hour
        return f"{route_id}:{direction}:{stop_idx // 4}:{hour}"

    def _alert(self, t: Track, kind: AlertType, ts: float, msg: str, **details) -> Alert | None:
        last = t.last_alert.get(kind.value)
        if last is not None and ts - last < ALERT_COOLDOWN_S:
            return None                           # cooldown: suppress repeats
        t.last_alert[kind.value] = ts
        return Alert(
            alert_id=alert_id_for(kind, t.vehicle_id, ts), alert_type=kind,
            severity=SEVERITY_BY_TYPE[kind], vehicle_id=t.vehicle_id, route_id=t.route_id,
            ts=ts, lat=t.lat, lon=t.lon, message=msg, details=details,
        )

    # ------------------------------------------------------------------ main step
    def process(self, p: VehiclePosition, now: float | None = None) -> Result:
        now = time.time() if now is None else now
        t = self.tracks.get(p.vehicle_id)
        if t is None:
            t = self.tracks[p.vehicle_id] = Track(p.vehicle_id)

        new_trip = p.trip_id != t.trip_id
        if not new_trip:
            # at-least-once delivery: drop replays and stale out-of-order pings
            if p.seq <= t.last_seq:
                if p.seq == t.last_seq:
                    return Result(None, [], DropReason.DUPLICATE)
                if p.ts <= t.last_ts + 30:        # a big jump forward means device reboot
                    return Result(None, [], DropReason.OUT_OF_ORDER)
            elif p.ts < t.last_ts:
                return Result(None, [], DropReason.OUT_OF_ORDER)
        else:
            old_key = f"{t.route_id}:{t.direction}"
            self.by_shape.get(old_key, {}).pop(t.vehicle_id, None)
            t.route_id, t.direction, t.trip_id = p.route_id, p.direction, p.trip_id
            t.dist_m, t.off_route_count, t.severe_count, t.dwell_start = 0.0, 0, 0, None
            self.by_shape.setdefault(f"{p.route_id}:{p.direction}", {})[p.vehicle_id] = t

        shape: Shape = get_shape(p.route_id, p.direction)
        match = shape.polyline.match(p.lat, p.lon, hint_m=None if new_trip else t.dist_m)
        alerts: list[Alert] = []
        t.last_seq, t.last_ts, t.speed_mps, t.lat, t.lon = p.seq, p.ts, p.speed_mps, p.lat, p.lon

        if t.signal_lost:
            t.signal_lost = False

        # ---- off-route: keep the last good position along the route
        if match.offset_m > OFF_ROUTE_M:
            t.off_route_count += 1
        else:
            t.off_route_count = 0
            t.dist_m = match.distance_along_m
        off_route = t.off_route_count >= CONSECUTIVE_PINGS
        if t.off_route_count == CONSECUTIVE_PINGS:
            a = self._alert(t, AlertType.OFF_ROUTE, p.ts,
                            f"{p.vehicle_id} is {match.offset_m:.0f} m off route {p.route_id}",
                            offset_m=round(match.offset_m, 1))
            if a:
                alerts.append(a)

        # ---- delay against the schedule (GTFS stop_times interpolation)
        delay = (p.ts - p.trip_start_ts) - shape.scheduled_elapsed_at(t.dist_m)
        status = DelayStatus.OFF_ROUTE if off_route else classify_delay(delay)

        t.severe_count = t.severe_count + 1 if delay > 600 else 0
        if t.severe_count == CONSECUTIVE_PINGS:
            a = self._alert(t, AlertType.SEVERE_DELAY, p.ts,
                            f"{p.vehicle_id} on {p.route_id} is {delay / 60:.1f} min late",
                            delay_s=round(delay))
            if a:
                alerts.append(a)

        # ---- excessive dwell inside a stop geofence
        stop = shape.stop_near(t.dist_m, STOP_GEOFENCE_M)
        if stop is not None and p.speed_mps < 0.5 and 0 < t.dist_m < shape.polyline.length_m - 1:
            if t.dwell_start is None:
                t.dwell_start = p.ts
            elif p.ts - t.dwell_start > DWELL_LIMIT_S:
                a = self._alert(t, AlertType.EXCESSIVE_DWELL, p.ts,
                                f"{p.vehicle_id} has been at {stop.name} for {(p.ts - t.dwell_start) / 60:.1f} min",
                                stop_id=stop.stop_id, dwell_s=round(p.ts - t.dwell_start))
                if a:
                    alerts.append(a)
        else:
            t.dwell_start = None

        # ---- bus bunching: scheduled-time gap to the bus ahead on the same shape
        if p.speed_mps > 1.0 and 200 < t.dist_m < shape.polyline.length_m - 200:
            ahead, gap = None, float("inf")
            for other in self.by_shape.get(shape.key, {}).values():
                if other is t or p.ts - other.last_ts > 30:
                    continue
                d = other.dist_m - t.dist_m
                if 0 < d < gap and other.dist_m < shape.polyline.length_m - 200:
                    ahead, gap = other, d
            if ahead is not None:
                headway = shape.scheduled_elapsed_at(ahead.dist_m) - shape.scheduled_elapsed_at(t.dist_m)
                if headway < BUNCHING_S:
                    a = self._alert(t, AlertType.BUS_BUNCHING, p.ts,
                                    f"{p.vehicle_id} is {headway:.0f} s behind {ahead.vehicle_id} on {p.route_id}",
                                    ahead=ahead.vehicle_id, headway_s=round(headway))
                    if a:
                        alerts.append(a)

        # ---- statistical anomaly: z-score against route/segment/hour baseline
        nxt = shape.next_stop(t.dist_m)
        stop_idx = shape.stops.index(nxt)
        base = self.baselines.setdefault(self._baseline_key(p.route_id, p.direction, stop_idx, p.ts), Welford())
        if base.n >= Z_MIN_SAMPLES and not off_route:
            z = base.z(delay)
            if z > Z_THRESHOLD and delay > 120:
                a = self._alert(t, AlertType.DELAY_ANOMALY, p.ts,
                                f"{p.vehicle_id} delay {delay / 60:.1f} min is unusual for {p.route_id} (z={z:.1f})",
                                z=round(z, 2), delay_s=round(delay), baseline_mean_s=round(base.mean),
                                baseline_std_s=round(base.std))
                if a:
                    alerts.append(a)
        if not off_route:
            base.add(delay)

        state = VehicleState(
            vehicle_id=p.vehicle_id, route_id=p.route_id, direction=p.direction, trip_id=p.trip_id,
            ts=p.ts, lat=p.lat, lon=p.lon, bearing=p.bearing, speed_mps=p.speed_mps,
            dist_along_m=round(t.dist_m, 1), offset_m=round(match.offset_m, 1), delay_s=round(delay, 1),
            status=status, next_stop=nxt.stop_id, processed_ts=now,
        )
        return Result(state, alerts)

    def sweep(self, now: float | None = None,
              partitions: set[int] | None = None) -> list[tuple[Track, Alert | None]]:
        """Event-loop timer: find vehicles that went silent during a trip.

        With partitions given, only vehicles last seen on those partitions are
        checked. After a rebalance another replica owns the rest, and they
        must not be reported as silent here.
        """
        now = time.time() if now is None else now
        out = []
        for t in self.tracks.values():
            if partitions is not None and t.partition not in partitions:
                continue
            if t.signal_lost or not t.trip_id or now - t.last_ts <= SIGNAL_LOSS_S:
                continue
            shape = get_shape(t.route_id, t.direction)
            if t.dist_m >= shape.polyline.length_m - 50:
                continue                          # trip ended normally
            t.signal_lost = True
            a = self._alert(t, AlertType.SIGNAL_LOSS, now,
                            f"No telemetry from {t.vehicle_id} on {t.route_id} for {(now - t.last_ts) / 60:.1f} min",
                            last_seen_ts=t.last_ts)
            out.append((t, a))
        return out

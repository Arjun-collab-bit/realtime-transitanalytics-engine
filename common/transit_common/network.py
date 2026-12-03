"""Static route network and schedule (a small GTFS-like dataset for Berlin).

The routes are synthetic: they connect real Berlin landmarks with straight
segments. Each route has two directions, a list of stops every ~400 m and a
schedule built the way GTFS stop_times.txt works: a planned running speed plus
a planned dwell time at each stop. The delay of a vehicle is the difference
between when it reached its current position and when the schedule said it
would be there.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from functools import lru_cache

from .geo import Polyline

# route_id -> (display name, colour, waypoints [(lat, lon)])
ROUTE_DEFS: dict[str, tuple[str, str, list[tuple[float, float]]]] = {
    "M10": ("M10 Hauptbahnhof - Warschauer Str", "#e11d48", [
        (52.5251, 13.3694), (52.5321, 13.3886), (52.5383, 13.3963),
        (52.5415, 13.4122), (52.5356, 13.4278), (52.5196, 13.4389), (52.5052, 13.4497)]),
    "100": ("100 Zoo - Alexanderplatz", "#f59e0b", [
        (52.5069, 13.3324), (52.5145, 13.3501), (52.5163, 13.3777),
        (52.5170, 13.3889), (52.5190, 13.4010), (52.5219, 13.4132)]),
    "M29": ("M29 Roseneck - Hermannplatz", "#8b5cf6", [
        (52.4836, 13.2869), (52.4960, 13.3050), (52.5030, 13.3270),
        (52.5060, 13.3490), (52.5096, 13.3760), (52.4990, 13.3980), (52.4870, 13.4247)]),
    "M41": ("M41 Hauptbahnhof - Sonnenallee", "#10b981", [
        (52.5251, 13.3694), (52.5170, 13.3720), (52.5096, 13.3760),
        (52.4977, 13.3913), (52.4925, 13.4080), (52.4870, 13.4247), (52.4730, 13.4560)]),
    "200": ("200 Zoo - Prenzlauer Berg", "#0ea5e9", [
        (52.5069, 13.3324), (52.5080, 13.3550), (52.5096, 13.3760),
        (52.5130, 13.3950), (52.5219, 13.4132), (52.5310, 13.4190), (52.5390, 13.4240)]),
    "M48": ("M48 Steglitz - Alexanderplatz", "#64748b", [
        (52.4560, 13.3220), (52.4700, 13.3380), (52.4840, 13.3530),
        (52.4960, 13.3650), (52.5096, 13.3760), (52.5150, 13.3950), (52.5219, 13.4132)]),
}

# Further routes are generated between Berlin districts so a fleet of a few
# hundred buses runs at realistic headways (several minutes) instead of
# crowding six lines. The generator is seeded: every service builds exactly
# the same network.
LANDMARKS: dict[str, tuple[float, float]] = {
    "Spandau": (52.5355, 13.2005), "Charlottenburg": (52.5160, 13.3040), "Wedding": (52.5490, 13.3590),
    "Pankow": (52.5690, 13.4020), "Weissensee": (52.5530, 13.4660), "Lichtenberg": (52.5110, 13.4990),
    "Friedrichshain": (52.5150, 13.4540), "Kreuzberg": (52.4990, 13.4030), "Neukoelln": (52.4810, 13.4350),
    "Tempelhof": (52.4700, 13.3850), "Schoeneberg": (52.4830, 13.3530), "Steglitz": (52.4560, 13.3220),
    "Wilmersdorf": (52.4870, 13.3210), "Moabit": (52.5300, 13.3420), "Mitte": (52.5200, 13.4050),
    "Treptow": (52.4930, 13.4720), "Tegel": (52.5880, 13.2880), "Reinickendorf": (52.5700, 13.3300),
    "Mariendorf": (52.4380, 13.3880), "Britz": (52.4430, 13.4330), "Dahlem": (52.4590, 13.2900),
    "Westend": (52.5170, 13.2650), "Prenzlauer Berg": (52.5390, 13.4240), "Rummelsburg": (52.4980, 13.4920),
}
_PALETTE = ["#ef4444", "#f97316", "#eab308", "#84cc16", "#14b8a6", "#06b6d4", "#3b82f6",
            "#6366f1", "#a855f7", "#ec4899", "#f43f5e", "#22d3ee", "#a3e635", "#fb923c"]
N_GENERATED_ROUTES = 34


def _generated_routes() -> dict[str, tuple[str, str, list[tuple[float, float]]]]:
    import math
    import random
    rng = random.Random(7)
    names = sorted(LANDMARKS)
    out: dict[str, tuple[str, str, list[tuple[float, float]]]] = {}
    pairs_seen: set[tuple[str, str]] = set()
    n = 0
    while len(out) < N_GENERATED_ROUTES:
        a, b = rng.sample(names, 2)
        (la, oa), (lb, ob) = LANDMARKS[a], LANDMARKS[b]
        span = math.hypot((la - lb) * 111_000, (oa - ob) * 68_000)
        if not 5_000 < span < 13_000 or (a, b) in pairs_seen or (b, a) in pairs_seen:
            continue
        pairs_seen.add((a, b))
        pts = [(la, oa)]
        for k in range(1, 4):                       # gently bent line, like a street route
            t = k / 4
            jlat, jlon = rng.uniform(-0.006, 0.006), rng.uniform(-0.009, 0.009)
            pts.append((la + (lb - la) * t + jlat, oa + (ob - oa) * t + jlon))
        pts.append((lb, ob))
        n += 1
        rid = str(100 + n * 3)
        out[rid] = (f"{rid} {a} - {b}", _PALETTE[n % len(_PALETTE)], pts)
    return out


ROUTE_DEFS.update(_generated_routes())

STOP_SPACING_M = 400.0
SCHEDULED_SPEED_MPS = 6.5      # ~23 km/h planned running speed between stops
SCHEDULED_DWELL_S = 20.0       # planned dwell time per stop
HEADWAY_S = 300                # a bus every 5 minutes per direction


@dataclass
class Stop:
    stop_id: str
    name: str
    lat: float
    lon: float
    dist_m: float


@dataclass
class Shape:
    """One direction of one route."""
    route_id: str
    direction: int
    polyline: Polyline
    stops: list[Stop] = field(default_factory=list)
    # scheduled seconds after trip start at which the bus departs each stop
    sched_depart_s: list[float] = field(default_factory=list)

    @property
    def key(self) -> str:
        return f"{self.route_id}:{self.direction}"

    @property
    def trip_duration_s(self) -> float:
        return self.sched_depart_s[-1]

    def scheduled_elapsed_at(self, dist_m: float) -> float:
        """Seconds after trip start at which the schedule expects the bus at dist_m."""
        stops, dep = self.stops, self.sched_depart_s
        if dist_m <= stops[0].dist_m:
            return 0.0
        for i in range(1, len(stops)):
            if dist_m <= stops[i].dist_m:
                seg = stops[i].dist_m - stops[i - 1].dist_m
                run = seg / SCHEDULED_SPEED_MPS
                frac = 0.0 if seg == 0 else (dist_m - stops[i - 1].dist_m) / seg
                return dep[i - 1] + frac * run
        return dep[-1]

    def next_stop(self, dist_m: float) -> Stop:
        for s in self.stops:
            if s.dist_m >= dist_m:
                return s
        return self.stops[-1]

    def stop_near(self, dist_m: float, radius_m: float = 30.0) -> Stop | None:
        """The stop whose geofence (radius along the route) contains dist_m."""
        for s in self.stops:
            if abs(s.dist_m - dist_m) <= radius_m:
                return s
        return None


@dataclass
class Route:
    route_id: str
    name: str
    color: str
    shapes: dict[int, Shape]


def _build_shape(route_id: str, direction: int, waypoints: list[tuple[float, float]]) -> Shape:
    pts = waypoints if direction == 0 else list(reversed(waypoints))
    line = Polyline(pts)
    n_stops = max(2, int(line.length_m // STOP_SPACING_M) + 1)
    stops: list[Stop] = []
    for i in range(n_stops):
        d = line.length_m * i / (n_stops - 1)
        lat, lon, _ = line.point_at(d)
        stops.append(Stop(f"{route_id}-{direction}-{i:02d}", f"{route_id} stop {i + 1}", lat, lon, d))
    dep, t = [], 0.0
    for i, s in enumerate(stops):
        if i > 0:
            t += (s.dist_m - stops[i - 1].dist_m) / SCHEDULED_SPEED_MPS
        t += SCHEDULED_DWELL_S if 0 < i < len(stops) - 1 else 0.0
        dep.append(t)
    return Shape(route_id, direction, line, stops, dep)


@lru_cache(maxsize=1)
def load_network() -> dict[str, Route]:
    routes: dict[str, Route] = {}
    for rid, (name, color, wps) in ROUTE_DEFS.items():
        routes[rid] = Route(rid, name, color, {d: _build_shape(rid, d, wps) for d in (0, 1)})
    return routes


def get_shape(route_id: str, direction: int) -> Shape:
    return load_network()[route_id].shapes[direction]


def segment_path(shape: Shape, stop_idx: int) -> list[list[float]]:
    """[[lon, lat], ...] of the stretch between stop stop_idx-1 and stop stop_idx."""
    i = max(1, min(stop_idx, len(shape.stops) - 1))
    d0, d1 = shape.stops[i - 1].dist_m, shape.stops[i].dist_m
    line = shape.polyline
    pts = [line.point_at(d0)[:2]]
    pts += [p for p, c in zip(line.points, line.cum) if d0 < c < d1]
    pts.append(line.point_at(d1)[:2])
    return [[lon, lat] for lat, lon in pts]


def route_geojson(route_id: str) -> dict:
    """GeoJSON FeatureCollection for one route: its line and its stops."""
    route = load_network()[route_id]
    shape = route.shapes[0]
    features = [{
        "type": "Feature",
        "properties": {"route_id": route_id, "name": route.name, "color": route.color},
        "geometry": {"type": "LineString", "coordinates": [[lon, lat] for lat, lon in shape.polyline.points]},
    }]
    for s in shape.stops:
        features.append({
            "type": "Feature",
            "properties": {"stop_id": s.stop_id, "name": s.name, "route_id": route_id},
            "geometry": {"type": "Point", "coordinates": [s.lon, s.lat]},
        })
    return {"type": "FeatureCollection", "features": features}

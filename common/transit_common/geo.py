"""Small geospatial helpers: distances, bearings and map matching.

Map matching projects a raw GPS point onto a route polyline. It returns how
far along the route the vehicle is (used for the schedule comparison) and how
far it is from the route (used for off-route detection).
"""
from __future__ import annotations

import math
from dataclasses import dataclass

EARTH_RADIUS_M = 6_371_000.0


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance in metres."""
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = p2 - p1
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_RADIUS_M * math.asin(math.sqrt(a))


def bearing_deg(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Initial bearing from point 1 to point 2, 0..360 degrees."""
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dl = math.radians(lon2 - lon1)
    x = math.sin(dl) * math.cos(p2)
    y = math.cos(p1) * math.sin(p2) - math.sin(p1) * math.cos(p2) * math.cos(dl)
    return (math.degrees(math.atan2(x, y)) + 360.0) % 360.0


def offset_point(lat: float, lon: float, bearing: float, dist_m: float) -> tuple[float, float]:
    """Move a point dist_m metres along a bearing (small-distance approximation)."""
    b = math.radians(bearing)
    dlat = dist_m * math.cos(b) / EARTH_RADIUS_M
    dlon = dist_m * math.sin(b) / (EARTH_RADIUS_M * math.cos(math.radians(lat)))
    return lat + math.degrees(dlat), lon + math.degrees(dlon)


@dataclass(frozen=True)
class MatchResult:
    distance_along_m: float   # metres from the start of the route
    offset_m: float           # perpendicular distance from the route
    segment_index: int


class Polyline:
    """A route shape with cumulative distances, for interpolation and matching."""

    def __init__(self, points: list[tuple[float, float]]):
        if len(points) < 2:
            raise ValueError("a polyline needs at least two points")
        self.points = points
        self.cum: list[float] = [0.0]
        for (a_lat, a_lon), (b_lat, b_lon) in zip(points, points[1:]):
            self.cum.append(self.cum[-1] + haversine_m(a_lat, a_lon, b_lat, b_lon))
        self.length_m = self.cum[-1]
        # local equirectangular projection centred on the route
        self._lat0 = sum(p[0] for p in points) / len(points)
        self._kx = math.cos(math.radians(self._lat0)) * EARTH_RADIUS_M * math.pi / 180
        self._ky = EARTH_RADIUS_M * math.pi / 180

    def _xy(self, lat: float, lon: float) -> tuple[float, float]:
        return lon * self._kx, lat * self._ky

    def point_at(self, dist_m: float) -> tuple[float, float, float]:
        """(lat, lon, bearing) at a distance along the route, clamped to its ends."""
        d = min(max(dist_m, 0.0), self.length_m)
        lo, hi = 0, len(self.cum) - 1
        while hi - lo > 1:                      # binary search for the segment
            mid = (lo + hi) // 2
            if self.cum[mid] <= d:
                lo = mid
            else:
                hi = mid
        seg_len = self.cum[hi] - self.cum[lo]
        t = 0.0 if seg_len == 0 else (d - self.cum[lo]) / seg_len
        (a_lat, a_lon), (b_lat, b_lon) = self.points[lo], self.points[hi]
        lat = a_lat + (b_lat - a_lat) * t
        lon = a_lon + (b_lon - a_lon) * t
        return lat, lon, bearing_deg(a_lat, a_lon, b_lat, b_lon)

    def match(self, lat: float, lon: float, hint_m: float | None = None,
              window_m: float = 1500.0) -> MatchResult:
        """Project a GPS point onto the polyline.

        With hint_m (the last known position along the route) only segments
        near the hint are searched. That keeps the match stable on routes
        that pass close to themselves and makes it cheap at 1 Hz.
        """
        px, py = self._xy(lat, lon)
        best: MatchResult | None = None
        best_d2 = float("inf")
        for i in range(len(self.points) - 1):
            if hint_m is not None and (self.cum[i + 1] < hint_m - window_m or self.cum[i] > hint_m + window_m):
                continue
            ax, ay = self._xy(*self.points[i])
            bx, by = self._xy(*self.points[i + 1])
            dx, dy = bx - ax, by - ay
            seg2 = dx * dx + dy * dy
            t = 0.0 if seg2 == 0 else max(0.0, min(1.0, ((px - ax) * dx + (py - ay) * dy) / seg2))
            cx, cy = ax + t * dx, ay + t * dy
            d2 = (px - cx) ** 2 + (py - cy) ** 2
            if d2 < best_d2:
                best_d2 = d2
                along = self.cum[i] + t * (self.cum[i + 1] - self.cum[i])
                best = MatchResult(along, math.sqrt(d2), i)
        if best is None:                         # hint excluded everything: full search
            return self.match(lat, lon, None)
        return best

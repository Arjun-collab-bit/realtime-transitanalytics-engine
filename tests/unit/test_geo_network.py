import pytest

from transit_common.geo import Polyline, haversine_m, offset_point
from transit_common.network import get_shape, load_network, route_geojson, segment_path


def test_haversine_known_distance():
    # Brandenburger Tor -> Alexanderplatz is about 2.4 km
    d = haversine_m(52.5163, 13.3777, 52.5219, 13.4132)
    assert 2300 < d < 2500


def test_point_at_and_match_roundtrip():
    line = Polyline([(52.50, 13.30), (52.50, 13.35), (52.52, 13.35)])
    for frac in (0.0, 0.2, 0.5, 0.8, 1.0):
        lat, lon, _ = line.point_at(line.length_m * frac)
        m = line.match(lat, lon)
        assert m.distance_along_m == pytest.approx(line.length_m * frac, abs=1.0)
        assert m.offset_m < 1.0


def test_match_measures_lateral_offset():
    line = Polyline([(52.50, 13.30), (52.50, 13.35)])
    lat, lon, brg = line.point_at(1000)
    off_lat, off_lon = offset_point(lat, lon, (brg + 90) % 360, 250)
    m = line.match(off_lat, off_lon)
    assert m.offset_m == pytest.approx(250, abs=5)
    assert m.distance_along_m == pytest.approx(1000, abs=5)


def test_network_shapes_and_schedule_are_consistent():
    net = load_network()
    assert len(net) == 40
    for route in net.values():
        a, b = route.shapes[0], route.shapes[1]
        assert a.polyline.length_m == pytest.approx(b.polyline.length_m, rel=1e-6)
        assert a.stops[0].dist_m == 0 and a.stops[-1].dist_m == pytest.approx(a.polyline.length_m)
        # schedule never runs backwards
        assert all(x <= y for x, y in zip(a.sched_depart_s, a.sched_depart_s[1:]))
        assert a.scheduled_elapsed_at(0) == 0
        assert a.scheduled_elapsed_at(a.polyline.length_m) == pytest.approx(a.trip_duration_s)


def test_geojson_and_segment_path():
    gj = route_geojson("M10")
    kinds = [f["geometry"]["type"] for f in gj["features"]]
    assert kinds[0] == "LineString" and kinds.count("Point") == len(get_shape("M10", 0).stops)
    seg = segment_path(get_shape("M10", 0), 3)
    assert len(seg) >= 2 and all(len(p) == 2 for p in seg)

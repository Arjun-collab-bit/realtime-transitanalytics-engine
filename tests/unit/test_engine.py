"""Rule engine tests: delay, the five incident rules, z-score and data integrity."""
import uuid

import pytest

from transit_common.engine import Engine, Welford
from transit_common.geo import offset_point
from transit_common.models import AlertType, DelayStatus, VehiclePosition, alert_id_for, classify_delay
from transit_common.network import get_shape

T0 = 1_780_000_000.0   # fixed "now" so tests are deterministic
SHAPE = get_shape("M41", 0)


def ping(vid="BUS-1", dist=1000.0, ts=T0, seq=1, trip="T1", trip_start=None, speed=6.0,
         lateral_m=0.0, route="M41", direction=0):
    shape = get_shape(route, direction)
    lat, lon, brg = shape.polyline.point_at(dist)
    if lateral_m:
        lat, lon = offset_point(lat, lon, (brg + 90) % 360, lateral_m)
    if trip_start is None:   # on schedule by default
        trip_start = ts - shape.scheduled_elapsed_at(dist)
    return VehiclePosition(event_id=uuid.uuid4().hex, vehicle_id=vid, route_id=route, direction=direction,
                           trip_id=trip, trip_start_ts=trip_start, ts=ts, seq=seq, lat=lat, lon=lon,
                           speed_mps=speed, bearing=brg)


@pytest.mark.parametrize("delay,status", [
    (-61, DelayStatus.EARLY), (-60, DelayStatus.ON_TIME), (120, DelayStatus.ON_TIME),
    (121, DelayStatus.MINOR_DELAY), (600, DelayStatus.MINOR_DELAY), (601, DelayStatus.SEVERE_DELAY)])
def test_delay_bands(delay, status):
    assert classify_delay(delay) == status


def test_on_schedule_vehicle_has_no_delay():
    r = Engine().process(ping(dist=2000), now=T0)
    assert r.state.delay_s == pytest.approx(0, abs=2)
    assert r.state.status == DelayStatus.ON_TIME and not r.alerts


def test_late_vehicle_delay_is_measured():
    p = ping(dist=2000)
    p.trip_start_ts -= 300            # started 5 minutes earlier than it should have to be here
    r = Engine().process(p, now=T0)
    assert r.state.delay_s == pytest.approx(300, abs=2)
    assert r.state.status == DelayStatus.MINOR_DELAY


def test_severe_delay_needs_three_consecutive_pings_and_fires_once():
    e = Engine()
    start = T0 - SHAPE.scheduled_elapsed_at(2000) - 700
    alerts = []
    for i in range(6):
        alerts += e.process(ping(dist=2000 + i * 6, ts=T0 + i, seq=i + 1, trip_start=start), now=T0 + i).alerts
    kinds = [a.alert_type for a in alerts]
    assert kinds.count(AlertType.SEVERE_DELAY) == 1
    assert alerts[0].severity.value == "HIGH"


def test_off_route_after_three_pings_keeps_last_good_position():
    e = Engine()
    e.process(ping(dist=1500, ts=T0, seq=1), now=T0)
    alerts = []
    for i in range(1, 4):
        r = e.process(ping(dist=1500 + i * 6, ts=T0 + i, seq=i + 1, lateral_m=320), now=T0 + i)
        alerts += r.alerts
    assert r.state.status == DelayStatus.OFF_ROUTE
    assert [a.alert_type for a in alerts] == [AlertType.OFF_ROUTE]
    assert alerts[0].severity.value == "CRITICAL"
    assert r.state.dist_along_m == pytest.approx(1500, abs=5)   # not moved by the detour


def test_excessive_dwell_at_stop():
    e = Engine()
    stop = SHAPE.stops[4]
    alerts = []
    for i in range(0, 320, 10):
        alerts += e.process(ping(dist=stop.dist_m, ts=T0 + i, seq=i + 1, speed=0.0,
                                 trip_start=T0 - SHAPE.scheduled_elapsed_at(stop.dist_m)), now=T0 + i).alerts
    assert [a.alert_type for a in alerts] == [AlertType.EXCESSIVE_DWELL]


def test_no_dwell_alert_between_stops():
    e = Engine()
    mid = (SHAPE.stops[4].dist_m + SHAPE.stops[5].dist_m) / 2
    alerts = []
    for i in range(0, 400, 10):
        alerts += e.process(ping(dist=mid, ts=T0 + i, seq=i + 1, speed=0.0), now=T0 + i).alerts
    assert not [a for a in alerts if a.alert_type == AlertType.EXCESSIVE_DWELL]


def test_signal_loss_sweep():
    e = Engine()
    e.process(ping(dist=1000, ts=T0), now=T0)
    assert e.sweep(now=T0 + 200) == []
    out = e.sweep(now=T0 + 301)
    assert len(out) == 1 and out[0][1].alert_type == AlertType.SIGNAL_LOSS
    assert e.sweep(now=T0 + 400) == []             # reported once per outage


def test_sweep_only_checks_owned_partitions():
    e = Engine()
    e.process(ping(vid="A", dist=1000, ts=T0, trip="TA"), now=T0)
    e.process(ping(vid="B", dist=1000, ts=T0, trip="TB"), now=T0)
    e.tracks["A"].partition, e.tracks["B"].partition = 0, 1
    out = e.sweep(now=T0 + 400, partitions={1})      # partition 0 moved to another replica
    assert [t.vehicle_id for t, _ in out] == ["B"]


def test_bus_bunching_detected():
    e = Engine()
    e.process(ping(vid="A", dist=3000, ts=T0, trip="TA"), now=T0)
    # B is 200 m behind A: far less than 90 s of scheduled running time
    r = e.process(ping(vid="B", dist=2800, ts=T0 + 1, trip="TB"), now=T0 + 1)
    assert [a.alert_type for a in r.alerts] == [AlertType.BUS_BUNCHING]
    assert r.alerts[0].details["ahead"] == "A"


def test_no_bunching_at_normal_headway():
    e = Engine()
    e.process(ping(vid="A", dist=4000, ts=T0, trip="TA"), now=T0)
    r = e.process(ping(vid="B", dist=2000, ts=T0 + 1, trip="TB"), now=T0 + 1)
    assert not r.alerts


def test_zscore_anomaly():
    e = Engine()
    w = Welford()
    for x in [60, 70, 80, 90] * 100:      # baseline: mean 75 s, std ~11 s
        w.add(x)
    key = e._baseline_key("M41", 0, SHAPE.stops.index(SHAPE.next_stop(2000)), T0)
    e.baselines[key] = w
    p = ping(dist=2000)
    p.trip_start_ts -= 400                # 400 s late -> z ~ 29
    r = e.process(p, now=T0)
    assert AlertType.DELAY_ANOMALY in [a.alert_type for a in r.alerts]


def test_welford_matches_direct_computation():
    xs = [3.0, 7.0, 7.0, 19.0, 24.0]
    w = Welford()
    for x in xs:
        w.add(x)
    mean = sum(xs) / len(xs)
    var = sum((x - mean) ** 2 for x in xs) / (len(xs) - 1)
    assert w.mean == pytest.approx(mean) and w.std == pytest.approx(var ** 0.5)


# ------------------------------------------------------------------ integrity
def test_duplicate_and_out_of_order_pings_are_dropped():
    e = Engine()
    assert e.process(ping(ts=T0, seq=5), now=T0).dropped is None
    assert e.process(ping(ts=T0, seq=5), now=T0).dropped == "duplicate"
    assert e.process(ping(ts=T0 - 1, seq=4), now=T0).dropped == "out_of_order"
    assert e.process(ping(ts=T0 + 1, seq=6), now=T0).dropped is None


def test_device_reboot_resets_sequence():
    e = Engine()
    e.process(ping(ts=T0, seq=500), now=T0)
    assert e.process(ping(ts=T0 + 60, seq=1), now=T0 + 60).dropped is None


def test_restore_from_checkpoint_drops_replayed_events():
    e = Engine()
    e.restore_track("BUS-1", "T1", last_seq=10, last_ts=T0, dist_m=1000, route_id="M41", direction=0)
    assert e.process(ping(ts=T0 - 2, seq=9), now=T0).dropped == "out_of_order"
    assert e.process(ping(ts=T0, seq=10), now=T0).dropped == "duplicate"
    assert e.process(ping(ts=T0 + 1, seq=11, dist=1006), now=T0).dropped is None


def test_alert_id_is_deterministic_per_cooldown_bucket():
    a = alert_id_for(AlertType.OFF_ROUTE, "BUS-1", 900 * 1000 + 10)
    b = alert_id_for(AlertType.OFF_ROUTE, "BUS-1", 900 * 1000 + 800)
    c = alert_id_for(AlertType.OFF_ROUTE, "BUS-1", 900 * 1001 + 10)
    assert a == b != c


def test_schema_rejects_bad_payloads():
    good = ping().model_dump()
    with pytest.raises(ValueError):
        VehiclePosition.model_validate({**good, "lat": 999})
    with pytest.raises(ValueError):
        VehiclePosition.model_validate({**good, "ts": 9_999_999_999})   # far future
    with pytest.raises(ValueError):
        VehiclePosition.model_validate({k: v for k, v in good.items() if k != "vehicle_id"})

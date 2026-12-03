"""WebSocket fan-out: coalescing, route filters, bbox filter, slow clients."""
import json

from broadcaster import MAX_DROPS_BEFORE_CLOSE, QUEUE_SIZE, Broadcaster, Client


def v(vid, route, lat=52.5, lon=13.4):
    return {"vehicle_id": vid, "route_id": route, "lat": lat, "lon": lon}


def pending(*items):
    out = {}
    for route, vs in items:
        out.setdefault(route, []).append(json.dumps(vs))
    return out


def test_one_frame_per_tick_with_all_updates():
    b = Broadcaster(redis=None)
    c = Client("vehicles")
    b.clients.add(c)
    b._flush(pending(("M10", [v("A", "M10")]), ("M10", [v("B", "M10")]), ("100", [v("C", "100")])))
    assert c.queue.qsize() == 1                      # coalesced into one frame
    frame = json.loads(c.queue.get_nowait())
    assert sorted(x["vehicle_id"] for x in frame) == ["A", "B", "C"]


def test_route_subscription_filters():
    b = Broadcaster(redis=None)
    c = Client("vehicles", routes={"100"})
    b.clients.add(c)
    b._flush(pending(("M10", [v("A", "M10")]), ("100", [v("C", "100")])))
    assert [x["vehicle_id"] for x in json.loads(c.queue.get_nowait())] == ["C"]


def test_bbox_filter():
    b = Broadcaster(redis=None)
    c = Client("vehicles", bbox=(13.0, 52.0, 13.5, 52.6))
    b.clients.add(c)
    b._flush(pending(("M10", [v("in", "M10", 52.5, 13.4), v("out", "M10", 52.5, 13.9)])))
    assert [x["vehicle_id"] for x in json.loads(c.queue.get_nowait())] == ["in"]


def test_alert_clients_get_no_vehicle_frames():
    b = Broadcaster(redis=None)
    c = Client("alerts")
    b.clients.add(c)
    b._flush(pending(("M10", [v("A", "M10")])))
    assert c.queue.empty()


def test_slow_client_drops_oldest_and_is_marked():
    c = Client("vehicles")
    for i in range(QUEUE_SIZE + 5):
        c.offer(str(i))
    assert c.queue.qsize() == QUEUE_SIZE
    assert c.queue.get_nowait() == "5"               # the oldest five were dropped
    for i in range(MAX_DROPS_BEFORE_CLOSE + 1):
        c.offer("x")
    assert c.too_slow

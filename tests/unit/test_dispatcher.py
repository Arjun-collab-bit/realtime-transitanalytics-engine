"""Dispatcher dedupe, cooldown and routing tests (Redis replaced by fakeredis)."""
import importlib.util
from pathlib import Path

import fakeredis.aioredis
import pytest

_spec = importlib.util.spec_from_file_location(
    "dispatcher_main", Path(__file__).resolve().parents[2] / "services" / "dispatcher" / "main.py")
dispatcher_main = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(dispatcher_main)

from transit_common.models import Alert, AlertType, Severity, alert_id_for  # noqa: E402


class FakeCH:
    def __init__(self):
        self.rows = []

    async def insert(self, table, rows, column_names):
        self.rows += rows


def make_alert(vehicle="BUS-1", kind=AlertType.OFF_ROUTE, ts=1_780_000_000.0, severity=Severity.CRITICAL):
    return Alert(alert_id=alert_id_for(kind, vehicle, ts), alert_type=kind, severity=severity,
                 vehicle_id=vehicle, route_id="M41", ts=ts, lat=52.5, lon=13.4, message="test")


@pytest.fixture
def disp(monkeypatch):
    d = dispatcher_main.Dispatcher()
    d.redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    d.ch = FakeCH()
    sent = []

    async def fake_send(channel, a):
        sent.append((channel, a.alert_id))
        return True
    monkeypatch.setattr(d, "send", fake_send)
    d.sent = sent
    return d


@pytest.mark.asyncio
async def test_critical_routes_to_pagerduty_slack_dashboard(disp):
    await disp.handle(make_alert())
    assert sorted(c for c, _ in disp.sent) == ["dashboard", "pagerduty", "slack"]


@pytest.mark.asyncio
async def test_medium_routes_to_webhook_and_dashboard(disp):
    await disp.handle(make_alert(kind=AlertType.BUS_BUNCHING, severity=Severity.MEDIUM))
    assert sorted(c for c, _ in disp.sent) == ["dashboard", "webhook"]


@pytest.mark.asyncio
async def test_replayed_alert_is_not_sent_twice(disp):
    a = make_alert()
    await disp.handle(a)
    await disp.handle(a)                            # Kafka redelivery / processor replay
    assert len(disp.sent) == 3


@pytest.mark.asyncio
async def test_cooldown_suppresses_new_alert_for_same_vehicle_and_type(disp):
    await disp.handle(make_alert(ts=1_780_000_000.0))
    await disp.handle(make_alert(ts=1_780_000_000.0 + 1000))   # different id, still in cooldown
    assert len(disp.sent) == 3


@pytest.mark.asyncio
async def test_crash_after_claim_still_delivers_on_replay(disp):
    a = make_alert()
    # simulate: cooldown claimed, process died before delivery
    await disp.redis.set(f"cooldown:{a.vehicle_id}:{a.alert_type.value}", a.alert_id, ex=900)
    await disp.handle(a)
    assert len(disp.sent) == 3


@pytest.mark.asyncio
async def test_failed_delivery_is_parked(disp, monkeypatch):
    async def flaky(channel, a):
        return channel != "slack"
    monkeypatch.setattr(disp, "send", flaky)
    await disp.handle(make_alert())
    failed = await disp.redis.lrange("alerts:failed", 0, -1)
    assert len(failed) == 1 and '"slack"' in failed[0]

"""Event schemas and the delay classification shared by all services.

Every message is validated against these models when it is read. A message
that fails validation is not dropped silently: the processor sends it to a
dead-letter topic with the reason, so bad data can be inspected and replayed.
"""
from __future__ import annotations

import hashlib
import time
from enum import Enum

from pydantic import BaseModel, Field, field_validator

TOPIC_POSITIONS = "transit.rt.vehicle_positions"
TOPIC_ALERTS = "transit.alerts.triggered"
TOPIC_DLQ = "transit.rt.dead_letter"


class DelayStatus(str, Enum):
    EARLY = "EARLY"
    ON_TIME = "ON_TIME"
    MINOR_DELAY = "MINOR_DELAY"
    SEVERE_DELAY = "SEVERE_DELAY"
    OFF_ROUTE = "OFF_ROUTE"
    STALE = "STALE"


def classify_delay(delay_s: float) -> DelayStatus:
    """Delay bands from the Phase 3 design (seconds, positive = late)."""
    if delay_s < -60:
        return DelayStatus.EARLY
    if delay_s <= 120:
        return DelayStatus.ON_TIME
    if delay_s <= 600:
        return DelayStatus.MINOR_DELAY
    return DelayStatus.SEVERE_DELAY


class VehiclePosition(BaseModel):
    """Raw GPS ping as sent by a vehicle (or the simulator)."""
    event_id: str = Field(min_length=8, max_length=64)
    vehicle_id: str = Field(min_length=1, max_length=32)
    route_id: str = Field(min_length=1, max_length=16)
    direction: int = Field(ge=0, le=1)
    trip_id: str
    trip_start_ts: float          # scheduled trip start, unix seconds
    ts: float                     # event time, unix seconds
    seq: int = Field(ge=0)        # per-vehicle sequence number
    lat: float = Field(ge=-90, le=90)
    lon: float = Field(ge=-180, le=180)
    speed_mps: float = Field(ge=0, le=60)
    bearing: float = Field(ge=0, le=360)

    @field_validator("ts")
    @classmethod
    def not_in_future(cls, v: float) -> float:
        if v > time.time() + 60:
            raise ValueError("event time is more than 60 s in the future")
        return v


class VehicleState(BaseModel):
    """Enriched state the processor writes to the Redis hot cache."""
    vehicle_id: str
    route_id: str
    direction: int
    trip_id: str
    ts: float
    lat: float
    lon: float
    bearing: float
    speed_mps: float
    dist_along_m: float
    offset_m: float
    delay_s: float
    status: DelayStatus
    next_stop: str
    processed_ts: float


class Severity(str, Enum):
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"


class AlertType(str, Enum):
    SEVERE_DELAY = "SEVERE_DELAY"
    OFF_ROUTE = "OFF_ROUTE"
    EXCESSIVE_DWELL = "EXCESSIVE_DWELL"
    SIGNAL_LOSS = "SIGNAL_LOSS"
    BUS_BUNCHING = "BUS_BUNCHING"
    DELAY_ANOMALY = "DELAY_ANOMALY"


SEVERITY_BY_TYPE = {
    AlertType.SEVERE_DELAY: Severity.HIGH,
    AlertType.OFF_ROUTE: Severity.CRITICAL,
    AlertType.EXCESSIVE_DWELL: Severity.MEDIUM,
    AlertType.SIGNAL_LOSS: Severity.HIGH,
    AlertType.BUS_BUNCHING: Severity.MEDIUM,
    AlertType.DELAY_ANOMALY: Severity.HIGH,
}

ALERT_COOLDOWN_S = 15 * 60


class Alert(BaseModel):
    alert_id: str
    alert_type: AlertType
    severity: Severity
    vehicle_id: str
    route_id: str
    ts: float
    lat: float
    lon: float
    message: str
    details: dict = Field(default_factory=dict)


def alert_id_for(alert_type: AlertType, vehicle_id: str, ts: float) -> str:
    """Deterministic id: one id per vehicle, type and 15-minute bucket.

    If the processor crashes and replays events from Kafka, it produces the
    same alert ids again, and the dispatcher's Redis check drops them. This is
    what keeps notifications exactly-once even though Kafka delivery is
    at-least-once.
    """
    bucket = int(ts // ALERT_COOLDOWN_S)
    raw = f"{alert_type.value}|{vehicle_id}|{bucket}"
    return hashlib.sha1(raw.encode()).hexdigest()[:20]

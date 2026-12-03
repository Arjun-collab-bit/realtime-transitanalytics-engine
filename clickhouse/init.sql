-- Historical store for enriched vehicle positions and dispatched alerts.
-- ReplacingMergeTree collapses rows with the same sorting key, so a batch that
-- the processor writes twice after a crash (at-least-once) leaves one copy.
-- Queries read with FINAL to see the de-duplicated result immediately.

CREATE DATABASE IF NOT EXISTS transit;

CREATE TABLE IF NOT EXISTS transit.vehicle_positions
(
    event_id      String,
    vehicle_id    LowCardinality(String),
    route_id      LowCardinality(String),
    direction     UInt8,
    trip_id       String,
    ts            Float64,
    lat           Float64,
    lon           Float64,
    speed_mps     Float32,
    bearing       Float32,
    delay_s       Float32,
    status        LowCardinality(String),
    offset_m      Float32,
    dist_along_m  Float32,
    stop_idx      UInt16,
    processed_ts  Float64,
    event_time    DateTime64(3, 'UTC') MATERIALIZED fromUnixTimestamp64Milli(toInt64(ts * 1000)),
    inserted_at   DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (route_id, vehicle_id, event_time, event_id)
TTL toDateTime(event_time) + INTERVAL 7 DAY
-- Durability: an insert is acknowledged only after its part is on disk. The
-- processor commits Kafka offsets after that acknowledgement, so a crash or a
-- power loss can no longer lose rows that Kafka already considers done.
SETTINGS fsync_after_insert = 1, fsync_part_directory = 1;

CREATE TABLE IF NOT EXISTS transit.alerts
(
    alert_id    String,
    alert_type  LowCardinality(String),
    severity    LowCardinality(String),
    vehicle_id  String,
    route_id    LowCardinality(String),
    ts          Float64,
    lat         Float64,
    lon         Float64,
    message     String,
    channels    Array(String),
    created_at  DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree
ORDER BY alert_id
TTL created_at + INTERVAL 30 DAY
SETTINGS fsync_after_insert = 1, fsync_part_directory = 1;

-- 1-minute tumbling-window route performance, computed at query time from the
-- de-duplicated positions (so replays can never double count).
CREATE VIEW IF NOT EXISTS transit.route_performance_1m AS
SELECT
    route_id,
    toStartOfMinute(event_time)                                   AS window_start,
    count()                                                       AS samples,
    uniqExact(vehicle_id)                                         AS vehicles,
    countIf(status = 'ON_TIME') / greatest(countIf(status IN ('EARLY', 'ON_TIME', 'MINOR_DELAY', 'SEVERE_DELAY')), 1)
                                                                  AS on_time_ratio,
    avgIf(delay_s, status != 'OFF_ROUTE')                         AS avg_delay_s,
    quantileIf(0.9)(delay_s, status != 'OFF_ROUTE')               AS p90_delay_s,
    avg(processed_ts - ts)                                        AS avg_processing_latency_s
FROM transit.vehicle_positions FINAL
GROUP BY route_id, window_start;

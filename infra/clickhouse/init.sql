CREATE DATABASE IF NOT EXISTS taxi_analytics;

CREATE TABLE IF NOT EXISTS taxi_analytics.trip_events_raw (
    event_id String,
    event_type String,
    event_time DateTime64(3),
    producer_time DateTime64(3),
    trip_id String,
    vendor_id UInt8,
    passenger_count UInt8,
    pickup_longitude Float64,
    pickup_latitude Float64,
    dropoff_longitude Float64,
    dropoff_latitude Float64,
    trip_duration Nullable(Int32),
    pickup_grid String
) ENGINE = MergeTree()
ORDER BY (event_type, event_time, trip_id);
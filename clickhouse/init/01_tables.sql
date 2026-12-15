CREATE DATABASE IF NOT EXISTS traffic;

CREATE TABLE IF NOT EXISTS traffic.indicators (
    window_start        DateTime64(3, 'UTC'),
    window_end          DateTime64(3, 'UTC'),
    junction            LowCardinality(String),
    tls_id              String,
    scenario            LowCardinality(String),
    mode                LowCardinality(String),
    seed                UInt16,
    avg_queue           Float64,
    avg_waiting         Float64,
    avg_speed           Float64,
    avg_occupancy       Float64,
    n_records           UInt32,
    last_ts_produced_ms UInt64,
    processed_at        DateTime64(3, 'UTC')
) ENGINE = MergeTree ORDER BY (junction, window_start);

CREATE TABLE IF NOT EXISTS traffic.control_events (
    event_time DateTime64(3, 'UTC'),
    junction   LowCardinality(String),
    tls_id     String,
    old_plan   String,
    new_plan   String,
    reason     String,
    scenario   LowCardinality(String),
    mode       LowCardinality(String),
    seed       UInt16
) ENGINE = MergeTree ORDER BY (junction, event_time);

CREATE TABLE IF NOT EXISTS traffic.latency_log (
    ts           DateTime64(3, 'UTC'),
    junction     LowCardinality(String),
    produced_ms  UInt64,
    processed_ms UInt64,
    decided_ms   UInt64,
    applied_ms   UInt64,
    e2e_ms       Int64
) ENGINE = MergeTree ORDER BY (junction, ts);

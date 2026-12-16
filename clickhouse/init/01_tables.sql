CREATE DATABASE IF NOT EXISTS traffic;

-- traffic.indicators (Spark). Kafka'daki "group" alani burada "grp" (SQL ayrilmis kelimesi).
CREATE TABLE IF NOT EXISTS traffic.indicators (
    window_start        DateTime64(3, 'UTC'),
    window_end          DateTime64(3, 'UTC'),
    run_id              String,
    scenario            LowCardinality(String),
    mode                LowCardinality(String),
    seed                UInt16,
    junction            LowCardinality(String),
    tls_id              String,
    grp                 LowCardinality(String),
    avg_queue           Float64,
    avg_waiting         Float64,
    avg_speed           Nullable(Float64),
    avg_occupancy       Float64,
    n_records           UInt32,
    last_ts_produced_ms UInt64,
    processed_at        DateTime64(3, 'UTC')
) ENGINE = MergeTree ORDER BY (run_id, junction, grp, window_start);

-- traffic.control_events (control.events topic'i, events-sink servisi yazar)
CREATE TABLE IF NOT EXISTS traffic.control_events (
    event_time      DateTime64(3, 'UTC'),
    run_id          String,
    kind            LowCardinality(String),
    junction        LowCardinality(String),
    tls_id          String,
    old_program     String,
    new_program     String,
    level           LowCardinality(String),
    reason          String,
    ts_sim_recv     Float64,
    ts_sim_applied  Float64,
    produced_ms     UInt64,
    decided_ms      UInt64,
    received_ms     UInt64,
    applied_ms      UInt64
) ENGINE = MergeTree ORDER BY (run_id, junction, event_time);

-- traffic.latency_log (ayni olaylardan turetilir)
CREATE TABLE IF NOT EXISTS traffic.latency_log (
    ts                  DateTime64(3, 'UTC'),
    run_id              String,
    junction            LowCardinality(String),
    produced_ms         UInt64,
    decided_ms          UInt64,
    received_ms         UInt64,
    applied_ms          UInt64,
    pipeline_latency_ms Int64,
    apply_wait_ms       Int64,
    latency_ms          Int64
) ENGINE = MergeTree ORDER BY (run_id, junction, ts);

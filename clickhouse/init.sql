CREATE DATABASE IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.user_events
(
    event_id        String,
    user_id         UInt64,
    event_type      LowCardinality(String),
    page            String,
    amount          Nullable(Float64),
    properties      Map(String, String),
    kafka_topic     String,
    kafka_partition Int32,
    kafka_offset    Int64,
    event_time      DateTime,
    ingested_at     DateTime DEFAULT now()
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_type, user_id, event_time)
TTL event_time + INTERVAL 1 YEAR;

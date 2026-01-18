CREATE TABLE IF NOT EXISTS polymarket.events_raw
(
    event_id String,
    market String,
    round_slug String,
    event_type String,
    source_ts DateTime64(3),
    ingested_ts DateTime64(3),
    payload String
)
ENGINE = ReplacingMergeTree(ingested_ts)
PARTITION BY toYYYYMM(source_ts)
ORDER BY (market, round_slug, event_id, source_ts)
SETTINGS index_granularity = 8192;

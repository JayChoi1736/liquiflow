-- Market-data history, loaded from the Kafka event log (topic md.events,
-- written by lfbridge). Runs once, on the first start of an empty
-- ClickHouse volume (docker-entrypoint-initdb.d).
--
-- Kafka delivery is at-least-once, so the same event can arrive twice.
-- Tables are ReplacingMergeTree keyed by the event identity (epoch, seq);
-- read them with FINAL (or GROUP BY the key) to drop duplicates. For the same
-- reason candles are computed at query time from trades instead of by an
-- incremental materialized view, which would count a duplicate twice.

CREATE DATABASE IF NOT EXISTS md;

CREATE TABLE IF NOT EXISTS md.events_queue
(
    raw String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'md.events',
    kafka_group_name = 'clickhouse-md',
    kafka_format = 'JSONAsString',
    kafka_num_consumers = 1;

CREATE TABLE IF NOT EXISTS md.trades
(
    epoch     LowCardinality(String),
    seq       UInt64,
    ts        DateTime64(9, 'UTC'),
    sym       LowCardinality(String),
    px        Int64,   -- integer ticks
    qty       UInt64,
    aggressor LowCardinality(String),
    taker     UInt64,
    maker     UInt64
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMMDD(ts)
ORDER BY (sym, ts, epoch, seq);

CREATE MATERIALIZED VIEW IF NOT EXISTS md.trades_mv TO md.trades AS
SELECT
    JSONExtractString(raw, 'epoch')                        AS epoch,
    JSONExtractUInt(raw, 'seq')                            AS seq,
    fromUnixTimestamp64Nano(JSONExtractInt(raw, 'ts'), 'UTC') AS ts,
    JSONExtractString(raw, 'sym')                          AS sym,
    JSONExtractInt(raw, 'px')                              AS px,
    JSONExtractUInt(raw, 'qty')                            AS qty,
    JSONExtractString(raw, 'aggressor')                    AS aggressor,
    JSONExtractUInt(raw, 'taker')                          AS taker,
    JSONExtractUInt(raw, 'maker')                          AS maker
FROM md.events_queue
WHERE JSONExtractString(raw, 'type') = 'trade';

-- Best bid/offer changes. A side is NULL when that side of the book is empty.
-- snapshot = 1 rows are the state replayed on each bridge (re)connection.
CREATE TABLE IF NOT EXISTS md.bbo
(
    epoch    LowCardinality(String),
    seq      UInt64,
    ts       DateTime64(9, 'UTC'),
    sym      LowCardinality(String),
    bid_px   Nullable(Int64),
    bid_qty  Nullable(UInt64),
    bid_n    Nullable(UInt32),
    ask_px   Nullable(Int64),
    ask_qty  Nullable(UInt64),
    ask_n    Nullable(UInt32),
    snapshot UInt8
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMMDD(ts)
ORDER BY (sym, ts, epoch, seq);

CREATE MATERIALIZED VIEW IF NOT EXISTS md.bbo_mv TO md.bbo AS
SELECT
    JSONExtractString(raw, 'epoch')                           AS epoch,
    JSONExtractUInt(raw, 'seq')                               AS seq,
    fromUnixTimestamp64Nano(JSONExtractInt(raw, 'ts'), 'UTC') AS ts,
    JSONExtractString(raw, 'sym')                             AS sym,
    JSONExtract(raw, 'bid', 'px', 'Nullable(Int64)')          AS bid_px,
    JSONExtract(raw, 'bid', 'qty', 'Nullable(UInt64)')        AS bid_qty,
    JSONExtract(raw, 'bid', 'n', 'Nullable(UInt32)')          AS bid_n,
    JSONExtract(raw, 'ask', 'px', 'Nullable(Int64)')          AS ask_px,
    JSONExtract(raw, 'ask', 'qty', 'Nullable(UInt64)')        AS ask_qty,
    JSONExtract(raw, 'ask', 'n', 'Nullable(UInt32)')          AS ask_n,
    JSONExtractBool(raw, 'snapshot')                          AS snapshot
FROM md.events_queue
WHERE JSONExtractString(raw, 'type') = 'bbo';

-- Top-of-book depth (engine default: 10 levels), one row per change.
-- Each level is (px, qty, orders).
CREATE TABLE IF NOT EXISTS md.depth
(
    epoch    LowCardinality(String),
    seq      UInt64,
    ts       DateTime64(9, 'UTC'),
    sym      LowCardinality(String),
    bids     Array(Tuple(px Int64, qty UInt64, n UInt32)),
    asks     Array(Tuple(px Int64, qty UInt64, n UInt32)),
    snapshot UInt8
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMMDD(ts)
ORDER BY (sym, ts, epoch, seq);

CREATE MATERIALIZED VIEW IF NOT EXISTS md.depth_mv TO md.depth AS
SELECT
    JSONExtractString(raw, 'epoch')                                         AS epoch,
    JSONExtractUInt(raw, 'seq')                                             AS seq,
    fromUnixTimestamp64Nano(JSONExtractInt(raw, 'ts'), 'UTC')               AS ts,
    JSONExtractString(raw, 'sym')                                           AS sym,
    JSONExtract(raw, 'bids', 'Array(Tuple(px Int64, qty UInt64, n UInt32))') AS bids,
    JSONExtract(raw, 'asks', 'Array(Tuple(px Int64, qty UInt64, n UInt32))') AS asks,
    JSONExtractBool(raw, 'snapshot')                                        AS snapshot
FROM md.events_queue
WHERE JSONExtractString(raw, 'type') = 'depth';

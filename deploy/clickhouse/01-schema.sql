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
    maker     UInt64,
    -- For the spot API. An engine without IDs leaves tid at 0.
    tid       UInt64,  -- trade ID; it rises with ts
    aid       UInt64,  -- aggregate trade ID
    prev      UInt64,  -- tid of the trade of this symbol before it, 0 for none
    source    LowCardinality(String),  -- of the log, empty for none
    INDEX tid_range tid TYPE minmax GRANULARITY 1,
    INDEX aid_range aid TYPE minmax GRANULARITY 1
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMMDD(ts)
ORDER BY (sym, ts, epoch, seq);

-- upgrade-trade-ids.sql has the same query for a volume from before the IDs.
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
    JSONExtractUInt(raw, 'maker')                          AS maker,
    JSONExtractUInt(raw, 'tid')                            AS tid,
    JSONExtractUInt(raw, 'aid')                            AS aid,
    toUInt64OrZero(_headers.value[indexOf(_headers.name, 'prev')]) AS prev,
    _headers.value[indexOf(_headers.name, 'source')]       AS source
FROM md.events_queue
WHERE JSONExtractString(raw, 'type') = 'trade';

-- One row per minute in which a symbol has traded, for the klines of the spot
-- API. A minute is here only if none of its trades is missing in md.trades:
-- each one names the trade before it, and the next one names it. The newest
-- minute has no next trade yet. Read the table with FINAL, because each run
-- writes some minutes again.
CREATE TABLE IF NOT EXISTS md.klines_1m
(
    source     LowCardinality(String),
    sym        LowCardinality(String),
    t          DateTime('UTC'),
    prev       UInt64,  -- the trade before first_tid, 0 for none
    first_tid  UInt64,
    last_tid   UInt64,
    open       Int64,   -- integer ticks
    high       Int64,
    low        Int64,
    close      Int64,
    volume     UInt64,
    buy_volume UInt64,  -- of the trades whose taker has bought
    quote      UInt128, -- ticks x quantity units
    buy_quote  UInt128,
    trades     UInt64
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(t)
ORDER BY (source, sym, t);

-- Each run covers the time from 10 minutes before the newest bar to the newest
-- trade. The first one can read a long log, so the frame is small, and ClickHouse
-- sorts on the disk if it must.
CREATE MATERIALIZED VIEW IF NOT EXISTS md.klines_1m_mv
REFRESH EVERY 1 HOUR APPEND TO md.klines_1m AS
SELECT
    source,
    sym,
    minute          AS t,
    min(before)     AS prev,
    min(tid)        AS first_tid,
    max(tid)        AS last_tid,
    argMin(px, tid) AS open,
    max(px)         AS high,
    min(px)         AS low,
    argMax(px, tid) AS close,
    sum(qty)        AS volume,
    sumIf(qty, aggressor = 'buy')                   AS buy_volume,
    sum(toUInt128(px) * qty)                        AS quote,
    sumIf(toUInt128(px) * qty, aggressor = 'buy') AS buy_quote,
    count()         AS trades
FROM
(
    SELECT
        source, sym, toStartOfMinute(ts) AS minute, tid, px, qty, aggressor, prev AS before,
        prev = lagInFrame(tid, 1, 0) OVER w  AS names,
        tid = leadInFrame(prev, 1, 0) OVER w AS named
    FROM md.trades FINAL
    WHERE tid > 0
      AND ts >= (SELECT toDateTime64(max(t), 9, 'UTC') - INTERVAL 10 MINUTE FROM md.klines_1m)
    WINDOW w AS (PARTITION BY source, sym ORDER BY tid ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)
)
GROUP BY source, sym, minute
HAVING min(names) = 1 AND min(named) = 1;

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

-- Bound point-in-time book reads by recorded activity in one connection.
-- A new epoch starts on reconnect, even if no disconnect marker was recorded.
CREATE TABLE IF NOT EXISTS md.recorded_epochs
(
    epoch     LowCardinality(String),
    started   SimpleAggregateFunction(min, Nullable(DateTime64(9, 'UTC'))),
    last_seen SimpleAggregateFunction(max, DateTime64(9, 'UTC'))
)
ENGINE = AggregatingMergeTree
ORDER BY epoch;

CREATE MATERIALIZED VIEW IF NOT EXISTS md.recorded_epochs_mv TO md.recorded_epochs AS
WITH
    JSONExtractString(raw, 'type') AS event_type,
    JSONExtract(raw, 'ts', 'Nullable(Int64)') AS ts_ns,
    fromUnixTimestamp64Nano(assumeNotNull(ts_ns), 'UTC') AS event_time
SELECT
    JSONExtractString(raw, 'epoch') AS epoch,
    min(if(event_type = 'hello', event_time, NULL)) AS started,
    max(event_time) AS last_seen
FROM md.events_queue
WHERE epoch != '' AND event_type NOT IN ('', 'disconnect') AND isNotNull(ts_ns)
GROUP BY epoch;

-- Bounds are insensitive to redelivery. Keep the per-part aggregates in
-- step with the base rows when a merge deduplicates or a DELETE masks rows.
ALTER TABLE md.trades MODIFY SETTING deduplicate_merge_projection_mode = 'rebuild', lightweight_mutation_projection_mode = 'rebuild';
ALTER TABLE md.bbo MODIFY SETTING deduplicate_merge_projection_mode = 'rebuild', lightweight_mutation_projection_mode = 'rebuild';
ALTER TABLE md.depth MODIFY SETTING deduplicate_merge_projection_mode = 'rebuild', lightweight_mutation_projection_mode = 'rebuild';

ALTER TABLE md.trades ADD PROJECTION IF NOT EXISTS symbol_bounds (SELECT sym, min(ts), max(ts) GROUP BY sym);
ALTER TABLE md.bbo ADD PROJECTION IF NOT EXISTS symbol_bounds (SELECT sym, min(ts), max(ts) GROUP BY sym);
ALTER TABLE md.depth ADD PROJECTION IF NOT EXISTS symbol_bounds (SELECT sym, min(ts), max(ts) GROUP BY sym);

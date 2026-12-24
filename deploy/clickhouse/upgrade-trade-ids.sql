-- Upgrades an existing ClickHouse volume for the spot API: trades get the
-- columns tid, aid, prev and source. 01-schema.sql runs only on an empty volume.
--
-- Run this file and then 01-schema.sql, which creates the new table md.klines_1m
-- and leaves everything else alone. Do it while ClickHouse runs and before the
-- new bridge and engine start:
--
--   cat deploy/clickhouse/upgrade-trade-ids.sql deploy/clickhouse/01-schema.sql |
--     docker compose exec -T clickhouse sh -c \
--       'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery'
--
-- Running both again changes nothing. No row is lost: the view stays attached,
-- and the queue goes on at its last committed offset. Trades from before the
-- upgrade keep tid 0: /v1 still returns them, and the spot API leaves them out.

ALTER TABLE md.trades
    ADD COLUMN IF NOT EXISTS tid UInt64,
    ADD COLUMN IF NOT EXISTS aid UInt64,
    ADD COLUMN IF NOT EXISTS prev UInt64,
    ADD COLUMN IF NOT EXISTS source LowCardinality(String),
    ADD INDEX IF NOT EXISTS tid_range tid TYPE minmax GRANULARITY 1,
    ADD INDEX IF NOT EXISTS aid_range aid TYPE minmax GRANULARITY 1;

-- The query is the one in 01-schema.sql.
ALTER TABLE md.trades_mv MODIFY QUERY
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

-- A batch that ClickHouse has begun to read keeps the old query for up to 8
-- seconds. This ends it, so that every later trade gets its IDs.
DETACH TABLE md.events_queue;
ATTACH TABLE md.events_queue;

# Spot market data API: architecture

This document fixes the design of a Binance-style spot market data API on top of liquiflow: REST, WebSocket streams, the WebSocket request API and SBE. It is a design. None of the new endpoints exist yet, and nobody has tested 10,000 clients. The capacity result in [section 8](#8-capacity-model) is a calculation.

The contract is the public [Binance Spot documentation](https://github.com/binance/binance-spot-api-docs), read at commit `0bdd70b9b4dc52631819a1cb57be5949602e0770` (2026-12-23). That repository has no license, so liquiflow links to it and never copies its schemas, payloads or text.

## Scope

- Market data only. There are no orders, accounts, user data streams or FIX.
- All data comes from liquiflow's simulated engine. Nothing is requested from Binance.
- No API key is needed. An `X-MBX-APIKEY` header is accepted and ignored.
- The new endpoints call the symbols `BTCUSDT`, `ETHUSDT` and `SOLUSDT`. `/v1` keeps `BTC-USD`, `ETH-USD` and `SOL-USD`.
- `/v1` keeps its behavior. [Section 1](#1-data-flow) lists the additions its clients can see.

## What stops the present code

These facts are from `dev` at `f107db3`.

| Present behavior | Where | Consequence |
|---|---|---|
| The engine publishes the top 10 levels only. | `kDepthLevels` in `engine/src/engine.h` | No full book, and no diff depth. |
| A trade has no ID of its own. | `Market::on_fill` in `engine/src/engine.cpp` | No `fromId`, and no aggregate trades. |
| `seq` starts again at 1 with each engine process. | `EventSink::seq_` in `engine/src/event_sink.h` | `seq` cannot be a depth update ID. |
| One mutex guards the hub, and each event walks every subscriber. | `Hub.Publish` in `internal/hub/hub.go` | Cost grows with all clients, not with receivers. |
| Each connection allocates a queue of 8,192 slots up front. | `Hub.subscribeLocked`, `-queue` | At 24 bytes per slot, 196,608 of the 220,240 heap bytes per idle connection ([measurement](idle-connection-heap.md)). |
| A compressed connection costs 1,427,331 bytes of heap. | same measurement | 10,000 of them need 14 GB. |
| `/v1/ws` closes when the client sends a message. | `conn.CloseRead` in `Server.handleWS` | `SUBSCRIBE` cannot work there. |
| Each WebSocket message is one flush of one connection. | `writeFrame` in `coder/websocket` v1.8.15 | One system call per message. |

## Overview

```mermaid
flowchart LR
  E["liquiflow-engine<br/>assigns u, tid, aid"] -->|"NDJSON"| B["lfbridge<br/>epoch, checkpoint, ID guard"]
  B --> K[("Kafka<br/>md.events, md.checkpoints")]
  K --> G1["gateway A"]
  K --> G2["gateway B"]
  K --> C[("ClickHouse<br/>md.trades, md.klines_1m")]
  C -.->|"history"| G1
  C -.->|"history"| G2
  E -.->|"-connect: no Kafka, no history"| G3["gateway"]
  G1 --> LB["load balancer"]
  G2 --> LB
  LB --> U["clients"]
```

```mermaid
flowchart LR
  F["feed goroutine"] --> H["internal/hub<br/>/v1, unchanged"]
  F --> M["internal/market<br/>book, trades, best bid/ask"]
  M --> S["internal/stats<br/>klines, tickers"]
  M --> P["internal/spot<br/>encodes once per stream and format"]
  S --> P
  P --> R["internal/fanout<br/>stream registry"]
  R --> W1["connection writer"]
  R --> W2["connection writer"]
  M --> Q["internal/spot queries<br/>REST and WebSocket API"]
  S --> Q
```

## 1. Data flow

**Decision.** The path stays engine, `lfbridge`, Kafka, gateways. The engine assigns every ID and publishes every change of a price level. A gateway only copies IDs. `-connect`, `-stdin` and a spawned engine keep working and use the same events, without recorded history.

The engine adds the following to its NDJSON.

| Event | Addition |
|---|---|
| `hello` | `id_base` ([section 2](#2-ids)), and `instruments`: one object per symbol with `sym`, `base`, `quote`, `px_dec`, `qty_dec`, `min_px`, `px_step`, `min_qty`, `qty_step`. All present fields stay. |
| `trade` | `tid`, which rises by one per trade of the symbol, and `aid`, which rises by one when the taker order or the price differs from the previous trade. |
| `level` (new, live) | `sym`, `u`, `bids` and `asks` as `[px, qty]`. It lists every aggregated level that one order action changed, at any depth. `qty` is the new total, and 0 removes the level. It is the last event of the action. An action that changes no level sends none. |
| `book` (new, snapshot only) | `sym`, `u`, `tid`, `aid`, and all levels as `[px, qty]`, best first. It follows `depth` and `bbo` in the snapshot of each new consumer and reuses the current `seq`. |
| `heartbeat` (new, live) | No fields. Sent when the engine published nothing for 1 second. |

`depth` and `bbo` do not change. `internal/market` ignores both and derives the best bid and ask from the full book, so one update ID describes all book data. The metadata of the demo symbols is below. A symbol without known metadata gets 2 price decimals and 3 quantity decimals.

| `sym` | Name | `px_dec` | `qty_dec` | `min_px`, `px_step` | `min_qty`, `qty_step` |
|---|---|---|---|---|---|
| `BTC-USD` | `BTCUSDT` | 2 | 5 | 1 tick | 10 units (0.00010 BTC) |
| `ETH-USD` | `ETHUSDT` | 2 | 4 | 1 tick | 10 units (0.0010 ETH) |
| `SOL-USD` | `SOLUSDT` | 2 | 3 | 1 tick | 10 units (0.010 SOL) |

The step is 10 units because the simulator only submits multiples of 10. The reported minimum notional is `min_px` × `min_qty`, because the engine enforces no higher one.

**Why.** A throwaway program rebuilt the book from today's `order` and `trade` events and compared it with the engine's top 10 after each `depth` event. Over 5,000,000 actions, 1,638,531 comparisons for BTC-USD found no difference. The engine can therefore collect level changes in the callbacks it already has, without a change to liquibook.

**Effect on `/v1`.**

- `level` and `heartbeat` take a `seq`. An unfiltered `/v1` client receives them as additional event types. The README promises that unfiltered live events are contiguous, so hiding them would look like loss.
- A client that sets `types` sees them only if it asks for `level` or `heartbeat`.
- The hub drops `book`. It reuses a `seq`, so nothing looks missing.
- `trade` and `hello` carry additional fields.
- Unfiltered traffic grows from about 1,357 to 1,857 events per second at 500 actions per second. The default of `-journal-events` rises from 4,096 to 8,192 so that the replay journal does not cover less time than today.

**Effect on the checkpoint.** `kafkalog.State` applies `level` events to a full book per symbol. A checkpoint then holds `hello`, `depth`, `bbo` and `book` per symbol, and last the `trade` events since the most recent `level` event of each symbol. The `tid` and `aid` in its `book` are those at that `level` event, so the trades that follow are not taken for duplicates. A checkpoint can fall in the middle of an action, and without those trades a restored gateway would send a wrong aggregate trade. One checkpoint record must stay below Kafka's default limit of 1,000,012 bytes, which is about 50,000 levels. A checkpoint without events (the bridge is disconnected) becomes a valid start: the gateway reads on from its offset and waits for a `hello`. Today it reads the log from the beginning. The BTC-USD books of the runs in this document ended with 17 to 30.

**Upgrade order.** ClickHouse migration ([section 4](#4-derived-data)), engine, bridge, gateways. An old gateway ignores the new checkpoint entries. A new gateway serves `/v1` from an old log and answers the new endpoints with 503 until the log contains a `book`.

**Rejected.**

- *Raise `kDepthLevels`.* Each change would send the whole book again, and any fixed number still hides levels.
- *Let each gateway rebuild the book and count trades from `order` and `trade` events.* A gateway that starts from a checkpoint would count from another point and assign other IDs.
- *Give `level` no `seq`.* It would stay invisible to `/v1`, but gateways would lose the check that finds a missing record in the log.
- *A second Kafka topic for the new events.* The order between trades and book changes would be lost.

## 2. IDs

**Decision.** Per symbol, the depth update ID `u`, the trade ID `tid` and the aggregate trade ID `aid` all start at `id_base`, the engine's start time in Unix microseconds. Each rises by one per item. `lastUpdateId`, `U`, `u`, `t`, `a`, `f` and `l` in the API are these numbers without conversion.

**Why.**

- *They rise across restarts.* The next start time is larger than the last ID as long as a symbol gets less than one ID per microsecond on average. A run of one symbol without a rate limit reached about 0.47 IDs per microsecond. The normal rate is 166 per second. The bridge guard below catches the rest.
- *They stay below 2^53.* Unix time in microseconds is about 1.8 × 10^15 today and reaches 2^53 (9.0 × 10^15) in the year 2255.
- *They are equal on every gateway*, because only the engine assigns them.

IDs are not contiguous across a restart. They jump forward. A client pages with `fromId` as "this ID or later", so a jump skips nothing that exists. The trade count of a ticker is a real count, not `lastId - firstId + 1`.

### Rules for a gateway

1. **Start of an engine.** A `hello` without `"snapshot":true` means that every book is empty at `id_base`.
2. **Merge.** When the log itself has a hole (a disconnect marker, a missing `seq` or a new epoch), all gateways miss the same events. The gateway compares its old book with the new `book` event and publishes the difference as one ordinary depth update with `U` = last sent `u` + 1 and `u` = the new `u`. Clients continue without a resync.
3. **Restart.** When only this gateway missed events, it closes every stream connection with code 1012 and starts from the new state. This happens when it restores a later checkpoint or skips offsets, and at each new engine connection in `-connect` mode. Another gateway may have shown a client a state from inside the hole, so a merge would not be safe.
4. **No way back.** A gateway refuses a `book` whose `u` is lower than its own, and a live `hello` whose `id_base` is lower. It becomes unready and logs the reason.
5. **Freshness.** Data age is the gateway's clock minus the `ts` of the newest applied event. When it passes `-max-data-age` (5 seconds), the gateway closes every stream connection with 1012 and answers REST requests and new WebSocket upgrades with 503. This needs synchronized clocks. `/metrics` shows the age. 0 turns the check off, for example for a finite `-stdin` input.
6. **Pending trades.** At a hole, the gateway first publishes the recorded trades that no `level` event has followed yet, and their aggregate. ClickHouse holds the same trades, so a restored gateway gets the same values.
7. **Removed symbols.** When a new `hello` no longer lists a symbol, the gateway closes the connections that subscribe to it with 1012. Freshness is measured for the whole feed and would not notice.

### Rule for the bridge

`lfbridge` refuses an engine whose IDs are lower than those in the log.

- Each checkpoint stores the highest `u`, `tid` and `aid` per symbol in a field of its own, `max_ids`. A disconnect marker, a `hello` and a restart of the bridge do not clear it. Today a marker empties the whole checkpoint. On start, the bridge also reads the records after the checkpoint.
- On each connection the bridge holds the snapshot back until it has compared every `book` with `max_ids`. If one is lower, it writes nothing, not even a disconnect marker, logs the highest known ID and retries. Gateways on the log, `/v1` included, stay unready meanwhile, as in any outage of the bridge.
- A lower ID means that the engine's clock was set back, or that it was ahead during an earlier run. The operator corrects the clock and restarts the engine. If the clock is already right, the new engine flag `--id-base` starts the IDs above the logged one. Tests use the same flag for repeatable IDs.

### Open connections when the epoch changes

| Mode | Engine or bridge restarts | Outage longer than 5 s |
|---|---|---|
| `-kafka` | Connections stay open. The next depth event covers the hole. Trades made while the bridge was away were never recorded, so trade IDs jump. | Closed with 1012. |
| `-connect`, `-stdin`, spawned engine | Closed with 1012 at the new `hello`. The client reconnects and takes a new snapshot. IDs are higher than before. | Closed with 1012. |

### Walk-through

The numbers are the output of the model described below. One engine started at 2026-12-24 00:00:00 UTC, so `id_base` is 1,798,070,400,000,000. The client is connected to gateway A and takes REST snapshots from gateway B.

| Step | A sends `U` | A sends `u` | Client's book |
|---|---|---|---|
| Normal operation, 17 changes in 100 ms | 1,798,070,400,598,682 | 1,798,070,400,598,698 | equal to the engine |
| **Bridge restarts.** 500 changes and 169 trades are never recorded. | 1,798,070,400,598,699 | 1,798,070,400,599,198 | equal, one event with 13 levels |
| **Engine restarts** at 01:00:10. New `id_base` 1,798,074,010,000,000. | 1,798,070,400,599,199 | 1,798,074,010,000,008 | equal, 12 levels: old levels removed, new ones set |
| **Gateway A restarts.** The client reconnects to A while A is behind B. Its snapshot from B has `lastUpdateId` 1,798,074,010,000,025. | 1,798,074,010,000,009 | 1,798,074,010,000,020 | event ignored, `u` is lower |
| A catches up. | 1,798,074,010,000,021 | 1,798,074,010,000,026 | equal, `U` ≤ own ID + 1 |

The client then moves from A to B without a new snapshot. Its own ID is …031 and B is behind.

| Step | B sends `U` | B sends `u` | Client's book |
|---|---|---|---|
| **Gateway switch**, B is behind | 1,798,074,010,000,027 | 1,798,074,010,000,028 | ignored, `u` is lower |
| B passes the client. | 1,798,074,010,000,029 | 1,798,074,010,000,032 | equal, `U` ≤ own ID + 1 |

If B is ahead instead, the first `U` is larger than the client's ID + 1. The documented procedure then tells the client to start again. It never freezes, because B's `u` keeps rising past the client's ID, or B closes the connection after 5 seconds without fresh data.

**Evidence.** A throwaway model ran one engine, a bridge, a log, two gateways and four clients that follow the documented procedure. It checked after every 100 ms step that no ID went backwards, that each book equals the engine's book at the same `u`, and that no connected client stayed behind without a signal. The model is not part of the repository.

| Run of 5,000 random histories | Histories with a violation |
|---|---|
| Rules 1 to 5 and the bridge rule, `-kafka` | 0 |
| Rules 1 to 5, `-connect` | 0 |
| IDs start at 1 after a restart | 4,999 |
| No merge, only later changes are sent | 5,000 |
| Merge also when only one gateway missed events | 1,113 |
| No freshness limit | 3,762 |
| No bridge guard while clocks go back | 4,568 |

The model has no trades in flight and no changing symbol list, so it does not cover rules 6 and 7. The `market` work item turns all these cases into tests of the real code.

**Rejected.**

- *`seq` as the update ID.* It restarts at 1. A client ignores events with a lower `u`, so its book would freeze without an error.
- *Epoch and sequence packed in one number.* The nanosecond epoch alone is larger than 2^53.
- *IDs from Kafka offsets.* They do not exist in `-connect` mode and restart when the topic is created again.
- *A persistent counter in the engine.* It adds a file that can be lost or restored from an old copy. The clock with the bridge guard needs no storage.
- *A jump of `U` that makes every client start again after each hole.* 10,000 clients would request a snapshot in the same moment. The model also found wrong books in 39 of 5,000 histories with this rule.

## 3. Fan-out

**Decision.** A new package, `internal/fanout`, holds a map from stream name to subscribers and one writer per connection. It knows nothing about Binance payloads. `internal/hub` stays as it is for `/v1`.

| Topic | Decision |
|---|---|
| Index | Each stream has its own subscriber list. A message touches only its receivers. |
| Encoding | One stream has several variants: JSON raw, JSON combined, both again in microseconds, and SBE. Each message is encoded at most once per variant, and only if that variant has a subscriber. |
| Sharing | The encoder's result is a complete unmasked WebSocket frame, header included. It never changes afterwards, and all receivers queue a pointer to it. |
| Locks | One mutex per stream guards its list, and one per connection guards its queue. The order is stream, then connection. The registry lock covers the creation of a stream, the set of connections and the draining state. No lock is held during a socket write. |
| Writes | A connection writes at once if its last write is at least 20 ms old. Otherwise it waits until those 20 ms have passed and sends everything queued with one `writev` (`net.Buffers`). The flag is `-ws-flush-interval`. |
| Queue | It starts empty and grows on demand to 1,024 ordered frames. |
| Slow client, ordered streams | On overflow, or when a write makes no progress for 10 seconds, the connection closes with 1013 `slow consumer`. |
| Slow client, latest-value streams | When the current socket write has been blocked for longer than the flush interval, a new frame replaces the unsent one of its stream in the same queue position. A client that keeps up gets every frame. |
| Close and removal | A publisher that finds a full queue only marks the connection as closed and wakes its writer. The connection's own goroutine then leaves its streams, without holding its queue lock. `Subscribe` checks the mark again under the stream lock. `Accept` checks the draining state under the registry lock. |
| Compression | Off. The server does not negotiate `permessage-deflate`. |
| Per connection | Two goroutines, reader and writer. The read buffer has 512 bytes and grows only for a longer request. There is no write buffer. `SO_SNDBUF` is 64 KiB. |
| Ping and pong | The writer sends a ping frame through the same queue. The reader accepts only a pong with the payload of a sent ping, because Binance does not count unsolicited pongs. Neither goroutine waits for the other. |

The mode of each stream follows from its content. A message that contains the complete current value may be replaced. A message that later messages build on may not.

| Mode | Streams |
|---|---|
| Ordered | `@trade`, `@aggTrade`, `@depth`, `@depth@100ms`, `@kline_*` (the closing message must arrive), `!miniTicker@arr`, `!ticker_*@arr` (they list only changed symbols), and all replies |
| Latest | `@bookTicker`, `@bestBidAsk`, `@depth5`, `@depth10`, `@depth20`, `@miniTicker`, `@ticker`, `@ticker_*`, `@avgPrice` |

**Why.**

- *Batching.* A write of one 170-byte frame took 1.9 µs and a write of eleven took 2.3 µs. The number of writes decides the cost, not the number of messages. At the reference load, 20 ms cuts 110.6 messages per second to 42.8 writes and adds 7.6 ms on average.
- *One walk.* Queueing one shared frame for 10,000 in-memory receivers took 0.12 ms on one goroutine. Subscribing to the same stream waits at most that long.
- *Encoding inside `Publish`.* The registry calls the encoder under the stream lock. A client that subscribes with a new variant therefore cannot fall between the check "does anybody want this variant" and the delivery.
- *A slow client stays cheap.* Payload bytes are shared. A full queue holds 1,024 entries of 16 bytes.

**Library.** `github.com/gobwas/ws` v1.4.0 (MIT, with `httphead` and `pool`, also MIT) does the handshake and parses frame headers. liquiflow writes its own prepared frames to the `net.Conn`.

**Rejected.**

- *One system call per message.* It needs 2.3 times the CPU ([section 8](#8-capacity-model)).
- *One global 20 ms tick for all connections.* All 10,000 writes would start together, and a message in a quiet market would wait for no reason.
- *`coder/websocket` for the new endpoints.* It writes a header and flushes for each message and accepts no prepared frame.
- *`gorilla/websocket` with `PreparedMessage`.* It shares the frame but still makes one write per message.
- *A copy-on-write subscriber list.* Each of 10,000 reconnecting clients would copy a list of up to 80 KB.
- *An epoll loop without goroutines per connection.* It would save about 60 MB of stacks and add code for each operating system. Memory is not the limit.
- *Dropping frames of ordered streams.* The client's book would be wrong until it noticed the gap.

## 4. Derived data

**Decision.** Each gateway computes derived data in memory from the same events. ClickHouse stores history and restores a gateway. Kafka restores only the book and the IDs.

| Data | Live source | After a gateway restart |
|---|---|---|
| Full book, best bid and ask | `book` + `level` | Kafka checkpoint, then the log |
| Recent trades and aggregate trades, last 10,000 per symbol | `trade` | ClickHouse `md.trades` |
| 1-second bars, last 24 hours | trades | `md.trades` |
| 1-minute bars, last 8 days | 1-second bars | `md.klines_1m` |
| Current bar of each kline interval, for UTC and UTC+8 | trades | both tables |
| 24-hour ticker, 5-minute average price | 1-second bars | follows from the bars |
| Rolling windows (1 minute to 7 days), trading day | 1-minute bars | follows from the bars |
| Older klines, trades and aggregate trades, other time zones | ClickHouse query | no state |

- The gateway recomputes each window from its bars once per second. A day has 1,440 minute bars per symbol, so no incremental window structure is needed.
- The 24-hour ticker moves in steps of 1 second. Its `openTime` is the start of a second.
- One bar needs about 100 bytes. Three symbols need about 30 MB.
- An aggregate trade is complete when the `level` event of its action arrives. It needs no timer.
- `internal/market` holds one mutex per symbol. A REST request copies its levels under that mutex and encodes them after it.
- A trade whose ID is not higher than the last one is ignored. This removes duplicates in memory. ClickHouse removes them with `FINAL`.

**ClickHouse.** `md.trades` gets the columns `tid` and `aid` and a `minmax` index on `tid`. A new table, `md.klines_1m`, holds one bar per symbol and minute.

- A refreshable materialized view with `REFRESH EVERY 1 HOUR APPEND` fills it from `md.trades FINAL`. The table is a `ReplacingMergeTree`, so a bar that is written again replaces the old one.
- Each run covers the time from 10 minutes before the newest bar up to the start of the newest trade's minute. That last minute may be incomplete and is left out.
- A query takes the bars that exist from this table and every other minute from `md.trades`.

Two trials ran on ClickHouse 25.8.33. In the first, 92,160 of 1,152,000 trades were delivered twice and the last three hours arrived in one late batch. The bars were equal to those computed from the trades, and a page by `fromId` read 2 of 154 granules. In the second, the view ran while ClickHouse was 7.5 seconds behind. Bars and remaining trades together gave every trade once.

An existing volume needs a migration, because the schema file runs only on an empty one. The migration adds the columns with `ALTER TABLE md.trades` and then changes the view with `ALTER TABLE md.trades_mv MODIFY QUERY`. The view stays attached, so no trade is lost. The migration must run before the engine is upgraded. In the trial, a trade that arrived between the two statements was stored with `tid` 0. Trades recorded before the upgrade have `tid` 0 as well. The new API leaves them out, and `/v1` still returns them.

**Restore without a gap or a duplicate.** The checkpoint has a field `last_trade` per symbol: the newest trade that a `level` event or a hole has completed. Unlike `tid` in `book`, it is always a recorded trade, also right after an engine restart. It is called L here.

1. The gateway restores the checkpoint and reads the log. Book streams start. It keeps every trade that it applies itself. Their IDs are higher than L.
2. It polls ClickHouse until L has arrived there. ClickHouse reads the same log, a few seconds later.
3. Bars before the minute of L come from `md.klines_1m`, or from `md.trades` if the view has not written them yet.
4. The minute of L and the recent trades come from rows with 0 < `tid` ≤ L, followed by the gateway's own trades.
5. After every loss that only this gateway had (rule 3 in section 2), it repeats these steps. Without a checkpoint, the ID before the first trade it reads takes the place of L, and it waits for that first trade.

**Answers while history is missing.**

| Situation | Book, trade and best bid/ask data | Klines, tickers, average price, historical queries |
|---|---|---|
| No ClickHouse configured | live | Values since the gateway started. The user guide says so. |
| Restore is running | live | REST and WebSocket API: status 503 with code -1001. Streams accept the subscription and send nothing yet. |
| ClickHouse fails after the restore | live | Memory answers what it covers. Older ranges get 503 with -1001. |

A 24-hour volume that is too low looks correct, so an error is better.

**Rejected.**

- *One service that computes and publishes derived data.* It would be a new single point of failure for three symbols that cost each gateway almost nothing.
- *A migration that drops and creates `md.trades_mv`.* Two other views read `md.events_queue` and keep consuming, so the trades in between would be lost.
- *An incremental view for bars.* Kafka delivers at least once, and such a view counts a duplicate twice. The present schema avoids it for the same reason.
- *Bars from raw trades at query time only.* 1,000 daily bars would read about 5.5 billion trades per symbol.
- *Klines and tickers in the Kafka checkpoint.* Each record, written every 10 seconds, would grow by the bars of 8 days.

## 5. Listeners

**Decision.**

| Address | Paths |
|---|---|
| `-addr` (`:8080`) | `/api/v3/*`, `/ws`, `/ws/<stream>`, `/stream`, `/ws-api/v3`, `/v1/*`, `/healthz`, `/readyz`, `/metrics` |
| `-sbe-addr` (off by default, `127.0.0.1` in compose) | `/ws`, `/ws/<stream>`, `/stream` with SBE data in binary frames and control replies in JSON text frames |

**Why.** Binance uses the same paths on `stream.binance.com` and `stream-sbe.binance.com`. A client changes only the host, so liquiflow must separate them by address. `@trade` and `@depth` exist on both sides with different content. The flag is off by default so that two gateways on one host do not compete for a port. TLS ends at the load balancer.

**Rejected.** A path prefix such as `/sbe/ws` or a query parameter would need changes in client programs. Selection by `Host` header fails for clients that connect to an IP address. A second listener for the WebSocket API is not needed, because `/ws-api/v3` is a different path.

## 6. Limits

**Decision.** Each limit is a gateway flag with the documented value as its default. 0 turns a limit off.

| Flag | Default | When exceeded |
|---|---|---|
| `-ws-max-streams` | 1,024 per connection | Error reply to `SUBSCRIBE`, HTTP 400 for a URL |
| `-ws-max-messages` | 5 per second, counting ping, pong and text frames | Close 1008. It does not apply to `/ws-api/v3`, which uses request weight. |
| `-ws-connect-limit` | 300 attempts per IP in 5 minutes, all WebSocket paths together | HTTP 429 with `Retry-After` |
| `-rest-weight-limit` | 6,000 per IP and minute, REST and WebSocket API together. Opening a WebSocket API connection costs 2. | HTTP 429 with `Retry-After` and code -1003 |
| `-ws-max-lifetime` | 24 hours | Close 1001 |
| `-ws-ping-interval`, `-ws-pong-timeout` | 20 seconds, 60 seconds | Close 1008 |
| `-ws-max-connections` | 12,000 per gateway (not from Binance) | HTTP 503 |
| `-ws-accept-rate` | 2,000 upgrades per second and gateway (not from Binance) | HTTP 503 with `Retry-After` |
| `-trusted-proxies` | none (not from Binance) | The peer address is the client IP. |

A client message is limited to 64 KiB, which is enough for 1,024 stream names. A longer one closes the connection with 1009. The weights of the endpoints are in the [tables below](#rest).

`-trusted-proxies` lists the networks whose `X-Forwarded-For` header is believed. Behind a load balancer it is required. Without it all clients share one IP and the 301st connection in 5 minutes is refused. An IPv6 client is counted by its /64 network.

**Why.** Each gateway counts alone, in memory. The limits protect one gateway, and one gateway's memory is what they must protect.

**Rejected.** A shared counter in Redis would add a dependency to each request for a more exact limit. Automatic bans (HTTP 418) are left out: 429 already protects the gateway, and a ban list needs its own operation. Fixed constants would make a later load test from one machine impossible.

## 7. Several gateways

**Decision.** Gateways share nothing. A load balancer sends a client to any gateway with `/readyz` 200. No session is sticky.

`/readyz` is 200 when the data is fresh, the restore has finished or 60 seconds have passed, and the gateway is not draining. `/healthz` keeps its meaning.

**Planned stop.**

```mermaid
sequenceDiagram
  participant O as Operator
  participant G as Gateway A
  participant L as Load balancer
  participant C as Client
  O->>G: SIGTERM
  G->>L: /readyz answers 503
  Note over G: 5 s, new upgrades get 503
  G->>C: serverShutdown, T = planned end
  Note over G,C: 30 s, connections close evenly with 1001
  C->>L: reconnect
  L->>C: gateway B, same IDs
  G->>O: exit
```

The flag `-drain` sets the 30 seconds. The process manager must allow 40 seconds before it kills the gateway. A second SIGTERM ends it at once.

**Reconnect storms.** A planned stop of 10,000 clients causes 333 reconnects per second. After a crash all clients return at once, and two limits protect the other gateways. `-ws-accept-rate` spreads the upgrades, and `-ws-max-connections` refuses what does not fit in memory. The depth snapshots cost little, because each is a copy of a small book. With N gateways, plan for (N - 1) × 10,000 clients so that the loss of one leaves room.

**Why losing one gateway loses no data.** A gateway holds only copies. The engine and the bridge do not wait for it. The log keeps every recorded event for the Kafka retention time, and all gateways use the same IDs. The client takes a new depth snapshot from another gateway. It fetches the trades it missed with `aggTrades` or `historicalTrades` and the last ID it saw plus one. In `-connect` mode the IDs also agree, but trades from before the start of the other gateway are not available there.

**Close codes.**

| Code | Meaning | Client action |
|---|---|---|
| 1001 | Planned stop or 24-hour limit | Reconnect |
| 1008 | Too many messages, or no pong | Correct the client |
| 1009 | Message too long | Correct the client |
| 1012 | The gateway's state restarted or is stale | Reconnect and take a new snapshot |
| 1013 | The client was too slow | Reconnect and take a new snapshot |

A client that does not read may see a broken connection instead of the code. It never sees a silent gap.

**Rejected.** Sticky sessions add state to the load balancer and gain nothing, because all gateways are equal. Closing all connections at once moves the whole load in one second. Sharing sessions between gateways would need a common store on the path of each message.

## 8. Capacity model

**Decision.** One gateway for 10,000 clients is sized at 8 cores, 4 GiB of memory and a 10 Gbit/s network interface, with a flush interval of 20 ms. By calculation this meets both targets: memory at most 4 GiB, and p99 fan-out delay at most 250 ms. A core means one core of the measured machine.

**Reference load.** C = 10,000 clients on one gateway. Each subscribes to `btcusdt@aggTrade`, `btcusdt@bookTicker` and `btcusdt@depth@100ms`. The engine runs at 500 actions per second over three symbols.

### Event counts

The counts come from `liquiflow-engine --rate 0 --max-actions 100000 --seed 1`, scaled to 500 actions per second (199.8 seconds). Sizes are those of our own JSON with 8 decimals and 16-digit IDs.

| BTC-USD | Per second | Payload, average bytes |
|---|---|---|
| Best bid or ask changes (`@bookTicker`) | 58.8 | 112 |
| Trades (`@trade`) | 63.9 | 141 |
| Aggregate trades (`@aggTrade`) | 41.8 | 186 |
| `level` events | 166.3 | 151 |
| `@depth@100ms` | 10.0 | 429 (p99 585) |
| **Reference client** | **110.6** | **168.5, or 18,630 bytes per second** |

Seeds 2, 3 and 7 gave 107 to 109 messages per second. A run of 5,000,000 actions gave 108.8, and its busiest second had 173.

### Unit costs

These are short runs in one process on an Apple M1 Max with Go 1.26.0, at a load average of about 6. Each time is the higher of two passes. The memory values come from one pass.

| Symbol | Meaning | Value |
|---|---|---|
| t_push | queue one shared frame for one receiver | 12 ns |
| t_flush | wake a writer and empty its queue, including the queueing | 2.17 µs |
| t_write | one `writev` of 3 frames of 170 bytes on loopback | 2.49 µs |
| h | heap of an idle connection, 50 connections, without stream entries and limits | 2,823 bytes |
| s | stack of an idle connection (2 goroutines) | 5,898 bytes |

### Formulas

- m is the number of messages per client and second, and p is their payload in bytes per second.
- g is the number of moments per second at which at least one message becomes ready. It is 67.6 here.
- f is the flush interval, N the number of cores, and S = 3 the safety factor for times.

| Quantity | Formula |
|---|---|
| Writes per client and second | W = 1 / (f + e^(-g·f) / g) |
| Messages per second | C · m |
| Bandwidth | C · (p + m · header + W · 66), with 2 or 4 header bytes per frame and 66 bytes of Ethernet, IP and TCP headers per write |
| CPU cores | S · C · W · (t_flush + t_write) |
| Time of one round (one message to all clients) | T = C · t_push + C · (t_flush + t_write) / N |
| Worst fan-out delay | D = f + 2 · S · T |
| Go memory | 2 · (base + C · (heap + stack + queue)), because `GOGC=100` lets the heap double |
| Kernel memory | C · 128 KiB, because Linux doubles `SO_SNDBUF` |

D is a bound for the p99, apart from the delays listed under [Not measured yet](#not-measured-yet). A message waits at most one flush interval, then for the round in progress, then for its own round. This holds while S · T is shorter than f.

### Result

The replay of the recorded messages gave W = 42.8. The formula gives 42.0.

| Quantity | Calculation | Result | Target |
|---|---|---|---|
| Messages | 10,000 × 110.6 | 1.11 million per second | |
| Bandwidth, raw | 10,000 × (18,630 + 325 + 2,825) | 218 MB/s, 1.74 Gbit/s | |
| Bandwidth, combined | 10,000 × (22,870 + 442 + 2,825) | 261 MB/s, 2.09 Gbit/s | |
| CPU | 3 × 10,000 × 42.8 × 4.66 µs | 6.0 of 8 cores | |
| CPU, busiest second (W ≤ 50) | 3 × 10,000 × 50 × 4.66 µs | 7.0 of 8 cores | |
| One round, T | 0.12 ms + 10,000 × 4.66 µs / 8 | 5.9 ms, 17.8 ms with S | shorter than f |
| Worst fan-out delay | 20 + 2 × 17.8 | 56 ms | at most 250 ms |
| Go memory, design budget | 2 × (200 MiB + 10,000 × (16 + 8 + 16) KiB) | 1.15 GiB | |
| Go memory, at the test limit of 64 KiB of heap | 2 × (200 MiB + 10,000 × (64 + 8 + 16) KiB) | 2.07 GiB | |
| Kernel buffers, every client slow | 10,000 × 128 KiB | 1.22 GiB | |
| **Memory, worst case** | 2.07 + 1.22 | **3.29 GiB** | at most 4 GiB |

- The base of 200 MiB covers the `/v1` journal, bars, books, retained frames and the Kafka client.
- At `-ws-max-connections` (12,000) the worst case is 3.87 GiB.
- The present design needs 2 × 10,000 × 220,240 bytes = 4.1 GiB for idle connections alone.

The choice of the flush interval follows from the same numbers.

| Flush interval | Writes per client and second | Average added delay | Cores with S = 3 |
|---|---|---|---|
| none, one write per message (1.90 µs for a single frame) | 110.6 | 0 ms | 13.5 |
| 0 ms, only what is ready together | 67.6 | 0 ms | 9.5 |
| 10 ms | 58.4 | 2.3 ms | 8.2 |
| **20 ms** | **42.8** | **7.6 ms** | **6.0** |
| 50 ms | 19.9 | 23.6 ms | 2.8 |

### Sensitivity

- *Event rate.* W cannot pass 1/f = 50, so five times the events cost about one sixth more writes. Bandwidth grows in proportion, to about 8 Gbit/s. The network is the first limit.
- *Unit costs.* If they are four times the measured values instead of three, the 8 cores are full. Rounds then take longer than 20 ms, each write carries more frames, and the delay grows. Connections are not lost.
- *Several hot symbols.* Clients that split over symbols cause shorter rounds. Clients that subscribe to three symbols triple p.

### Not measured yet

| Input | Used here | Measured by |
|---|---|---|
| Heap of a real connection with subscriptions and limits | budget 16 KiB, test limit 64 KiB | `fanout` |
| Write cost on Linux with a real network interface | loopback on macOS × 3 | a later test on separate machines |
| Encoding time per message | left out, about 700 encodings per second in total | `streams-1`, `sbe` |
| SBE message sizes | not included | `sbe` |
| Garbage collection and scheduling delay | left out | `capacity` |
| Handshake cost during a reconnect storm | not included | `capacity` |
| Kernel memory of an idle socket | not included | a later test on separate machines |

`cmd/lfcapacity` will replace the assumptions with values from the finished code. TLS in the gateway is not included. Clients of `/v1` are not included either, because each one still costs a queue of 8,192 slots.

**Rejected.** A load test was ruled out for now, because this machine cannot carry it. A flush interval of 50 ms halves the CPU again but adds 16 ms to each message on average, and the target does not need it. Sizing by average cost without a safety factor would hide that the unit costs come from another operating system.

## Packages

```text
engine/src/          level, book and heartbeat events, tid, aid, instruments, --id-base
internal/feed/       new event types
internal/bridge/     ID guard, snapshot held back until it passes
internal/kafkalog/   full book, max_ids and last_trade in the checkpoint; shared or local loss
internal/hub/        /v1 only; drops book events
internal/market/     full book, trades, aggregate trades, best bid and ask, decimal strings
internal/stats/      bars, klines, tickers, average price, restore from ClickHouse
internal/history/    ClickHouse queries by trade ID and by bar
internal/fanout/     stream registry, connection reader and writer, limits, drain
internal/sbe/        SBE encoders
internal/spot/       REST, streams, WebSocket API, request weight, errors
cmd/lfcapacity/      capacity calculation
examples/            local order book client, SBE decoder client
```

`internal/fanout` and `internal/sbe` import no other liquiflow package except `internal/metrics`. `internal/market` does not import `internal/spot`.

## Interfaces between the work items

Names may change in the implementation. The behavior in the comments may not, unless the change also corrects this document.

```go
package market

type Symbol struct {
	Feed, Name      string // "BTC-USD", "BTCUSDT"
	Base, Quote     string
	PxDec, QtyDec   int
	MinPx, PxStep   int64 // ticks
	MinQty, QtyStep int64 // quantity units
}

type Level struct{ Px, Qty int64 }

type Trade struct {
	ID, AggID, Px, Qty int64
	Time               int64 // engine ts in nanoseconds
	BuyerMaker         bool
}

type AggTrade struct {
	ID, FirstID, LastID, Px, Qty, Time int64
	BuyerMaker                         bool
}

type BBO struct{ Bid, Ask Level } // a zero Level is an empty side

// Update is the effect of one order action, or a merge after a hole.
type Update struct {
	Sym        *Symbol
	U          int64 // update ID after this update
	Time       int64
	Trades     []Trade
	AggTrades  []AggTrade
	Bids, Asks []Level // changed levels, new totals, 0 removes
	BBO        *BBO    // nil if unchanged
}

type Listener interface {
	OnUpdate(*Update) // on the feed goroutine; must not block or keep the slices
	OnRestart()       // this gateway alone missed events: close all streams with 1012
}

func (s *State) Apply(ev feed.Event)
func (s *State) Restore(epoch string, seq uint64, events []feed.Event)
func (s *State) Disconnected()
func (s *State) Err() error // nil while the data is complete and fresh
func (s *State) Depth(sym *Symbol, limit int) (u int64, bids, asks []Level, err error)
func (s *State) RecentTrades(sym *Symbol, limit int) ([]Trade, error)
```

```go
package fanout

type Mode int

const (
	Ordered Mode = iota // every frame, or the connection closes with 1013
	Latest              // for a blocked client, a newer frame replaces an unsent one
)

type Variant uint8 // meaning defined by the caller

type Frame struct{ /* complete unmasked WebSocket frame, never modified */ }

func NewFrame(binary bool, payload []byte) *Frame

// Stream returns the stream with this name and creates it if needed. The
// caller checks names from clients first, so they cannot create streams.
func (r *Registry) Stream(name string, mode Mode) *Stream

// Publish calls encode at most once for each variant that has a subscriber.
// It never waits for a socket.
func (s *Stream) Publish(encode func(Variant) *Frame)

type ConnOptions struct {
	OnText      func(*Conn, []byte) // on the reader goroutine
	MaxMessages int                 // per second, 0 for /ws-api/v3
}

// Accept checks the connection limits, upgrades the request and starts the
// two goroutines of the connection.
func (r *Registry) Accept(w http.ResponseWriter, req *http.Request, o ConnOptions) (*Conn, error)

// Subscribe takes effect before it returns: every later Publish reaches c.
// For a stream that c already has, it changes the variant.
func (c *Conn) Subscribe(v Variant, streams ...*Stream) error

// Unsubscribe also removes an unsent Latest frame.
func (c *Conn) Unsubscribe(streams ...*Stream)

func (c *Conn) Send(f *Frame) error // replies, ordered
func (r *Registry) CloseAll(code int, reason string)
func (r *Registry) Drain(ctx context.Context, notice *Frame, window time.Duration)
```

```go
package spot

// Query answers one request. REST and the WebSocket API both call it.
func (a *API) Query(ctx context.Context, method string, p Params) (Result, *Error)

type Result interface {
	AppendJSON(dst []byte, microseconds bool) []byte
	AppendSBE(dst []byte) []byte
}
```

These conventions apply to all work items.

- Prices and quantities in JSON are strings with exactly 8 decimals. Values are computed as integers and never as floating point numbers.
- SBE uses the exponent -8 for prices and quantities, so its mantissas are the JSON digits without the point.
- `E` of trade and depth events is the engine's `ts` of the newest event included. For trades it is equal on every gateway. Depth windows start at different times on each gateway, so their `U`, `u` and `E` differ while the books at the same `u` do not. `E` of timed streams is the gateway's clock.
- `T` of a trade is its `ts`. The buyer is the maker when `aggressor` is `sell`.
- Kline and ticker timers may fire at different times on two gateways. The values for the same trades are equal.

## Work items

| Work item | Delivers | Needs |
|---|---|---|
| `engine` | events of section 1, bridge rule, checkpoint with `max_ids` and `last_trade` | this document |
| `fanout` | `internal/fanout`, metrics, micro-benchmarks | this document |
| `sbe` | `internal/sbe`, conformance script | this document |
| `market` | `internal/market`, the cases of section 2 as tests | `engine` |
| `rest-1` | exchange information, depth, recent trades, price and book tickers, request weight | `market` |
| `stats` | `internal/stats`, ClickHouse schema and migration | `market` |
| `streams-1` | control messages, trade, book ticker and depth streams | `market`, `fanout` |
| `rest-2` | historical trades, klines, statistics | `rest-1`, `stats` |
| `streams-2` | kline, ticker and average price streams | `streams-1`, `stats` |
| `streams-sbe` | SBE listener | `streams-1`, `sbe` |
| `ws-api` | `/ws-api/v3`, SBE for REST and WebSocket API | `rest-2`, `fanout`, `sbe` |
| `capacity` | `cmd/lfcapacity`, `docs/capacity-10k.md` | `streams-2`, `streams-sbe` |
| `compat` | check with the official connectors, user guide | `ws-api`, `capacity` |

## Endpoints and streams

"Supported" means planned for this API. The compatibility check must call each supported row.

### REST

| Endpoint | Status | Weight | Note |
|---|---|---|---|
| `GET /api/v3/ping` | supported | 1 | |
| `GET /api/v3/time` | supported | 1 | gateway clock |
| `GET /api/v3/exchangeInfo` | supported | 20 | real filter values from `instruments` |
| `GET /api/v3/depth` | supported | by `limit` | full book, up to 7,500 levels per side; limits above 5,000 weigh 500 |
| `GET /api/v3/trades` | supported | 25 | |
| `GET /api/v3/historicalTrades` | supported | 25 | memory, then ClickHouse |
| `GET /api/v3/aggTrades` | supported | 4 | memory, then ClickHouse |
| `GET /api/v3/klines` | supported | 2 | all 16 intervals, `timeZone` |
| `GET /api/v3/uiKlines` | supported | 2 | same data as `klines` |
| `GET /api/v3/avgPrice` | supported | 2 | 5 minutes |
| `GET /api/v3/ticker/24hr` | supported | by symbols | window moves in steps of 1 second |
| `GET /api/v3/ticker/tradingDay` | supported | 4 per symbol | |
| `GET /api/v3/ticker/price` | supported | by symbols | |
| `GET /api/v3/ticker/bookTicker` | supported | by symbols | |
| `GET /api/v3/ticker` | supported | 4 per symbol | |
| `GET /api/v3/executionRules` | excluded | | The engine has no price range rules. |
| `GET /api/v3/referencePrice` | excluded | | The engine has no reference price. |
| `GET /api/v3/referencePrice/calculation` | excluded | | The engine has no reference price. |
| `GET /api/v3/historicalBlockTrades` | excluded | | The engine has no block trades. |
| `/api/v3/order`, `/api/v3/order/test`, `/api/v3/order/cancelReplace`, `/api/v3/order/amend/keepPriority`, `/api/v3/order/oco`, `/api/v3/openOrders` | excluded | | Market data only. |
| `/api/v3/orderList` and `/api/v3/orderList/oco`, `/oto`, `/otoco`, `/opo`, `/opoco`, `/api/v3/sor/order`, `/api/v3/sor/order/test` | excluded | | Market data only. |
| `/api/v3/account`, `/api/v3/account/commission`, `/api/v3/allOrders`, `/api/v3/allOrderList`, `/api/v3/openOrderList`, `/api/v3/myTrades`, `/api/v3/myAllocations`, `/api/v3/myFilters`, `/api/v3/myPreventedMatches`, `/api/v3/rateLimit/order`, `/api/v3/order/amendments` | excluded | | There are no accounts. |

Excluded paths answer HTTP 404 with a JSON error body.

### JSON streams

`/ws`, `/ws/<stream>` and `/stream?streams=` are supported with `SUBSCRIBE`, `UNSUBSCRIBE`, `LIST_SUBSCRIPTIONS`, `SET_PROPERTY`, `GET_PROPERTY`, `timeUnit=MICROSECOND` and `serverShutdown`.

| Stream | Status | Speed | Mode or reason |
|---|---|---|---|
| `<symbol>@aggTrade` | supported | real time | ordered |
| `<symbol>@trade` | supported | real time | ordered |
| `<symbol>@bookTicker` | supported | real time | latest |
| `<symbol>@depth`, `<symbol>@depth@100ms` | supported | 1000 ms, 100 ms | ordered |
| `<symbol>@depth5`, `@depth10`, `@depth20`, each also with `@100ms` | supported | 1000 ms, 100 ms | latest |
| `<symbol>@kline_<interval>` | supported | 1000 ms for `1s`, else 2000 ms | ordered |
| `<symbol>@kline_<interval>@+08:00` | supported | 1000 ms for `1s`, else 2000 ms | ordered |
| `<symbol>@miniTicker`, `<symbol>@ticker` | supported | 1000 ms | latest |
| `!miniTicker@arr` | supported | 1000 ms | ordered |
| `<symbol>@ticker_1h`, `@ticker_4h`, `@ticker_1d` | supported | 1000 ms | latest |
| `!ticker_1h@arr`, `!ticker_4h@arr`, `!ticker_1d@arr` | supported | 1000 ms | ordered |
| `<symbol>@avgPrice` | supported | 1000 ms | latest |
| `<symbol>@referencePrice` | excluded | | The engine has no reference price. |
| `<symbol>@blockTrade` | excluded | | The engine has no block trades. |
| User data streams | excluded | | There are no accounts. |

Binance documents replacement of outdated values only for the SBE stream `@bestBidAsk`. liquiflow also does it for the JSON streams marked "latest". Only a client that is behind notices it.

### SBE streams

The schema is 1:0. All of these streams are on `-sbe-addr`.

| Stream | Status | Speed | Message | Mode |
|---|---|---|---|---|
| `<symbol>@trade` | supported | real time | `TradesStreamEvent` | ordered |
| `<symbol>@bestBidAsk` | supported | real time | `BestBidAskStreamEvent` | latest |
| `<symbol>@depth` | supported | 10 ms | `DepthDiffStreamEvent` | ordered |
| `<symbol>@depth20` | supported | 50 ms | `DepthSnapshotStreamEvent` | latest |

### WebSocket API

| Method | Status | Note |
|---|---|---|
| `ping`, `time`, `exchangeInfo` | supported | same query code as REST |
| `depth`, `trades.recent`, `trades.historical`, `trades.aggregate` | supported | same query code as REST |
| `klines`, `uiKlines`, `avgPrice` | supported | same query code as REST |
| `ticker.24hr`, `ticker.tradingDay`, `ticker`, `ticker.price`, `ticker.book` | supported | same query code as REST |
| `serverShutdown` event | supported | needs `ServerShutdownEvent` (610) in SBE sessions |
| `executionRules`, `referencePrice`, `referencePrice.calculation`, `blockTrades.historical` | excluded | The engine has no such data. |
| `order.*`, `orderList.*`, `sor.order.*`, `openOrders.*`, `openOrderLists.status`, `allOrders`, `allOrderLists` | excluded | Market data only. |
| `account.*`, `my*`, `session.*`, `userDataStream.*` | excluded | There are no accounts. |

Excluded methods get the error for an unknown method.

### SBE for REST and the WebSocket API

The schema is 3:5 only. Binance released 3:6 on 2026-11-12 and marks 3:5 as deprecated. It supports a deprecated schema for at least 6 months, so 3:5 is valid until 2027-05-12 or later. In the messages this API sends, 3:6 differs in three optional flags of `ExchangeInfoResponse` and in the shutdown time of `ServerShutdownEvent`. `internal/sbe` keeps the version in one constant so that the later change stays small. Version 3:6 was rejected for now because the plan for this API fixes 3:5.

| Message | Used for |
|---|---|
| 50, 100 to 103 | WebSocket wrapper, error, ping, time, exchange information |
| 200 to 216 | depth, trades, aggregate trades, klines, average price, all tickers |
| 610 | `serverShutdown` in SBE sessions of the WebSocket API |
| 104, 105, 217 to 219 | not used, their endpoints are excluded |

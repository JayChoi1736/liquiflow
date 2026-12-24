# liquiflow

A platform for processing and distributing real-time market data at high volume and low latency.

A matching engine generates order, trade and book events. liquiflow streams them to many consumers in order, without gaps, and as fast as possible.

The goal is a commercial-grade market data platform: real domestic (KRX, Nextrade) and international feeds, history and analytics, binary delivery, and capacity for a large number of concurrent users. The core pipeline below is working today; the rest is planned in the [roadmap](#roadmap).

```
┌──────────────────────────┐   NDJSON over    ┌──────────────────────┐
│ engine (C++)             │  TCP / Unix sock │ gateway (Go) × N     │──► WebSocket  /v1/ws
│  order flow → matching   ├─────────────────►│  snapshot cache      │──► SSE        /v1/stream
│  → seq/ts → publish      │                  │  fan-out, backpres.  │──► REST       /v1/snapshot
└──────────────────────────┘                  └──────────────────────┘
             └──► internal consumers can subscribe to the engine directly
```

- **Engine**: one thread with non-blocking I/O and no locks. Matching, encoding and publishing all happen in a single loop.
- **Gateway**: stateless, so you can run as many as you need. It caches the latest book state and fans events out to clients.
- **Consistency**: every event carries a monotonic `seq` and a nanosecond `ts`. Consumers get a snapshot first, then incremental updates, so gaps can be detected.
- **Isolation**: a consumer that falls behind is disconnected instead of slowing down the rest. It recovers from a fresh snapshot when it reconnects.
- **Event log**: `lfbridge` copies the engine stream into Kafka. Gateways can read that log instead of the engine (`-kafka`), so a client can resume its cursor on any gateway, and ClickHouse loads history from it.

## Quick start

Requires CMake ≥ 3.16, a C++17 compiler and Go ≥ 1.26. `make test` also needs Python 3.

```sh
git clone --recursive https://github.com/JayChoi1736/liquiflow.git && cd liquiflow
make                 # build engine + gateway
make run-engine      # engine publishes on 127.0.0.1:9100 (creates .liquiflow-dev/engine.token on first use)
make run-gateway     # gateway authenticates with that token, serves on :8080 (viewer at http://localhost:8080)
```

```sh
websocat 'ws://localhost:8080/v1/ws?symbols=BTC-USD&types=trade,bbo'
curl -N  'localhost:8080/v1/stream?types=trade'
```

With Docker (no local toolchain needed; the submodule must be checked out):

```sh
docker compose up --build   # viewer at http://localhost:8080
```

This starts the engine, `lfbridge`, Kafka, ClickHouse and a gateway. A one-shot service, `engine-setup`, first creates the engine's [ID file](#ids-that-survive-a-restart) if there is none. `lfbridge` copies every engine event into the Kafka event log (topic `md.events`); the gateway reads that log (`-kafka`) for live streams and replay, and ClickHouse loads trades, BBO and depth from it for `/v1/candles`, `/v1/trades` and `/v1/stats`. `docker compose --profile multi-gateway up` adds a second gateway on ports 8081 and 8091 (`HTTP_PORT_B`, `SBE_PORT_B`) to try resuming a cursor on another gateway. The engine publishes on a Unix socket in a volume shared only with the bridge, so it needs no TCP port or token. Only the gateway and ClickHouse's HTTP port are published, on `127.0.0.1`. Set `HTTP_PORT`, `SBE_PORT`, `CLICKHOUSE_HTTP_PORT`, `ENGINE_RATE` or `CLICKHOUSE_PASSWORD` to override the defaults (8080, 8090, 8123, 500 actions/s, `liquiflow-dev`). `docker build --target engine`, `--target gateway` or `--target bridge` builds a single image; the gateway image also contains `lfbench`.

Other setups:

```sh
engine/build/liquiflow-engine --listen unix:/run/liquiflow.sock   # same-host consumers
bin/liquiflow -connect unix:/run/liquiflow.sock
make run                                                          # gateway spawns the engine (dev)
```

### Engine port authentication

Consumers (gateways, `lfbridge`, `lfbench`, your own services) reach the engine over a Unix socket or TCP.

- **Unix socket** (`--listen unix:/path`): no token. The socket file's permissions and directory control access. Compose uses this.
- **TCP** (`--listen host:port`): the engine refuses to start without `--auth-token-file PATH`. A client must send `AUTH <token>\n` as its first line within 5 s, and receives nothing before that, not even the snapshot. A missing, wrong or malformed token gets one line, `{"type":"error","error":"authentication failed"}` (or `"authentication timeout"`), and the connection is closed. The engine logs why, without the token: `client 10.0.0.7:51234 disconnected: authentication failed: invalid token`. The gateway and `lfbridge` log each refusal as an ERROR `feed retrying` record with `err_kind=auth` and `err="engine rejected the connection: authentication failed"` (never the token), and keep retrying with backoff (up to 5 s), re-reading the token file on every attempt. The gateway's `/healthz` stays 503 meanwhile. A refused attempt is not a connection: it logs no `connected`/`disconnected` state, does not change `feed_disconnects`/`feed_reconnects`, and does not start a new `lfbridge` epoch.

```sh
openssl rand -hex 32 > engine.token && chmod 600 engine.token
engine/build/liquiflow-engine --listen 127.0.0.1:9100 --auth-token-file engine.token
bin/liquiflow -connect 127.0.0.1:9100 -engine-token-file engine.token
bin/lfbridge  -connect 127.0.0.1:9100 -engine-token-file engine.token -brokers kafka:9092
bin/lfbench   -engine  127.0.0.1:9100 -engine-token-file engine.token
```

**Token file.** One token per line, 32 to 256 printable ASCII characters without spaces; blank lines and `#` comments are ignored. The engine accepts every token in the file; clients send the first one and ignore the file for `unix:` addresses. Keep the file `chmod 600`, owned by the service user, and out of the repository, images and command lines (`make run-engine` keeps its development token in the git-ignored `.liquiflow-dev/`). The engine fails closed: it does not start with an unreadable, empty or invalid file, and if the file later becomes unusable it refuses new connections (authenticated ones continue).

**Rotation without restart.** The engine re-reads its file for every new connection, and clients re-read theirs on every reconnect.

1. Add the new token as a second line in the engine's file. Write a temporary file and rename it over the old one, so the engine never reads a half-written file.
2. Put the new token in each client's file and restart or reconnect the clients.
3. Remove the old line from the engine's file.

Connections stay open through a rotation. To also cut off sessions that used a leaked token, restart the engine after step 3.

**Limits.** The token authenticates clients; it encrypts nothing. Over TCP the token and every event cross the network in plaintext, so anyone who can observe that traffic can read the stream and reuse the token. `--listen` therefore still accepts only loopback addresses (`127.0.0.0/8`, `::1`); any other host, including `0.0.0.0`, `[::]` and `::ffff:127.0.0.1`, also needs `--allow-external-bind`. Pass it only on a restricted private network or behind an encrypted tunnel (WireGuard, SSH, or a TLS proxy). All tokens grant the same access (the full stream); there is no per-client identity, no rate limit on failed attempts, and revocation means removing a line.

## Events

NDJSON, one event per line. Prices are integer ticks. The demo viewer displays them assuming 1 tick = 0.01 (`px:14999` → `149.99`); this is a display convention, not an exchange tick size.

```jsonc
{"seq":1,"ts":…,"type":"hello","symbols":["BTC-USD",…],"run":"189b79804f74a646","id_base":1798111656182479,"last_id":1798111656182479,"instruments":[…]}
{"seq":…,"type":"order","sym":"ETH-USD","event":"accept|cancel|reject|…","oid":38,"side":"sell","px":350009,"qty":190}
{"seq":…,"type":"trade","sym":"SOL-USD","px":14999,"qty":100,"aggressor":"sell","taker":71,"maker":41,"tid":1798111656182483,"aid":1798111656182481}
{"seq":…,"type":"bbo","sym":"ETH-USD","bid":{"px":349960,"qty":1300,"n":10},"ask":{"px":349963,"qty":700,"n":7}}
{"seq":…,"type":"depth","sym":"SOL-USD","bids":[[15008,150,3],…],"asks":[…]}   // [px, qty, orders], top 10
{"seq":…,"type":"level","sym":"SOL-USD","u":1798111656182522,"bids":[[14991,0],[14987,40]],"asks":[]}   // [px, new total qty], any depth
{"seq":…,"type":"heartbeat"}
```

| Event | When | Fields |
|---|---|---|
| `hello` | First event of every connection | `run`: random ID of the engine process. `id_base`: every `u`, `tid` and `aid` of this process is higher. `last_id`: the highest one used so far. `source`: from the ID file, absent without one. `unused`: `true` if no consumer has received an ID of this source yet. `instruments`: see below. |
| `order` | Each order event | `event`, `oid`, `side`, `px`, `qty` |
| `trade` | Each trade | `tid` rises by one per trade of the symbol. `aid` rises by one when the order action, the taker order or the price differs from the symbol's previous trade. |
| `bbo`, `depth` | The best price, or one of the 10 best levels, changed | Quantity and number of orders per level |
| `level` | Last event of each order action that changed a price level | Every aggregated level that the action changed, at any depth, with its new total quantity. A quantity of 0 removes the level. `u` rises by one per `level` event of the symbol. |
| `book` | Only in the snapshot that the engine sends to a new consumer, after `depth` and `bbo` | All levels of the symbol as `[px, qty]`, best first, with the `u`, `tid` and `aid` that they include. It reuses the current `seq`. |
| `heartbeat` | The engine has published nothing for 100 ms | None |

`instruments` describes each symbol: `sym`, `base`, `quote`, the decimals of prices (`px_dec`) and quantities (`qty_dec`), and the smallest value and step of both (`min_px`, `px_step`, `min_qty`, `qty_step`, all as integers). With `px_dec` 2 and `qty_dec` 5, the trade price `6500000` is 65000.00 and the quantity `30` is 0.00030.

To keep a full book, start with `book` and apply each `level` whose `u` is one higher than the book's. Any other `u` means that you have missed a change. A `hello` without `"snapshot":true` starts every book empty at `id_base`.

Gateways do not forward `book` to `/v1` clients. A client without a `types` filter also receives `level` and `heartbeat`, because they take a `seq` and would otherwise look like loss.

**Snapshot, then increments.** When you subscribe you first get `hello`, then the gateway's cached latest `depth` and `bbo` for each matching symbol, then live events. When you receive `hello`, reset your state; `seq` may restart after an engine restart.

- **Cached state is not a sequenced snapshot.** The cached events are the last ones the gateway saw: they may lack `"snapshot":true`, carry older `seq` values, and arrive in symbol order rather than `seq` order. Do not use them for gap detection.
- **Unfiltered live events are contiguous.** On a subscription without `symbols`/`types`, live events follow one another as `seq+1`, so a jump means loss.
- **Filtered streams skip.** `seq` (and the SSE `id`) is engine-global. A filtered stream legitimately skips other symbols and types, so `8 → 12` alone does not prove loss, and a filtered client cannot tell skips from loss.
- **Recovery.** A plain `/v1/stream` or `/v1/ws` subscription does not resume from `Last-Event-ID`. After an error or a closed stream, discard local state and resubscribe for a fresh `hello` and cached state. `/v1/snapshot/{symbol}` returns the latest depth/bbo, not a position in the stream. To resume after a short break instead, use `/v1/replay` or `/v1/ws?epoch=…&after=…` (see the bounded replay contract below). Lossless history needs an unfiltered feed and durable storage.

[`examples/filtered-consumer`](examples/filtered-consumer/main.go) is a small SSE client that follows these rules: `go run ./examples/filtered-consumer 'http://localhost:8080/v1/stream?symbols=BTC-USD&types=trade,bbo'`.

Subscription `symbols` must match names announced by the engine's current `hello` (check `/v1/symbols`); `--symbols` can change this list. `types` accepts comma-separated `hello`, `order`, `trade`, `bbo`, `depth`, `level`, and `heartbeat`. `hello` is always delivered regardless of the type filter. An omitted or empty filter means all symbols/types. Unknown symbols or types, empty list items and repeated parameters get a JSON HTTP 400 before SSE starts or the WebSocket upgrades. While the engine is not connected (before its first `hello`, or after a disconnect) symbols cannot be checked, so the subscription is accepted and waits for the engine.

### IDs that survive a restart

`u`, `tid` and `aid` start at the clock in microseconds. With `--id-file` the engine also keeps the highest ID that it may use in a file, so the IDs never go back, even if the clock does.

```sh
engine/build/liquiflow-engine --id-file /var/lib/liquiflow/ids --id-file-create kafka   # once; use "connect" for a gateway without Kafka
engine/build/liquiflow-engine --id-file /var/lib/liquiflow/ids --listen unix:/run/liquiflow.sock
```

- The first command creates the file, prints its random `source` and exits. The engine does not start if the file is missing or damaged, because nothing else proves which IDs clients have seen.
- The directory must be on ext4, XFS or APFS. In a container, mount a named volume. Leave it out of backups and snapshots, because an old copy looks valid.
- An engine whose source was made with `connect` serves one consumer at a time.

`lfbridge` checks every engine against the log before it records anything. It refuses an engine whose IDs or time would go back, or whose decimals differ, and logs `engine refused` with the reason. It writes the source into the log only while Kafka has exactly one broker with one replica and `flush.messages` is 1. Without a source `/v1` works as before. The [spot market data API](#spot-market-data-api) needs the source. [`docs/spot-api-architecture.md`](docs/spot-api-architecture.md#2-ids) has the rules, and says what to do after a loss.

## Gateway API

| Endpoint | |
|---|---|
| `GET /v1/ws?symbols=A,B&types=trade,bbo` | WebSocket, one event per text message |
| `GET /v1/stream?symbols=…&types=…` | Server-Sent Events (`event:` = type, `id:` = seq) |
| `GET /v1/cursor` | current gateway `{epoch,seq}`; 503 if engine not ready |
| `GET /v1/replay?epoch=E&after=N` | bounded SSE replay after N, then live (also accepts `Last-Event-ID`) |
| `GET /v1/ws?epoch=E&after=N` | bounded replay WebSocket; plain `/v1/ws` retains snapshot behavior |
| `GET /v1/snapshot/{symbol}` | latest `depth` and `bbo` while engine ready; 503 during disconnect; `Cache-Control: no-store` |
| `GET /v1/symbols` | symbols announced by the engine |
| `GET /healthz` | stats and feed readiness (below); returns 503 while the feed is not ready |
| `GET /readyz` | whether the gateway may serve the spot market data API (below); 503 with the reason while it may not |
| `GET /metrics` | archive replay slots and Kafka consumer lag in Prometheus text format ([metrics](#metrics)) |
| `GET /v1/candles/{symbol}?interval=1m&from=…&to=…` | recorded OHLCV candles; 503 without `-clickhouse` |
| `GET /v1/trades/{symbol}?from=…&to=…&limit=…` | recorded trades, oldest first; 503 without `-clickhouse` |
| `GET /v1/stats/{symbol}?from=…&to=…` | trade count, volume, value and VWAP of recorded trades in `[from, to)` (see *Trade statistics* below); 503 without `-clickhouse` |
| `GET /api/v3/…` | the [spot market data API](#spot-market-data-api), with `-source` |
| `GET /ws`, `GET /ws/{stream}`, `GET /stream?streams=…` | its [WebSocket streams](#websocket-streams), with `-source` |
| the same three paths on `-sbe-addr` | its [SBE streams](#sbe-streams), with `-source` |
| `GET /ws-api/v3` | its [WebSocket API](#websocket-api) for requests, with `-source` |

**Health and feed readiness.** `/healthz` returns JSON like `{"subscribers":3,"published":120394,"dropped_subscribers":0,"last_seq":120391,"engine_ready":true,"feed_disconnects":2,"feed_reconnects":2}`, with HTTP 200 while `engine_ready` is true and 503 otherwise.

| Field | Meaning |
|---|---|
| `engine_ready` | The feed is ready: the gateway holds a current `hello` (from the engine, or from a Kafka checkpoint/log with `-kafka`) and serves snapshots. `false` before the first `hello`, after an engine disconnect or exit, and with `-kafka` while the bridge is disconnected or the gateway found a gap in the log. |
| `feed_disconnects` | Times `engine_ready` went from `true` to `false`. |
| `feed_reconnects` | Times `engine_ready` went from `false` back to `true` after the first ready. The first ready is not a reconnect, and failed connection attempts are not counted (see the logs for those). |

Both counters start at 0 when the gateway process starts and are kept only in memory: they reset on every gateway restart and are per gateway. A new engine `hello` while already ready (for example a new epoch in the Kafka log without a disconnect marker) changes neither. Reading them: `engine_ready:false` with both counters 0 means the feed has never been ready since start; `feed_disconnects` equal to `feed_reconnects` with `engine_ready:true` means every outage so far recovered; `feed_disconnects` growing between two reads means repeated outages. `-stdin` never disconnects, so its counters stay 0.

**Spot API readiness.** With `-source`, the gateway also keeps the full book, the recent trades and the bars of the last 32 days of each symbol for the [spot market data API](#spot-market-data-api). `/readyz` answers `{"ready":true}` with HTTP 200 while this state is complete and current, else 503 with an `error`, for example when the log has another source, when Kafka cannot prove the end of its log, when the data is older than `-max-data-age`, or when the gateway shuts down. The [design](docs/spot-api-architecture.md#rules-for-a-gateway) has all reasons. `/v1` and `/healthz` do not depend on it, so a load balancer for `/v1` keeps using `/healthz`.

<a id="spot-api-history"></a>**Spot API values from before the start.** With `-kafka` and `-clickhouse`, a gateway that starts gets the older trades and bars from ClickHouse. Until they have arrived, `/readyz` answers 503, but for a minute at most, so that a broken ClickHouse does not keep every gateway out of service. Klines, tickers, average prices and older trades are refused for as long as the gateway cannot prove that they are complete, for example because ClickHouse is away or lacks a trade. The live book, the recent trades and the values that its own trades cover are not affected.

Without `-kafka` or without `-clickhouse`, nothing can supply the older trades. Klines, tickers and average prices then count from the start of the gateway on, so the volume of `ticker/24hr` is too low until the gateway has run for 24 hours. They get a 503 until the symbol has traded since the start, and klines also for a range that ends before the first of these trades. The gateway keeps `1s` klines for 24 hours and the others for 32 days, and a request that goes back further gets a 503. Without `-kafka`, `aggTrades` with `startTime` or `endTime` always gets a 503.

**Upgrading a ClickHouse volume.** The schema file runs only on an empty volume. Before you start a new bridge and engine on a volume from before the trade IDs, add the new columns and tables. No row is lost, and a second run changes nothing:

```sh
docker compose up -d --wait clickhouse
cat deploy/clickhouse/upgrade-trade-ids.sql deploy/clickhouse/01-schema.sql |
  docker compose exec -T clickhouse sh -c \
    'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery'
```

`/v1` works with and without the upgrade. The spot API leaves out trades from before it, because they have no IDs. To start with an empty history instead, remove the volume `clickhouse-data`.

**REST snapshot freshness.** After engine `hello`, `/v1/snapshot/{symbol}` returns HTTP 200 with latest `depth` and `bbo` (either may be `null` before that type arrives). Event `ts` is engine generation time in nanoseconds, **not** HTTP query time or a cache expiry. An unknown symbol while ready returns 404. Before initial hello, or after a remote engine disconnect / spawned engine exit, the gateway clears stale state and returns `503 {"error":"engine unavailable"}` without old values; `Cache-Control: no-store` prevents reusing an earlier 200 response. After reconnect and a fresh hello/snapshot, it returns 200 again. Finite `-stdin` input is static event replay, not a reconnecting engine, so its cache remains available at EOF.

**History.** With `-clickhouse`, the gateway reads what `lfbridge` recorded through Kafka into ClickHouse ([schema](deploy/clickhouse/01-schema.sql)). `interval` is one of `1s 5s 15s 30s 1m 5m 15m 30m 1h 4h 1d` (default `1m`); buckets are aligned to the Unix epoch, so `1d` is a UTC day. `from`/`to` take RFC 3339 or Unix nanoseconds and select `[from, to)`; by default candles cover the last 300 intervals (at most 5000 per request) and trades the last hour (`limit` 1..10000, default 1000). A candle's `t` and a trade's `ts` are Unix nanoseconds; prices are integer ticks. Every recorded event carries the bridge's `epoch`, which changes whenever the bridge (re)connects to the engine: seq restarts or skips across epochs, and events while the bridge was disconnected are not recorded. Kafka delivery is at-least-once; queries remove duplicates by `(epoch, seq)`.

**Trade statistics.** `/v1/stats/{symbol}` totals one symbol's recorded trades with `from <= ts < to`. A trade at exactly `to` is left out, so back-to-back ranges never count a trade twice. `from` and `to` are both required (there is no default range) and take the formats above: Unix nanoseconds, or RFC 3339 with `Z` or an explicit offset (`2026-12-21T09:00:00+09:00` is the same instant as `2026-12-21T00:00:00Z`). A missing, malformed or empty range (`from >= to`) gets a 400. So does a time outside the range of a trade's `ts`, int64 Unix nanoseconds: `from` and `to` must lie within `1677-09-21T00:12:43.145224192Z` (`-9223372036854775808`) and `2262-04-11T23:47:16.854775807Z` (`9223372036854775807`), both ends included. A redelivered trade counts once, as in candles.

```jsonc
// GET /v1/stats/BTC-USD?from=2026-12-21T00:00:00Z&to=2026-12-21T01:00:00Z
{"sym":"BTC-USD","from":1797811200000000000,"to":1797814800000000000,"trades":3,"volume":400,"value":2600037700,"vwap":6500094.25}
// a range with no trades, or a symbol that never traded
{"sym":"BTC-USD","from":1797897600000000000,"to":1797901200000000000,"trades":0,"volume":0,"value":0,"vwap":null}
```

| Field | Value | Unit |
|---|---|---|
| `from`, `to` | the range, echoed | Unix nanoseconds (UTC) |
| `trades` | number of trades | count |
| `volume` | Σ `qty` | quantity units of trade events |
| `value` | Σ (`px` × `qty`) | ticks × quantity units; multiply by the tick size to get money |
| `vwap` | `value` / `volume` | ticks, approximate (the nearest float64); `null` when `volume` is 0 |

An empty range is not an error: it returns 200 with `trades`, `volume` and `value` at 0 and `vwap` `null`, never 0, which would read as a price. Symbols are not checked, as for candles and trades, so an unknown symbol looks the same.

**Exact totals, approximate VWAP.** `trades`, `volume` and `value` are exact JSON integers for any number of trades: ClickHouse sums `volume` in 128 bits and `value` in 256, and the gateway keeps both as big integers, so `volume` can pass 2^64 and `value` 2^127. `vwap` is approximate: it is the float64 nearest to `value` / `volume`. For an exact average, divide the two integers yourself.

A 64-bit float represents every integer only up to 2^53 (`9007199254740992`). If your JSON parser reads numbers as float64, the low digits of a larger `volume` or `value` can change: `9007199254740993` becomes `9007199254740992`. JavaScript's `JSON.parse` reads numbers this way, and so does Go's `encoding/json` when it decodes into `any` or `float64`. Read `volume` and `value` into a big-integer type instead. The nanosecond `from` and `to` can also pass 2^53, but they always fit in an int64.

[`examples/session-stats`](examples/session-stats/main.go) is a small Go client that decodes `volume` and `value` into `*big.Int`: `go run ./examples/session-stats 'http://localhost:8080/v1/stats/BTC-USD?from=2026-12-21T00:00:00Z&to=2026-12-21T01:00:00Z'`.

**Bounded replay contract.** Plain snapshot subscriptions remain unchanged. A replay client stores the `epoch` from the *same gateway* `/v1/cursor` and passes its last fully processed `seq` as `after`. For initial state, fetch `/v1/cursor`, subscribe to a snapshot via `/v1/stream` or `/v1/ws`, then recheck that epoch and retry from a snapshot if it changed. Replay sends missed events without a snapshot; registration and journal copying are atomic and preserve original JSON/order. `symbols`/`types` filters apply to both replay and live delivery, but changing filters cannot restore events omitted by the prior filter. SSE numeric `id` remains the sequence; `Last-Event-ID` takes precedence over the initial `after` query on automatic EventSource reconnection.

The journal is per-gateway **volatile memory**, bounded by `-journal-events` (8192 default) and `-journal-mb` (16 MiB default); zero disables retention. Replay also fails if its queued events exceed `-queue`. Expired/future cursors, different epochs after engine/feed/gateway restart, feed sequence gaps and queue overflow yield JSON **409** with snapshot-recovery guidance; malformed input yields **400**. Without `-kafka`, reconnect to the same gateway.

**Resume from the Kafka event log (`-kafka`).** A gateway started with `-kafka` reads the log `lfbridge` writes instead of an engine, and takes the epoch from the log, so every such gateway agrees on cursors: a client can resume on another gateway, or on the same one after it restarts, for as long as Kafka retains the events (7 days in compose). A cursor older than the in-memory journal is located in the log (binary search over `(epoch, seq)`), streamed from there, then handed over to live delivery without a gap or duplicate; at most 32 such replays run per gateway at once (**503** beyond that, or while Kafka is unreachable). A cursor up to 2 s ahead of this gateway (including one from an epoch it has not read yet) waits for it to catch up, then gets **503** if it still has not. Nothing is ever skipped silently: if retention removes events a replay still needs, or the log skips a seq, the stream ends; a gateway that finds a gap in the log (or whose checkpoint no longer continues it) drops its state and stays unready until the next `hello` or a newer checkpoint. In this mode, streams opened while the gateway is unready wait for its state before receiving the snapshot. Events from the log carry an extra `"epoch"` field. The epoch changes whenever the bridge reconnects to the engine (engine or bridge restart); events while the bridge was down are lost and old-epoch cursors get **409**, as before. While the bridge is disconnected, gateways report the engine as unavailable. On start, a gateway restores the latest checkpoint the bridge writes every 10 s (`md.checkpoints`, compacted) and reads the log from there. If the checkpoint names another topic ID, for example because the events topic was created again, the gateway reads the log from its beginning instead. The epoch format changed to sortable timestamps in this release: run `docker compose down -v` once to drop an older log. A fresh snapshot after 409 restores current book state, **not** missed trades/orders. A `hello` on a replay connection means the epoch is gone: close the connection yourself (an `EventSource` would otherwise reconnect with the old epoch, get 409 and stop), reset state, and start over from `/v1/cursor` and a snapshot. Slow consumers remain subject to queue/write disconnection.

## Spot market data API

A gateway with `-source` answers part of the REST market data API that [Binance documents](https://github.com/binance/binance-spot-api-docs/blob/master/rest-api.md), with the same paths, parameters, field names and error codes. The data is that of liquiflow's simulated engine and never comes from Binance. There are no orders and no accounts, and no API key is needed.

```sh
bin/liquiflow -engine engine/build/liquiflow-engine -source any   # a local trial
curl 'localhost:8080/api/v3/depth?symbol=BTCUSDT&limit=5'
curl -g 'localhost:8080/api/v3/ticker/price?symbols=["BTCUSDT","ETHUSDT"]'
```

| Path under `/api/v3/` | Parameters | Weight |
|---|---|---|
| `ping`, `time` | none | 1 |
| `exchangeInfo` | `symbol` or `symbols`, or `permissions` and `symbolStatus`; `showPermissionSets` | 20 |
| `depth` | `symbol`, `limit` (100, at most 7500), `symbolStatus` | 5 up to 100 levels, 25 up to 500, 50 up to 1000, 250 up to 5000, else 500 |
| `trades` | `symbol`, `limit` (500, at most 1000) | 25 |
| `historicalTrades` | `symbol`, `limit` (500, at most 1000), `fromId` | 25 |
| `aggTrades` | `symbol`, `limit` (500, at most 1000), and `fromId`, or `startTime`, `endTime` or both | 4 |
| `klines`, `uiKlines` | `symbol`, `interval` (`1s` to `1M`), `startTime`, `endTime`, `timeZone` (`0`), `limit` (500, at most 1000) | 2 |
| `avgPrice` | `symbol` | 2 |
| `ticker/24hr` | `symbol` or `symbols`, `type` (`FULL` or `MINI`), `symbolStatus` | 2 up to 20 symbols, 40 up to 100, 80 for all |
| `ticker/tradingDay` | `symbol` or `symbols`, one of them required, `timeZone` (`0`), `type`, `symbolStatus` | 4 for each symbol, at most 200 |
| `ticker` | `symbol` or `symbols`, one of them required, `windowSize` (`1d`; `1m` to `59m`, `1h` to `23h`, `1d` to `7d`), `type`, `symbolStatus` | 4 for each symbol, at most 200 |
| `ticker/price`, `ticker/bookTicker` | `symbol` or `symbols`, `symbolStatus` | 2 with `symbol`, else 4 |

- **Symbols** are `BTCUSDT`, `ETHUSDT` and `SOLUSDT`. `/v1` keeps `BTC-USD`, `ETH-USD` and `SOL-USD`.
- **Times** in replies are in milliseconds, or in microseconds with the header `X-MBX-TIME-UNIT: MICROSECOND`. `startTime` and `endTime` can be in either unit. Both are included in the range.
- **Pages.** To read all trades, send `fromId=0`, then the last ID plus 1, until the list is empty. This works for `historicalTrades` with `id` and for `aggTrades` with `a`. IDs can have gaps, but no trade is skipped. A gateway without `-kafka` and `-clickhouse` answers 503 to `fromId=0`. There, begin with the first ID that `trades` shows.
- **Time zones** with a plus sign need `%2B` in a URL: `timeZone=%2B08:00`, or `timeZone=8`.
- **Errors** have the body `{"code":…,"msg":"…"}`. Look at `code`, because the text can change.
- **Limits.** A client IP may use a weight of 6,000 per minute (`-rest-weight-limit`). Each reply shows the used weight in `X-MBX-USED-WEIGHT-1M`. Above the limit, requests get 429 until the seconds in `Retry-After` have passed. Behind a load balancer, set `-trusted-proxies`. Otherwise all clients count as one.
- **503 with code -1001** means that the gateway cannot prove that its data is complete and current. Repeat the request. A gateway that has started gets the older trades [from ClickHouse](#spot-api-history). Without them, `trades`, and `historicalTrades` and `aggTrades` without `fromId`, also get a 503 while the gateway has received fewer trades since its start than `limit` asks for, and `ticker/price` until each requested symbol has traded.

The [design](docs/spot-api-architecture.md#rest) lists what is planned and how liquiflow decides the points that the documentation leaves open.

### WebSocket API

`/ws-api/v3` answers the same requests over a WebSocket connection, as the documentation of the [WebSocket API](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-api.md) describes. Each method has the parameters, the weight and the result of its REST path. `ticker.tradingDay`, and `ticker` with `symbolStatus`, also answer without `symbol` and `symbols`. The request is then about all symbols and costs 4 for each.

```sh
echo '{"id":1,"method":"ticker.price","params":{"symbol":"BTCUSDT"}}' | websocat -n1 ws://localhost:8080/ws-api/v3
```

| Method | REST path |
|---|---|
| `ping`, `time`, `exchangeInfo`, `depth`, `klines`, `uiKlines`, `avgPrice`, `ticker` | the same name |
| `trades.recent`, `trades.historical`, `trades.aggregate` | `trades`, `historicalTrades`, `aggTrades` |
| `ticker.24hr`, `ticker.tradingDay`, `ticker.price`, `ticker.book` | `ticker/24hr`, `ticker/tradingDay`, `ticker/price`, `ticker/bookTicker` |

- **Other methods**, such as those for orders, accounts, sessions and user data, get status 400 with code -1020.
- **Limits.** REST and the WebSocket API share the weight of a client IP. A new connection costs 2. Above the limit, a request gets status 429, and `error.data.retryAfter` says when to try again. `-ws-max-messages` does not apply.
- **URL parameters** are `timeUnit`, `returnRateLimits`, and those for SBE below.
- **Close code 1012** has the same meaning as for the streams. The client connects again and repeats the requests that have no reply.

### SBE for REST and the WebSocket API

Both APIs also answer in Simple Binary Encoding with [schema 3:5](https://github.com/binance/binance-spot-api-docs/blob/master/sbe/schemas/spot_3_5.xml) and no other version. The [SBE FAQ](https://github.com/binance/binance-spot-api-docs/blob/master/faqs/sbe_faq.md) has the rules.

```sh
curl -H 'Accept: application/sbe' -H 'X-MBX-SBE: 3:5' 'localhost:8080/api/v3/depth?symbol=BTCUSDT' -o depth.sbe
```

The address for the WebSocket API is `ws://localhost:8080/ws-api/v3?responseFormat=sbe&sbeSchemaId=3&sbeSchemaVersion=5`. Requests stay JSON in text frames, and all replies are binary frames.

- **Values** are those of the JSON answers. Prices and quantities have the exponent -8, and times are always in microseconds.
- **Errors.** With a wrong `X-MBX-SBE` header, a client gets the answer in JSON if its `Accept` header also has `application/json`, else HTTP 400 in SBE. A type with `q=0` counts as missing. A wrong parameter in the WebSocket address gets HTTP 400 in JSON.

### WebSocket streams

The gateway also serves a part of the documented [WebSocket streams](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md).

```sh
websocat 'ws://localhost:8080/ws/btcusdt@trade'
websocat 'ws://localhost:8080/stream?streams=btcusdt@depth@100ms/ethusdt@bookTicker&timeUnit=MICROSECOND'
```

| Stream | Sent |
|---|---|
| `<symbol>@trade`, `<symbol>@aggTrade` | for each trade, and for all trades of one taker order at one price |
| `<symbol>@bookTicker` | when the best bid or ask changes |
| `<symbol>@depth`, `<symbol>@depth@100ms` | the changes of the book, once per second or every 100 ms, if there are any |
| `<symbol>@depth5`, `@depth10`, `@depth20`, each also with `@100ms` | the best levels, once per second or every 100 ms |
| `<symbol>@kline_<interval>`, also with `@+08:00` at the end | the present bar, every second for `1s` and every 2 seconds for `1m` to `1M`. When a bar has ended, one message with `x` = true takes its place |
| `<symbol>@miniTicker`, `<symbol>@ticker` | the statistics of the last 24 hours, once per second |
| `<symbol>@ticker_1h`, `@ticker_4h`, `@ticker_1d` | the statistics of a rolling window, once per second |
| `<symbol>@avgPrice` | the average price of the last 5 minutes, once per second |
| `!miniTicker@arr`, `!ticker_1h@arr`, `!ticker_4h@arr`, `!ticker_1d@arr` | the same tickers of all symbols whose numbers have changed, once per second, if there are any |

`SUBSCRIBE`, `UNSUBSCRIBE`, `LIST_SUBSCRIPTIONS`, `SET_PROPERTY` and `GET_PROPERTY` work as documented there. The following points are not in that documentation:

- **A stream that does not exist** is an error. The gateway answers `SUBSCRIBE` with `{"code":2,"msg":"Invalid request: unknown stream …","id":…}` and adds none of the streams of the request. In a URL, it answers with HTTP 400.
- **Close code 1012** means that the gateway cannot prove any more that its data is current, for example after a restart of the engine with `-connect`. New connections get HTTP 503 until it can. The [design](docs/spot-api-architecture.md#7-several-gateways) lists all close codes.
- **A new connection or a new subscription** to a depth stream needs a new snapshot of the book.
- **The streams in a URL** can start a moment after the connection is open. A `SUBSCRIBE` has taken effect when its reply arrives.
- **Klines, tickers and average prices** need the trades of their whole window. While a gateway [gets the older trades](#spot-api-history), these streams send nothing. Afterwards, a kline stream first sends the bars that have ended meanwhile. Without `-kafka` or `-clickhouse`, the values count from the start of the gateway on, and nothing is sent before the first trade of the symbol.

[`examples/local-book`](examples/local-book/main.go) keeps a local order book from `GET /api/v3/depth` and the depth stream by the documented procedure: `go run ./examples/local-book -symbol BTCUSDT`.

### SBE streams

With `-sbe-addr`, the gateway serves the documented [SBE market data streams](https://github.com/binance/binance-spot-api-docs/blob/master/sbe-market-data-streams.md) on an address of their own, because they have the same paths as the JSON streams. The compose file publishes them on `127.0.0.1:8090`.

```sh
bin/liquiflow -engine engine/build/liquiflow-engine -source any -sbe-addr :8090
go run ./examples/sbe-decoder -url ws://localhost:8090 -streams btcusdt@trade/btcusdt@depth
```

| Stream | Sent | Message |
|---|---|---|
| `<symbol>@trade` | for the trades of an order | `TradesStreamEvent` |
| `<symbol>@bestBidAsk` | when the best bid or ask changes. A client that is behind gets only the newest prices. | `BestBidAskStreamEvent` |
| `<symbol>@depth` | the changes of the book every 10 ms, if there are any | `DepthDiffStreamEvent` |
| `<symbol>@depth20` | the best 20 levels every 50 ms, also without a change | `DepthSnapshotStreamEvent` |

- **Market data** comes in binary frames with [schema 1:0](https://github.com/binance/binance-spot-api-docs/blob/master/sbe/schemas/stream_1_0.xml). Times are in microseconds. All IDs, times, prices and quantities are those of the JSON streams.
- **Requests and replies**, such as `SUBSCRIBE`, and the `serverShutdown` event are JSON in text frames. The `-ws` limits count the connections of both addresses together.
- **No API key** is needed. An `X-MBX-APIKEY` header is ignored.
- **The `eventTime` of `@depth20`** is the time of the engine's newest event. In a quiet market, two messages can have the same one.

[`examples/sbe-decoder`](examples/sbe-decoder/main.go) prints the events. Its [`decode.go`](examples/sbe-decoder/decode.go) shows how to read them without generated code. To check the frames of a running gateway against the official schema, record some and give the file to the conformance script. The script downloads the schema files:

```sh
go run ./examples/sbe-decoder -for 10s -record frames.jsonl
scripts/sbe_conformance.sh frames.jsonl
```

## Configuration

| Engine (`liquiflow-engine`) | Default | |
|---|---|---|
| `--listen ADDR` | stdout | `host:port` or `unix:/path` |
| `--auth-token-file PATH` | — | required with a TCP `--listen`; tokens clients must present ([authentication](#engine-port-authentication)) |
| `--allow-external-bind` | off | permit a non-loopback TCP bind (traffic is not encrypted) |
| `--symbols LIST` | 3 demo symbols | `SYMBOL:START_TICKS,…` |
| `--rate N` | 200 | order actions/s; `0` = unthrottled |
| `--max-backlog-mb N` | 64 | per-consumer backlog limit before disconnect |
| `--id-file PATH` | — | keep the highest usable ID in this file ([IDs](#ids-that-survive-a-restart)) |
| `--id-file-create kafka\|connect` | — | create the ID file for this use, print its source and exit; a valid file is not changed |
| `--id-base N` | — | start the IDs above N if the clock and the ID file are lower |
| `--time-base NS` | — | start event time at this Unix time in nanoseconds if the clock is behind it |

| Gateway (`liquiflow`) | Default | |
|---|---|---|
| `-connect ADDR` | — | engine address (reconnects automatically) |
| `-engine-token-file PATH` | — | token for a TCP `-connect` (re-read on every reconnect) |
| `-addr` | `:8080` | HTTP listen address |
| `-sbe-addr ADDR` | — (off) | listen address of the [SBE streams](#sbe-streams), e.g. `:8090`; needs `-source` |
| `-queue` | 8192 | per-client queue length before disconnect |
| `-clickhouse URL` | — | ClickHouse HTTP URL for history, and with `-kafka` and `-source` for the older trades of the spot API; password from `$LIQUIFLOW_CLICKHOUSE_PASSWORD` |
| `-clickhouse-user` | `default` | ClickHouse user |
| `-kafka LIST` | — | read the `lfbridge` event log from these brokers instead of an engine; serve old replay cursors from it |
| `-kafka-topic`, `-kafka-checkpoint-topic` | `md.events`, `md.checkpoints` | event log and checkpoint topics |
| `-source S` | — (off) | serve the [spot market data API](#spot-market-data-api), only from this source: the one that `--id-file-create` has printed. `any` accepts every engine and log, for local trials |
| `-max-data-age D` | `5s` | the spot API answers 503 when its data is older than this; `0` for no limit |
| `-rest-weight-limit N` | 6000 | request weight that a client IP may use per minute in REST and the [WebSocket API](#websocket-api) together; `0` for no limit |
| `-trusted-proxies LIST` | — | networks of the load balancers whose `X-Forwarded-For` header is believed, e.g. `10.0.0.0/8,fd00::/8` |
| `-ws-max-streams`, `-ws-max-messages` | 1024, 5 | spot API: streams per connection, and messages per second that a client may send to a stream connection (ping and pong count). `0` turns a limit off, here and below |
| `-ws-max-connections`, `-ws-accept-rate` | 11000, 2000 | spot API: open connections, and new ones per second, for all clients together |
| `-ws-connect-limit` | 300 | spot API: new connections per client IP in 5 minutes |
| `-ws-max-lifetime`, `-ws-ping-interval`, `-ws-pong-timeout` | `24h`, `20s`, `60s` | spot API: longest life of a connection, time between two pings, and time to answer one |
| `-ws-max-queue-age` | `5s` | spot API: a connection that has not taken a message for this time is closed with code 1013 |
| `-ws-flush-interval` | `20ms` | spot API: shortest time between two writes to one connection. Messages in between share a write |
| `-request-memory MB` | 256 | MiB for long requests and for replies of all clients of the spot API together |
| `GOMEMLIMIT` (environment variable) | `2304MiB` with `-source` | soft memory limit of the Go runtime. The default is that of the [calculation for 10,000 clients](docs/capacity-10k.md) |
| `-drain D` | `30s` | after SIGTERM, wait 5 s, tell the clients of the spot API and close their WebSocket connections evenly over this time. `0` closes them at once |

| Bridge (`lfbridge`) | Default | |
|---|---|---|
| `-connect ADDR` | — | engine address |
| `-engine-token-file PATH` | — | token for a TCP `-connect` (re-read on every reconnect) |
| `-brokers LIST` | `127.0.0.1:9092` | Kafka seed brokers |
| `-topic` | `md.events` | Kafka topic (created with one partition) |
| `-checkpoint-topic` | `md.checkpoints` | compacted topic for gateway checkpoints |
| `-checkpoint-interval` | 10s | how often to write a checkpoint |
| `-metrics-addr ADDR` | — (off) | serve `GET /metrics` on this address, e.g. `:9464` ([metrics](#metrics)) |

### Metrics

`GET /metrics` on the gateway (its `-addr`) and on `lfbridge` (only with `-metrics-addr`) returns Prometheus text format 0.0.4. Labels have a fixed set of values, so each process exports a fixed number of series. Values are read when scraped and live only in memory: they reset when the process restarts. `/healthz` is unchanged.

| Metric | Process | Type | Unit | Meaning |
|---|---|---|---|---|
| `liquiflow_subscribers` | gateway | gauge | subscribers | SSE and WebSocket streams registered with the gateway's hub for live events. It reads the same counter as `/healthz` `subscribers`, so it falls when a client disconnects or a slow consumer is dropped. |
| `liquiflow_dropped_subscribers_total` | gateway | counter | subscribers | SSE and WebSocket streams the gateway ended because their queue (`-queue`) was full. A client that disconnects is not counted. It reads the same counter as `/healthz` `dropped_subscribers`. |
| `liquiflow_archive_replay_slots_in_use` | gateway | gauge | slots | Replays served from the Kafka event log that are open, plus in-progress lookups that decide 503 vs 409 for a cursor this gateway has not reached. A slot is taken before the log is opened and returned when the replay hands over to live delivery, ends, or the open fails. |
| `liquiflow_archive_replay_slots_available` | gateway | gauge | slots | Free slots. `in_use + available` is always 32, the per-gateway limit. Both come from one read, so a scrape never shows another sum. |
| `liquiflow_archive_replay_slot_rejections_total` | gateway | counter | requests | Replays answered **503** because all 32 slots were in use. |
| `liquiflow_kafka_consumer_lag_records` | gateway, `-kafka` only | gauge | records | Events-partition high watermark minus the next offset the gateway will read, both from the latest fetch; never negative. Absent until the first fetch reports a watermark. It counts records whether or not the gateway is synced; while the log is idle it keeps the last value (0 once caught up). |
| `liquiflow_market_ready` | gateway, `-source` only | gauge | 0 or 1 | 1 while the state for the spot API is proven, complete and fresh, as in `/readyz`. |
| `liquiflow_market_data_age_milliseconds` | gateway, `-source` only | gauge | milliseconds | How old that state can be. With `-kafka`, it is measured once per second against the end of the log. Absent until the state has been current once. |
| `liquiflow_market_last_update_id` | gateway, `-source` only | gauge | ID | `u` of the full book. The label `symbol` is the name of the spot API, for example `BTCUSDT`. |
| `liquiflow_ws_connections` | gateway | gauge | connections | Open WebSocket connections of the spot API. The clients of `/v1/ws` are not included. |
| `liquiflow_ws_blocked_connections` | gateway | gauge | connections | Connections whose current write has waited for the client for more than 20 ms (the flush interval). |
| `liquiflow_ws_streams` | gateway | gauge | streams | Streams with at least one subscriber. |
| `liquiflow_ws_subscriptions` | gateway | gauge | subscriptions | Subscriptions of all connections together. |
| `liquiflow_ws_sent_messages_total` | gateway | counter | messages | Messages that the kernel has accepted, including replies, pings and pongs. |
| `liquiflow_ws_sent_bytes_total` | gateway | counter | bytes | Bytes that the kernel has accepted, including WebSocket headers. |
| `liquiflow_ws_replaced_messages_total` | gateway | counter | messages | Messages of latest-value streams that a newer one replaced because the client was behind. |
| `liquiflow_ws_slow_disconnects_total` | gateway | counter | connections | Connections closed with code 1013. The label `reason` is `queue_full` (1,024 messages were waiting) or `queue_age` (a message waited for 5 seconds). |
| `liquiflow_ws_send_delay_seconds` | gateway | histogram | seconds | Time from the publication of a message until the kernel has accepted it. All messages of one write count with the time of the oldest. |
| `lfbridge_kafka_produce_pending_records` | `lfbridge` | gauge | records | Engine events handed to the Kafka producer that Kafka has neither acknowledged nor failed (checkpoint records excluded). It rises while Kafka is slow; the producer buffer limit caps it, after which the engine connection backs up. If Kafka is unreachable, the bridge gives these events up when the connection ends, or after 10 to 20 s without an answer, and the value falls to 0. Watch `lfbridge_recording` for an outage. |
| `lfbridge_recording` | `lfbridge` | gauge | 0 or 1 | 1 while an accepted engine is connected and Kafka gives complete answers. 0 means that no event reaches the log: there is no engine, the engine was refused, or Kafka does not answer. |
| `lfbridge_checkpoints_too_large_total` | `lfbridge` | counter | checkpoints | Checkpoints that Kafka did not store because they exceed `max.message.bytes` of the checkpoint topic. Raise that setting before Kafka deletes the events after the last stored checkpoint. |

Lag is counted in records, not seconds: record timestamps are producer time, so an idle market would look like growing lag.

### Feed state logs

The gateway (and `lfbridge`, which uses the same engine client) logs every feed state transition as one record with message `feed <state>`. Logs go to stderr in `key=value` form (`-log-level` sets the threshold), so `grep 'state=retrying'` or `grep 'err_kind=refused'` finds them. Example of an engine restart under `-connect`:

```
level=WARN msg="feed disconnected" feed=tcp state=disconnected addr=127.0.0.1:9100 attempt=0 was_ready=true err_kind=eof err="read: engine closed the connection"
level=WARN msg="feed retrying" feed=tcp state=retrying addr=127.0.0.1:9100 attempt=1 backoff=250ms err_kind=eof err="read: engine closed the connection"
level=WARN msg="feed retrying" feed=tcp state=retrying addr=127.0.0.1:9100 attempt=2 backoff=500ms err_kind=refused err="dial tcp 127.0.0.1:9100: connect: connection refused"
level=INFO msg="feed connected" feed=tcp state=connected addr=127.0.0.1:9100 attempt=2
level=INFO msg="feed ready" feed=tcp state=ready addr=127.0.0.1:9100 attempt=2 seq=1
```

| Field | Meaning |
|---|---|
| `feed` | connection mode: `tcp` / `unix` (`-connect`), `process` (spawned engine), `kafka` (`-kafka`). `-stdin` has no reconnect and logs no states |
| `state` | `connected`: the engine accepted the connection (sent its first line; over TCP, after `AUTH`), not serving yet. `ready`: state complete, `/healthz` turns 200 (engine `hello`, or a Kafka `hello` / checkpoint). `disconnected`: an accepted engine connection or the process ended. `unready` (Kafka only): cached state dropped while the log is still being read. `retrying`: waiting `backoff` before the next attempt |
| `attempt` | `tcp`/`unix`/`process`: retries since the feed was last `ready` (0 on a first connect). A feed that connects but never sends `hello` keeps counting up. `kafka`: consecutive failed tries of the same step (startup reads, fetches, checkpoint reads while unready) |
| `err_kind` | why the feed left or could not reach `ready`. Engine feeds: `auth` (engine refused the token; ERROR level), `eof` (engine closed, including before its first line), `refused`, `reset`, `timeout`, `dns`, `not_found` (missing Unix socket, engine binary or token file), `permission`, `exit` (engine process exited), `line_too_long`, `other`. Kafka: `no_checkpoint`, `disconnect_marker` (bridge lost the engine; normal, INFO), `seq_gap`, `offset_gap`, `epoch_changed`, `snapshot_seq`, `malformed`, or an engine-feed kind for broker errors |
| `err` | the error text. It never quotes event content: a malformed event or checkpoint is described by its decode error or size (`event without type (58 bytes)`). `reason` (Kafka): the same cause in words |
| `backoff` | delay before the next attempt (`retrying`). Kafka fetch retries have none: the Kafka client paces them |
| `was_ready` | on `disconnected`: whether that connection had reached `ready` |
| `addr`, `path`, `args`, `pid`, `topic` | which endpoint: engine address, engine binary, its arguments and PID, or Kafka topic |
| `seq`, `epoch`, `offset`, `source` | on `ready`: the `hello` seq (and Kafka epoch/offset; `source` is `hello` or `checkpoint`). On Kafka `unready`: the offset where sync was lost |

Credentials never appear in these records: the userinfo of an address (`user:pw@host:port`) is logged as `REDACTED@host:port`, in `addr` and in `err`, and in engine `args` the value of any flag whose name contains `pass`, `secret`, `token`, `credential`, `api-key` or `auth` is replaced with `REDACTED`. Feed connections carry no credentials today; this keeps future ones out of the logs.

## Roadmap

### Status

| Area | Today | Target |
|---|---|---|
| Data sources | Simulated order flow into a matching engine (demo symbols) | Real-time KRX, Nextrade, US and other markets through pluggable adapters; equities, derivatives, indices, FX |
| Data types | Orders, trades, BBO, top-10 depth | Full depth and order-by-order, auctions, market status, reference, corporate and derived data |
| Delivery | JSON over WebSocket / SSE with validated symbol and type filters; REST snapshot, candles, trades and trade statistics (volume, value, VWAP) | Binary encodings, conflation tiers, delayed feeds, gRPC / FIX, alerts, bulk files, client SDKs |
| Storage | Latest snapshot in memory and a bounded, volatile per-gateway replay journal (`/v1/cursor`, `/v1/replay`); engine events recorded to Kafka, with trades, BBO and depth loaded into ClickHouse (`/v1/candles`, `/v1/trades`, `/v1/stats`) | Order-by-order and reference data, precomputed candles, retention tiers, point-in-time datasets |
| Recovery | Fresh snapshot on reconnect; with `-kafka`, cursor resume on any gateway and across gateway restarts within Kafka retention (not across engine or bridge restarts) | Resume across bridge restarts with redundant bridges; gap fill from the data provider |
| Caching | Per-gateway snapshot cache | Shared cache for snapshots, candles and reference data |
| Users | Anonymous, single region | Auth, entitlements, plans, rate limits, metering, many concurrent connections across regions |
| Operations | Logs, `/healthz` (feed readiness, disconnect/reconnect counters), `lfbench` throughput / latency / concurrent-subscriber probes, slow-consumer isolation check | Metrics, tracing, alerting, SLOs, data-quality monitoring, status page |

### Target architecture

```
 sources                core                     storage / cache          services                 edge                    clients
┌──────────────┐   ┌──────────────────┐     ┌────────────────────┐   ┌──────────────────┐   ┌───────────────────┐
│ KRX / NXT    │─┐ │ normalizer       │     │ event log          │   │ candles, VWAP    │   │ gateway × N       │──► Web terminal / mobile
│ US / global  │─┼►│  instrument map  │──┬─►│ (Kafka)            │──►│ indicators       │──►│  auth, entitle.   │──► Trading / risk systems
│ vendor APIs  │─┤ │  sequencing, ts  │  │  │ ClickHouse         │   │ rankings, screens│   │  JSON / binary    │──► SDKs, Excel, notebooks
│ news / DART  │─┤ │  book building   │  ├─►│ PostgreSQL (ref)   │   │ alerts, webhooks │   │  conflation, delay│──► FIX / gRPC
│ engine (sim) │─┘ │  quality checks  │  │  │ Redis (hot cache)  │   └──────────────────┘   └───────────────────┘
└──────────────┘   └──────────────────┘  └─►│ object store (S3)  │──► history API, bulk files, replay
                                            └────────────────────┘
```

### Feature catalog

Each item is tagged with the phase that delivers it (see [phases](#phases)).

**Market coverage**
- Korea: KOSPI, KOSDAQ and KONEX equities, ETFs / ETNs, ELWs; KRX and Nextrade (NXT) quotes side by side with a consolidated best bid and offer. `P4`
- Korean derivatives: KOSPI 200 futures and options, single-stock futures and options. `P4`
- US: consolidated (SIP) and exchange direct feeds or a vendor API, plus OPRA options. `P4`
- Other equity markets (Japan, Hong Kong, Europe) as further adapters. `P6`
- Indices (domestic, sector and global), ETF iNAV, FX rates, commodities and crypto. `P4`–`P6`

**Market microstructure**
- L1 quotes, full depth (L2) and order-by-order (L3) where the venue publishes it; selectable depth per subscription. `P2`
- Time and sales with trade conditions: regular, block, odd-lot, after-hours, cancels and corrections. `P4`
- Auctions: indicative price and volume during opening and closing auctions, US imbalance messages. `P4`
- Market status: session phases, trading halts, volatility interruptions (VI), circuit breakers, sidecars, daily price limits, short-sale restrictions, investment warning designations. `P4`
- Extended hours: KRX pre-market and after-hours sessions, NXT pre- and after-market, US pre- and post-market. `P4`

**Korean market data**
- Trading by investor type (individual, foreign, institutional), foreign ownership and limits. `P4`
- Program trading, short-selling volume and balances, securities lending, margin balances. `P4`
- Disclosures (DART) linked to instruments, with real-time push. `P5`

**Derived data and analytics**
- Candles from tick to month, adjusted and unadjusted for corporate actions. `P1`
- Session statistics: VWAP, TWAP, cumulative volume and value, turnover, change from previous close, 52-week high and low. `P1`
- Server-side indicators (moving averages, RSI, MACD, Bollinger bands) streamed with the candles. `P5`
- Rankings and screeners: top gainers and losers, volume and value leaders, new highs, unusual volume, plus user-defined condition searches with streaming results. `P5`
- Market breadth, sector and theme heatmaps, fund flows by sector. `P5`
- Order book analytics: spread, imbalance, depth-weighted mid price. `P5`
- Options analytics: greeks, implied volatility surfaces, put/call ratios. `P5`

**Reference and fundamental data**
- Instrument master: one ID across ISIN, KRX short codes, local tickers, FIGI and MIC; listings, delistings, ticker changes and mergers over time. `P4`
- Market rules: tick size tables, lot sizes, price limits, trading calendars, holidays and time zones per market. `P4`
- Corporate actions: splits, dividends, rights issues, spin-offs, with adjustment factors. `P4`
- Fundamentals: financial statements, valuation ratios, consensus estimates (licensed vendor). `P5`
- News from licensed providers and filings (DART, SEC EDGAR), tagged by instrument. `P5`

**Delivery and access**
- Streaming over WebSocket, SSE and gRPC; JSON, Protobuf and SBE encodings; compression and batching. `P2`
- FIX / FAST market data sessions for institutional clients. `P6`
- Wildcard subscriptions by market, sector or index constituents. `P2`
- Conflation tiers: tick-by-tick, throttled (for example 250 ms) for UIs, delayed (15 or 20 minutes) for free use, end of day. `P2`
- Alerts and webhooks: price crosses, percentage moves, volume spikes, VI triggers, new disclosures; mobile push. `P5`
- Server-side watchlists and portfolios synced across devices. `P5`
- History API (REST) for candles, trades, quotes and snapshots at a point in time. `P1`
- Bulk downloads (CSV, Parquet) to object storage. `P6`
- Historical replay through the live API, at original or accelerated speed. `P6`
- Client SDKs (TypeScript, Python, Go, Java), spreadsheet add-ins and notebook (pandas) integration. `P2`, `P6`

**Applications**
- Web terminal: interactive charts, order book ladder, depth chart, time and sales, watchlists, multi-panel layouts. `P5`
- Developer portal: API keys, documentation, usage dashboards, and a sandbox driven by today's simulated engine. `P3`

**Research and backtesting**
- Point-in-time, survivorship-bias-free datasets, including delisted instruments. `P6`
- Tick-level history with order book reconstruction for any timestamp. `P6`
- Backtests replayed through the same API that serves live data. `P6`

**Data quality**
- Validation: price spikes, crossed or locked books, stale symbols, sequence gaps, out-of-order timestamps. `P7`
- Reconciliation against a second source and against official closing prices. `P7`
- Corrections and late trades propagated to streams, history and candles. `P4`
- Redundant feed lines with arbitration, provider gap fill and automatic failover. `P4`

**Commercial and compliance**
- Authentication: API keys for servers, OAuth / JWT for end users. `P3`
- Entitlements per exchange, data type (trades, L1, L2), delay and use (display or non-display); professional and non-professional subscriber classification. `P3`
- Plans (free delayed, retail real-time, professional, enterprise), connection and message limits, usage metering and billing. `P3`
- Exchange usage reporting and audit logs. `P3`
- Multi-tenant, white-label delivery for brokers and fintech apps. `P6`

### Phases

| Phase | Focus | Done when |
|---|---|---|
| P1: Persistence and history | Durable event log (Kafka), time-series store (ClickHouse), PostgreSQL reference store, shared Redis cache, candles and session statistics, history API | A client can resume from any gateway after a restart, and charts load from stored candles |
| P2: Delivery | Binary encodings, compression, conflation and delay tiers, depth selection, wildcard subscriptions, first SDKs | Web, mobile and server clients each get a suitable rate and encoding from one stream |
| P3: Users and commercial | Auth, entitlements, plans, rate limits, metering, developer portal and sandbox | External developers can sign up, get a key and use the sandbox under a plan |
| P4: Real market data | KRX, NXT and US adapters, instrument master, market rules, corporate actions, auctions, market status, Korean investor and short-selling data, feed redundancy | Licensed real-time data flows end to end for Korean and US equities |
| P5: Analytics and applications | Indicators, rankings and screeners, options analytics, alerts and webhooks, news and disclosures, web terminal | The web terminal covers daily retail trading use without another data source |
| P6: Enterprise and research | FIX / gRPC sessions, bulk files, historical replay, point-in-time datasets, more markets, white-label | Institutions and quant teams can backtest and integrate without custom work |
| P7: Production operations | Prometheus metrics, OpenTelemetry tracing, alerting and SLOs, data-quality monitoring, status page, Kubernetes with rolling upgrades and multi-region failover, TLS everywhere, tenant isolation; ongoing engine and gateway performance work | Published SLOs are met and data-quality incidents are detected before customers report them |

P7 work starts alongside P1 and runs throughout; the phase marks when it is complete.

## Development

```
engine/            C++ engine: books, simulator, encoding, socket publisher
cmd/liquiflow/     gateway
cmd/lfbench/       throughput/latency probe for the event stream
cmd/lfbridge/      engine events -> Kafka event log, checkpoints
cmd/lfcapacity/    calculation for 10,000 clients on one gateway
internal/          feed (ingest, reconnect), hub (/v1 fan-out), server (HTTP),
                   market (books and trades for the spot API), stats (its
                   klines, tickers and older trades), spot (its REST paths and
                   streams), fanout (its WebSocket connections), budget,
                   bridge (Kafka producer), kafkalog (log reader, checkpoints,
                   archive replay), history (ClickHouse queries)
deploy/clickhouse/ history schema (Kafka table engine -> ReplacingMergeTree)
scripts/history_test.sh  history tests with a real Kafka and ClickHouse (Docker)
scripts/capacity_inputs.sh  measures the inputs of lfcapacity
third_party/       liquibook (submodule)
```

```sh
make test     # go vet, go test -race, engine sanity check, viewer test (needs Node.js 20+)
make bench    # pipeline throughput/latency
make isolation-test # Unix-socket slow-consumer isolation (engine + lfbench)
```

`make bench` runs the engine TCP/Unix and gateway WebSocket probes locally (`DURATION=10s make bench`). Each `lfbench` report starts with its run conditions: transport, the engine's configured `-rate` (a label you supply; `unknown` if omitted), connection count, duration and warmup. Latency is engine `ts` to client receipt, so compare it only on one host or with synchronized clocks.

`lfbench -ws` also takes the market streams of the spot API, in JSON (`ws://127.0.0.1:8080/ws/btcusdt@trade`, `/stream?streams=...`) and in SBE (the same paths on `-sbe-addr`). For these, latency is the event time of a message to client receipt, and the report counts missing updates of the depth streams.

`go run ./cmd/lfcapacity` calculates whether one gateway can serve 10,000 clients of the spot API. It is a calculation from short measurements, and nobody has run this many clients. [docs/capacity-10k.md](docs/capacity-10k.md) has the inputs, the limits, the settings of the operating system and the commands for a test with real clients.

To measure the Go heap that an idle `/v1/ws` connection costs and estimate a connection budget, see [docs/idle-connection-heap.md](docs/idle-connection-heap.md).

The design of the spot market data API (REST, WebSocket and SBE) is in [docs/spot-api-architecture.md](docs/spot-api-architecture.md). Only the paths and streams in [Spot market data API](#spot-market-data-api) exist so far.

`make isolation-test` launches a real engine on a private Unix socket (`--seed 42 --rate 20000 --max-backlog-mb 1`) and runs `lfbench -isolation` with two simultaneous engine clients: one reads continuously, the other waits 4 seconds before reading. The test requires the paused connection to reach EOF, the engine log to say `slow consumer (backlog limit exceeded)`, and the fast connection to receive contiguous live sequence numbers **before and after** the slow disconnect. It exits nonzero on a timeout, sequence gap, premature fast disconnect, or missing backlog-limit log. It checks engine-socket isolation, not the gateway's independent `-queue` limit; the kernel send-buffer size and host load can affect how quickly the slow peer reaches its limit. Override `RATE`, `BACKLOG_MB`, `HOLD`, `TIMEOUT`, `ENGINE_BIN`, `LFBENCH_BIN`, or `TMPDIR` for a local environment. For example: `RATE=20000 BACKLOG_MB=1 HOLD=4s TIMEOUT=25s make isolation-test`.

`lfbench -engine unix:/path -isolation -hold 4s -timeout 25s` also runs against an already running engine (its output confirms EOF and fast sequence continuity; use the engine log to confirm the *reason* for EOF). This is a regression check, not a throughput comparison or a claim of performance improvement.

Pull requests target `dev`; `main` holds released code. CI is described in [docs/ci.md](docs/ci.md), branches and the release-candidate flow in [docs/release.md](docs/release.md).

`third_party/liquibook` points at our fork, [JayChoi1736/liquibook](https://github.com/JayChoi1736/liquibook). Commit changes in the fork, and push the fork before pushing this repo.

## License

liquiflow's own code is licensed under the [MIT License](LICENSE). It does not cover `third_party/liquibook`, which stays under Liquibook's own license (see below). Release tarballs and the engine, gateway and bridge images include `LICENSE`.

## Third-party licenses

The engine (`liquiflow-engine`) compiles in [Liquibook](https://github.com/JayChoi1736/liquibook), which is distributed under its own BSD-style license. [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) and [licenses/liquibook.txt](licenses/liquibook.txt) reproduce its copyright notice, conditions and disclaimer. Release tarballs include both files, and the engine image has them in `/usr/share/doc/liquiflow-engine/`. `scripts/check_notices.sh` (run by `make test` and CI) fails if they drift from the submodule's `license.txt` or pinned commit. When you update the submodule, copy `license.txt` to `licenses/liquibook.txt` and into `THIRD_PARTY_NOTICES.md` again, and update the pinned commit there.

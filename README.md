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

This starts the engine, `lfbridge`, Kafka, ClickHouse and a gateway. A one-shot service, `engine-setup`, first creates the engine's [ID file](#ids-that-survive-a-restart) if there is none. `lfbridge` copies every engine event into the Kafka event log (topic `md.events`); the gateway reads that log (`-kafka`) for live streams and replay, and ClickHouse loads trades, BBO and depth from it for `/v1/candles`, `/v1/trades` and `/v1/stats`. `docker compose --profile multi-gateway up` adds a second gateway on ports 8081 and 8091 (`HTTP_PORT_B`, `SBE_PORT_B`) to try resuming a cursor on another gateway. Inside the network of the stack, the name `gateways` means both. The engine publishes on a Unix socket in a volume shared only with the bridge, so it needs no TCP port or token. Only the gateway and ClickHouse's HTTP port are published, on `127.0.0.1`. Set `HTTP_PORT`, `SBE_PORT`, `CLICKHOUSE_HTTP_PORT`, `ENGINE_RATE` or `CLICKHOUSE_PASSWORD` to override the defaults (8080, 8090, 8123, 500 actions/s, `liquiflow-dev`). A port of 0 takes a free one, which `docker compose port gateway 8080` shows. `LIQUIFLOW_TAG` sets the tag of the three images (`latest`), so that two stacks can have different builds. `docker build --target engine`, `--target gateway` or `--target bridge` builds a single image; the gateway image also contains `lfbench`.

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
- **Unfiltered live events are contiguous.** On a subscription without `symbols`, `types`, or `interval`, live events follow one another as `seq+1`, so a jump means loss.
- **Filtered streams skip.** `seq` (and the SSE `id`) is engine-global. A filtered stream legitimately skips other symbols and types, so `8 → 12` alone does not prove loss, and a filtered client cannot tell skips from loss.
- **Recovery.** A plain `/v1/stream` or `/v1/ws` subscription does not resume from `Last-Event-ID`. After an error or a closed stream, discard local state and resubscribe for a fresh `hello` and cached state. `/v1/snapshot/{symbol}` returns the latest depth/bbo, not a position in the stream. To resume after a short break instead, use `/v1/replay` or `/v1/ws?epoch=…&after=…` (see the bounded replay contract below). Lossless history needs an unfiltered feed and durable storage.

[`examples/filtered-consumer`](examples/filtered-consumer/main.go) is a small SSE client that follows these rules: `go run ./examples/filtered-consumer 'http://localhost:8080/v1/stream?symbols=BTC-USD&types=trade,bbo'`.

### Symbol patterns and update intervals

On `/v1/ws` and `/v1/stream`, `symbols` accepts a comma-separated mix of exact names and case-sensitive [Go glob patterns](https://pkg.go.dev/path#Match), such as `symbols=ETH-USD,BTC-*`. A pattern with no current matches is valid and will match symbols announced after an engine restart. A symbol matched by several entries is sent once. A name already announced by the engine takes precedence over interpreting that same text as a pattern. `/v1/replay` continues to accept exact names only.

Exact names are checked against the engine's current `hello` when connected (see `/v1/symbols`). `types` accepts comma-separated `hello`, `order`, `trade`, `bbo`, `depth`, `level`, and `heartbeat`. An omitted or empty filter means all symbols or types. `hello` is always delivered. Unknown exact names or types, invalid patterns, empty list items, and repeated filter parameters get a JSON HTTP 400 before streaming starts.

Set `interval=100ms`, `interval=250ms`, or `interval=1s` on `/v1/ws` or `/v1/stream` to keep only the newest live `bbo` and `depth` per symbol in each window. Subscribers at the same interval share one window. Each window starts with its first event and releases quotes on time even if the feed goes quiet. The initial snapshot does not wait for a window. At a reset or a new `hello`, the gateway discards unsent quotes from the previous state. Restored quotes follow their `hello`.

Trades, orders, and other non-quote events go straight into a separate FIFO. They never wait for the quote window. A quote cannot overtake a non-quote event that arrived before it, but an older quote can follow a newer trade. Expect both gaps and decreases in `seq`. If a reader falls behind, a newer due quote replaces its unsent quote of the same symbol and type. Quotes do not fill the FIFO. Only a full FIFO that cannot accept the next non-quote event triggers `1013 slow consumer` on WebSocket. A blocked quote write is still subject to the existing write deadline. Omit `interval` to receive every selected event in arrival order as before.

`interval` must appear once and cannot be combined with `epoch` or `after`. `/v1/replay` and `/v1/cursor/check` also reject `interval`. These requests get HTTP 400. Live SSE still ignores `Last-Event-ID`. To recover missed trades or orders, replay without `interval` from the highest `seq` received in the current epoch, not the last `seq`. To recover quotes, reconnect without a cursor for a fresh snapshot.

### Delayed /v1 feed

Start the gateway with `-kafka kafka:9092 -delay 15m` to offer a second feed. `-delay` is off by default. If present, it must be positive and requires `-kafka`.

Add `delay=15m` to `/v1/ws`, `/v1/stream`, `/v1/snapshot/{symbol}`, or `/v1/cursor`. Omit it to use the existing live feed. An empty, repeated, invalid, or unoffered duration returns HTTP 400. `/v1/replay` and `/v1/cursor/check` do not accept `delay`. History endpoints, `/v1/symbols`, and the spot API (`/api/v3`, `/ws`, `/stream`, `/ws-api/v3`, including the SBE address) are not delayed. The option is not an access-control boundary.

The gateway shares one delayed feed and preserves Kafka order. It does not release an event before its `ts` plus the configured delay. A bridge disconnect marker uses the end of its Kafka timestamp millisecond. Keep the engine, bridge, and gateways on synchronized clocks. Kafka stalls or a missing prefix can make events arrive later, never earlier under that clock assumption.

While a complete delayed snapshot is unavailable, the delayed snapshot and cursor return HTTP 503. New subscriptions without a cursor wait for a complete snapshot.

Resume on a gateway with the same delay using `/v1/ws?delay=15m&epoch=E&after=N` or `/v1/stream?delay=15m&epoch=E&after=N`. With a delayed SSE `epoch`, `Last-Event-ID` can supply `after`; without an epoch, SSE starts with a snapshot. If WS or SSE returns HTTP 503 before streaming starts, wait briefly and retry with the same cursor and delay. The gateway may still be catching up. HTTP 409 means the cursor cannot be used, such as when the epoch has ended, the log no longer retains the cursor, or the cursor belongs to another feed. Drop it and take a fresh snapshot of the selected feed. Use the same `delay` when reconnecting after `1001 shutdown` or `1013 replay interrupted`. After `4409 snapshot required`, keep `delay` but omit the cursor.

**Memory and retention.** Kafka holds the backlog for the delay window. The gateway adds one Kafka reader with limited fetch buffering, one depth/BBO cache, one journal bounded independently by `-journal-events` and `-journal-mb`, and the usual subscriber queues. It does not keep a delay-sized queue per subscriber. The Kafka reader targets 1 MiB per fetch; Kafka may return a larger first batch. Startup can scan the retained log to reach the delay cutoff. Keep `md.events` under `delete` retention long enough to cover the delay, the desired replay and recovery window, and a complete `hello` and its snapshot before that window. Set both time and size limits accordingly. If retention removes that starting point, the gateway can wait for a complete, compatible checkpoint whose event offset is still retained and whose state is old enough, or for the next complete delayed `hello`. Do not use the newest compacted checkpoint as live data for this tier.

**Monitoring.** `/healthz.delayed` adds `delay`, `ready`, and `lag_ms` when known. The existing status and other fields still describe the live feed. `liquiflow_delayed_ready` and `liquiflow_delayed_lag_ms` report the same state in `/metrics`. Lag is the time past the configured delay since the last released state, not the count of unpublished Kafka records. Both metrics are absent when `-delay` is off.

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
| `GET /v1/ws?symbols=BTC-*&types=trade,bbo&interval=250ms` | WebSocket, one event per text message |
| `GET /v1/stream?symbols=…&types=…&interval=…` | Server-Sent Events (`event:` = type, `id:` = seq) |
| `GET /v1/cursor` | current gateway `{epoch,seq}`; 503 if engine not ready |
| `GET /v1/cursor/check?epoch=E&after=N` | [browser replay admission check](docs/ws-recovery.md); does not open a stream |
| `GET /v1/replay?epoch=E&after=N` | bounded SSE replay after N, then live (also accepts `Last-Event-ID`) |
| `GET /v1/ws?epoch=E&after=N` | bounded replay WebSocket; plain `/v1/ws` retains snapshot behavior |
| `GET /v1/snapshot/{symbol}` | latest `depth` and `bbo` while engine ready; 503 during disconnect; `Cache-Control: no-store` |
| `GET /v1/symbols` | symbols announced by the engine |
| `GET /v1/history/symbols` | [recorded symbols and time bounds](#recorded-symbol-catalogue); 503 without `-clickhouse` |
| `GET /healthz` | stats and feed readiness (below); returns 503 while the feed is not ready |
| `GET /readyz` | whether the gateway may serve the spot market data API (below); 503 with the reason while it may not |
| `GET /metrics` | archive replay slots and Kafka consumer lag in Prometheus text format ([metrics](#metrics)) |
| `GET /v1/candles/{symbol}?interval=1m&from=…&to=…` | recorded OHLCV candles; 503 without `-clickhouse` |
| `GET /v1/trades/{symbol}?from=…&to=…&limit=…` | recorded trades, oldest first; 503 without `-clickhouse` |
| `GET /v1/bbo/{symbol}` | recorded best bid and offer, by [range or instant](#recorded-best-bid-and-offer); 503 without `-clickhouse` |
| `GET /v1/depth/{symbol}` | recorded top-10 depth, by [range or instant](#recorded-book-depth); 503 without `-clickhouse` |
| `GET /v1/stats/{symbol}?from=…&to=…` | trade count, volume, value and VWAP of recorded trades in `[from, to)` (see *Trade statistics* below); 503 without `-clickhouse` |
| `GET /api/v3/…` | the [spot market data API](docs/spot-api.md#rest), with `-source` |
| `GET /ws`, `GET /ws/{stream}`, `GET /stream?streams=…` | its [WebSocket streams](docs/spot-api.md#websocket-streams), with `-source` |
| the same three paths on `-sbe-addr` | its [SBE streams](docs/spot-api.md#sbe-streams), with `-source` |
| `GET /ws-api/v3` | its [WebSocket API](docs/spot-api.md#websocket-api) for requests, with `-source` |

For a stalled feed or a 503 from `/healthz`, see [Recover the `/v1` feed](docs/feed-recovery.md).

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

The older `/v1` endpoints work with and without the trade-ID upgrade. The spot API leaves out trades from before it, because they have no IDs. To start with an empty history instead, remove the volume `clickhouse-data`.

For `/v1/bbo` and `/v1/depth` on a volume that already has the trade IDs but lacks `md.recorded_epochs`, run only the current schema before starting the new gateway. On a volume from before the trade IDs, use the command above, which also runs the current schema.

```sh
docker compose up -d --wait clickhouse
docker compose exec -T clickhouse sh -c \
  'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery' \
  < deploy/clickhouse/01-schema.sql
```

The schema adds `md.recorded_epochs` and its materialized view without rewriting `md.bbo` or `md.depth`. After applying it, reconnect the bridge to the engine so ClickHouse records a fresh `hello`. Older BBO and depth changes remain available in ranges. The view does not backfill connection history, so point queries without a recorded `hello` return no row. The depth endpoint requires no schema changes on a volume already serving BBO history. To roll back the gateway, leave the tables in place.

**REST snapshot freshness.** After engine `hello`, `/v1/snapshot/{symbol}` returns HTTP 200 with latest `depth` and `bbo` (either may be `null` before that type arrives). Event `ts` is engine generation time in nanoseconds, **not** HTTP query time or a cache expiry. An unknown symbol while ready returns 404. Before initial hello, or after a remote engine disconnect / spawned engine exit, the gateway clears stale state and returns `503 {"error":"engine unavailable"}` without old values; `Cache-Control: no-store` prevents reusing an earlier 200 response. After reconnect and a fresh hello/snapshot, it returns 200 again. Finite `-stdin` input is static event replay, not a reconnecting engine, so its cache remains available at EOF.

**History.** With `-clickhouse`, the gateway reads what `lfbridge` recorded through Kafka into ClickHouse ([schema](deploy/clickhouse/01-schema.sql)). `interval` is one of `1s 5s 15s 30s 1m 5m 15m 30m 1h 4h 1d` (default `1m`); buckets are aligned to the Unix epoch, so `1d` is a UTC day. `from`/`to` take RFC 3339 or Unix nanoseconds and select `[from, to)`; by default candles cover the last 300 intervals (at most 5000 per request) and trades the last hour (`limit` 1..10000, default 1000). A candle's `t` and a trade's `ts` are Unix nanoseconds; prices are integer ticks. Every recorded event carries the bridge's `epoch`, which changes whenever the bridge (re)connects to the engine: seq restarts or skips across epochs, and events while the bridge was disconnected are not recorded. Kafka delivery is at-least-once; queries remove duplicates by `(epoch, seq)`.

### Recorded symbol catalogue

`GET /v1/history/symbols` takes no parameters or credentials. It lists symbols in ClickHouse, sorted by `sym`, even if the engine no longer announces them or is offline. For the current engine symbols, use `/v1/symbols` instead.

```json
{"symbols":[{"sym":"BTC-USD","trades":{"first":1767225600000000001,"last":1767225600000000002},"bbo":null,"depth":null}]}
```

`first` and `last` are inclusive signed 64-bit Unix nanoseconds. Use an integer-safe JSON parser to keep them exact. Each bound describes the first and last recorded row of that kind, not continuous coverage between them. BBO and depth include recorded snapshots, even though their range endpoints exclude snapshots. Redelivery does not change the bounds. A kind with no rows is `null`; an empty catalogue is `{"symbols":[]}`. A missing ClickHouse configuration returns 503. A failed query returns 502. Both have a JSON `error` field.

#### Upgrade an existing catalogue volume

On ClickHouse 25.8, apply the [current schema](deploy/clickhouse/01-schema.sql) using the upgrade instructions above. The schema adds `symbol_bounds` projections to `md.trades`, `md.bbo`, and `md.depth`. Skip the backfill on a new volume because new parts already contain the projections.

For an existing volume, schedule the backfill for a period of low ClickHouse load. Run it before starting the new gateway. The command waits for each table in turn, and ClickHouse reads existing parts and writes projection data. You can rerun the same command after an interruption. To roll back the gateway, leave the projections in place.

```sh
docker compose exec -T clickhouse sh -c \
  'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery' \
  < deploy/clickhouse/materialize-symbol-bounds.sql
```

In another ClickHouse session, monitor the mutations and check for remaining parts without the projection:

```sql
SELECT table, mutation_id, parts_to_do, is_done, latest_fail_reason
FROM system.mutations
WHERE database = 'md' AND command LIKE '%MATERIALIZE PROJECTION symbol_bounds%';

SELECT table, count() AS missing_parts
FROM system.parts
WHERE database = 'md' AND table IN ('trades', 'bbo', 'depth')
  AND active AND rows > 0 AND NOT has(projections, 'symbol_bounds')
GROUP BY table;
```

Before starting the gateway, wait for the backfill commands to finish successfully and for the second query to return no rows. Without projections, ClickHouse can fall back to base rows. The catalogue sets `max_rows_to_read` to 1,000,000; reaching the read limit fails the request rather than returning partial bounds.

### Recorded best bid and offer

`GET /v1/bbo/{symbol}` reads the best bid and offer recorded for a symbol. A side is either `{ "px": 101, "qty": 5, "n": 2 }` or `null` if empty. `px` is in integer ticks, `qty` in quantity units, and `n` counts orders at that price. Every quote carries the source event's `ts`, `epoch`, and `seq`.

- **Range.** Pass `from`, `to`, and `limit` as for trades, or omit them for the same defaults. The response is `{sym, from, to, bbo, next}`. `bbo` lists changes in `[from, to)` in `(ts, seq, epoch)` order. Reconnect snapshots are not changes. Redelivery of the same event does not add a row. To continue, keep the symbol and the echoed `from` and `to` fixed and URL-encode `next` as the `after` value. Do not advance `from` past the last `ts`, because the next page can start at that same `ts`. `next: null` means no more rows were found. A range with no changes returns `bbo: []`. Keep nanosecond values exact when sending them back, for example by using an integer-safe JSON parser.
- **Instant.** Pass `at` alone, without `from`, `to`, `limit`, or `after`. The response is `{sym, at, bbo}`. `bbo` is the last quote at or before `at` in the epoch that covers it. A reconnect snapshot can provide that quote. ClickHouse must have recorded the epoch's `hello` and an engine event at or after `at` in the same epoch. If two epochs meet at the same nanosecond, the newer one wins. Before the symbol's first quote, between epochs, or after the last recorded event, the response is HTTP 200 with `bbo: null`, not the last price. This also applies to an unmarked disconnect. A disconnect marker does not extend coverage. The unconfirmed tail can include time before a disconnect or events ClickHouse has not consumed yet. The endpoint does not check live readiness or predict a price.

Times accept the same formats as trades and must fit signed 64-bit Unix nanoseconds. Invalid inputs return 400, a failed ClickHouse query returns 502, and a gateway without `-clickhouse` returns 503. All three return a JSON `error` field.

```jsonc
// GET /v1/bbo/ETH-USD?at=2026-12-21T00:00:00Z
{"sym":"ETH-USD","at":1797811200000000000,"bbo":{"epoch":"18f1000000000000","seq":81,"ts":1797811199900000000,"bid":{"px":101,"qty":5,"n":2},"ask":null}}
```

### Recorded book depth

`GET /v1/depth/{symbol}` reads recorded book updates from `md.depth`, not the live cache. Each row has `epoch`, `seq`, `ts`, `bids`, and `asks`. Each side lists up to 10 `{px, qty, n}` levels in best-first order. This is the recorded top of the order book, not the full order book. An empty side is `[]`. The fields use the same units as BBO.

- **Range.** The response is `{sym, from, to, depth, next}`. The time defaults, half-open window, redelivery deduplication, snapshot exclusion, and `after` cursor follow the [BBO range contract](#recorded-best-bid-and-offer). `limit` defaults to 100 and accepts 1 to 500. An empty range returns `depth: []`.
- **Instant.** Pass `at` alone. The response is `{sym, at, depth}`. Within the recorded active epoch, `depth` is the last update at or before `at`, including a reconnect snapshot. The higher `seq` wins at the same `ts`. If no epoch covers `at` or the symbol has no update in that epoch yet, `depth` is `null`.

The endpoint uses the same 400, 502, and 503 statuses as BBO. JSON bodies are at most 1 MiB. If a result would exceed that limit, the endpoint returns a JSON 502 instead of a partial response. For a range, retry with a smaller `limit`.

```jsonc
// GET /v1/depth/ETH-USD?at=1797811200000000000
{"sym":"ETH-USD","at":1797811200000000000,"depth":{"epoch":"18f1000000000000","seq":80,"ts":1797811199900000000,"bids":[{"px":101,"qty":5,"n":2}],"asks":[]}}
```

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

**`/v1/ws` messages.** Each snapshot, replay, or live event is one JSON object in one WebSocket text message. Every event has a numeric `seq`. With `-kafka`, every event also has an `epoch` string. Set subscription filters in the URL. Sending a text or binary data message closes the connection with `1008` (`unexpected data message`); it does not change the subscription.

**`/v1/ws` keep-alive.** The gateway sends WebSocket pings every 15 s after upgrade, including during archive replay. It continues sending events in order while it waits for a pong. If a client does not answer within 10 s, the gateway drops only that connection without a close frame. To resume, reconnect with your last fully processed cursor while it is still valid.

**`/v1/ws` close codes.** A cursor is the epoch and the sequence of the last event you fully processed.

| Code | Reason | What to do |
| --- | --- | --- |
| `1001` | `shutdown` | Reconnect with the same cursor. With `-kafka`, you can use any gateway reading the same log. |
| `1013` | `slow consumer` or `replay interrupted` | Wait briefly, then reconnect with the same cursor. Do not discard it because of this close. |
| `4409` | `snapshot required` | Discard the cursor and start with a fresh snapshot. The epoch ended, the log has a gap, or Kafka no longer has events you need. This is the same recovery as HTTP `409`. |

A temporary Kafka topic metadata error uses `1013`. If Kafka confirms that the log topic was replaced, the gateway uses `4409` even if the new topic reuses the same offsets.

After `/v1/replay` has started an SSE response, an archive failure sends an `error` event with JSON `{"code":1013,"error":"replay interrupted"}` or `{"code":4409,"error":"snapshot required"}`, then ends the stream. The error event has no `id` and does not advance the cursor. For `4409`, stop automatic reconnection with the old cursor and start with a fresh snapshot. HTTP `400`, `409`, and `503` before streaming or upgrade are unchanged.

**Planned gateway shutdown.** On SIGTERM or SIGINT, the gateway first refuses new `/v1/ws`, `/v1/stream`, and `/v1/replay` requests with HTTP 503 while the listener is open. After the unchanged spot drain, it sends WebSocket close `1001` with reason `shutdown` to live and replay clients and ends SSE responses without an error event. With `-kafka`, reconnect to any gateway using your last fully processed cursor. Without `-kafka`, take a fresh snapshot if the cursor is no longer available.

Allow 5 seconds for the final shutdown phase, after the spot drain if enabled. The gateway interrupts stalled stream I/O after 4 seconds rather than waiting indefinitely for an unread frame or a close acknowledgment. With the default spot settings, allow 40 seconds in total. A second signal ends the process at once.

## Spot market data API

A gateway with `-source` answers the market data part of the [Binance Spot API](https://github.com/binance/binance-spot-api-docs), with the same paths, parameters, field names and error codes. A program for Binance, also one with an official connector, reads liquiflow's simulated market data after a change of the address. The data never comes from Binance. There are no orders and no accounts, and no API key is needed.

```sh
bin/liquiflow -engine engine/build/liquiflow-engine -source any   # a local trial
curl 'localhost:8080/api/v3/depth?symbol=BTCUSDT&limit=5'
websocat 'ws://localhost:8080/ws/btcusdt@trade'
```

- [docs/spot-api.md](docs/spot-api.md) is the user guide. It has the quick start, all endpoints, streams and methods, the differences from Binance and the excluded functions.
- `scripts/compat_check.sh` calls all of them on a local stack in Docker, with the official connectors for Go and Python and with a plain client for what these lack.
- [docs/spot-api-architecture.md](docs/spot-api-architecture.md) is the design.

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
| `-sbe-addr ADDR` | — (off) | listen address of the [SBE streams](docs/spot-api.md#sbe-streams), e.g. `:8090`; needs `-source` |
| `-queue` | 8192 | per-client queue length before disconnect |
| `-clickhouse URL` | — | ClickHouse HTTP URL for history, and with `-kafka` and `-source` for the older trades of the spot API; password from `$LIQUIFLOW_CLICKHOUSE_PASSWORD` |
| `-clickhouse-user` | `default` | ClickHouse user |
| `-kafka LIST` | — | read the `lfbridge` event log from these brokers instead of an engine; serve old replay cursors from it |
| `-kafka-topic`, `-kafka-checkpoint-topic` | `md.events`, `md.checkpoints` | event log and checkpoint topics |
| `-source S` | — (off) | serve the [spot market data API](#spot-market-data-api), only from this source: the one that `--id-file-create` has printed. `any` accepts every engine and log, for local trials |
| `-max-data-age D` | `5s` | the spot API answers 503 when its data is older than this; `0` for no limit |
| `-rest-weight-limit N` | 6000 | request weight that a client IP may use per minute in REST and the [WebSocket API](docs/spot-api.md#websocket-api) together; `0` for no limit |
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
| `liquiflow_interval_replaced_messages_total` | gateway | counter | messages | `/v1` quote events overwritten in a window. Counts each overwrite once per active interval, before subscriber filters, not once per client. |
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
| `lfbridge_recording` | `lfbridge` | gauge | 0 or 1 | 1 once Kafka has acknowledged the first event of the engine connection. 0 means that the path from the engine to Kafka is not ready: there is no engine, the engine was refused, a write failed, or Kafka does not answer. Events that the bridge has already sent can still reach the log ([when it changes](#when-lfbridge_recording-changes)). |
| `lfbridge_checkpoints_too_large_total` | `lfbridge` | counter | checkpoints | Checkpoints that Kafka did not store because they exceed `max.message.bytes` of the checkpoint topic. Raise that setting before Kafka deletes the events after the last stored checkpoint. |

Lag is counted in records, not seconds: record timestamps are producer time, so an idle market would look like growing lag.

#### When `lfbridge_recording` changes

`lfbridge_recording` shows whether the path from the engine to Kafka is ready. It does not depend on a gateway. Start `lfbridge` with `-metrics-addr :9464` and read the metric from `lfbridge` itself:

```bash
curl -s http://BRIDGE:9464/metrics | grep '^lfbridge_recording '
```

| Situation | Value |
|---|---|
| `lfbridge` has started, and Kafka has not acknowledged an event yet | 0 |
| The engine disconnects, or the bridge refuses it | 0 |
| Kafka does not store an event, or the connection to Kafka is lost | 0. The bridge then connects to Kafka and to the engine again. |
| The connections are back after one of these cases | 0 until Kafka has acknowledged the first event of the new engine connection, then 1 |
| Kafka gives no complete answer when the bridge asks for the end of the log, which it does once per second | 0 until the next complete answer. Recording waits, and the engine connection stays, so no new first event is needed. After 10 such questions in a row, the bridge connects again as after a lost connection. |

The value 0 does not mean that the log has stopped growing. Kafka can still store events that the bridge sent before the change to 0, and the disconnect marker that the bridge writes after the engine is gone. `lfbridge_kafka_produce_pending_records` shows how many events Kafka has not answered yet.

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
| Delivery | JSON over WebSocket / SSE with validated symbol and type filters; REST snapshot, candles, trades and trade statistics (volume, value, VWAP); a [spot market data API](docs/spot-api.md) in the form of Binance's, over REST, WebSocket and SBE | Binary encodings, conflation tiers, delayed feeds, gRPC / FIX, alerts, bulk files, client SDKs |
| Storage | Latest snapshot in memory and a bounded, volatile per-gateway replay journal (`/v1/cursor`, `/v1/replay`); engine events recorded to Kafka, with trades, BBO and depth loaded into ClickHouse (`/v1/candles`, `/v1/trades`, `/v1/stats`, `/v1/bbo`, `/v1/depth`) | Order-by-order and reference data, precomputed candles, retention tiers, point-in-time datasets |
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
scripts/compat_check.sh  the spot API with the official connectors (Docker)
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

The design of the spot market data API (REST, WebSocket and SBE) is in [docs/spot-api-architecture.md](docs/spot-api-architecture.md). Its user guide is [docs/spot-api.md](docs/spot-api.md).

`make isolation-test` launches a real engine on a private Unix socket (`--seed 42 --rate 20000 --max-backlog-mb 1`) and runs `lfbench -isolation` with two simultaneous engine clients: one reads continuously, the other waits 4 seconds before reading. The test requires the paused connection to reach EOF, the engine log to say `slow consumer (backlog limit exceeded)`, and the fast connection to receive contiguous live sequence numbers **before and after** the slow disconnect. It exits nonzero on a timeout, sequence gap, premature fast disconnect, or missing backlog-limit log. It checks engine-socket isolation, not the gateway's independent `-queue` limit; the kernel send-buffer size and host load can affect how quickly the slow peer reaches its limit. Override `RATE`, `BACKLOG_MB`, `HOLD`, `TIMEOUT`, `ENGINE_BIN`, `LFBENCH_BIN`, or `TMPDIR` for a local environment. For example: `RATE=20000 BACKLOG_MB=1 HOLD=4s TIMEOUT=25s make isolation-test`.

`lfbench -engine unix:/path -isolation -hold 4s -timeout 25s` also runs against an already running engine (its output confirms EOF and fast sequence continuity; use the engine log to confirm the *reason* for EOF). This is a regression check, not a throughput comparison or a claim of performance improvement.

Pull requests target `dev`; `main` holds released code. CI is described in [docs/ci.md](docs/ci.md), branches and the release-candidate flow in [docs/release.md](docs/release.md).

`third_party/liquibook` points at our fork, [JayChoi1736/liquibook](https://github.com/JayChoi1736/liquibook). Commit changes in the fork, and push the fork before pushing this repo.

## License

liquiflow's own code is licensed under the [MIT License](LICENSE). It does not cover `third_party/liquibook`, which stays under Liquibook's own license (see below). Release tarballs and the engine, gateway and bridge images include `LICENSE`.

## Third-party licenses

The engine (`liquiflow-engine`) compiles in [Liquibook](https://github.com/JayChoi1736/liquibook), which is distributed under its own BSD-style license. [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) and [licenses/liquibook.txt](licenses/liquibook.txt) reproduce its copyright notice, conditions and disclaimer. Release tarballs include both files, and the engine image has them in `/usr/share/doc/liquiflow-engine/`. `scripts/check_notices.sh` (run by `make test` and CI) fails if they drift from the submodule's `license.txt` or pinned commit. When you update the submodule, copy `license.txt` to `licenses/liquibook.txt` and into `THIRD_PARTY_NOTICES.md` again, and update the pinned commit there.

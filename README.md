# liquiflow

A platform for processing and distributing real-time market data at high volume and low latency.

A matching engine generates order, trade and book events. liquiflow streams them to many consumers in order, without gaps, and as fast as possible.

The goal is a commercial-grade market data service: real domestic (KRX) and international equity feeds, persistent storage and caching, binary delivery, and capacity for a large number of concurrent users. The core pipeline below is working today; the rest is planned in the [roadmap](#roadmap).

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

## Quick start

Requires CMake ≥ 3.16, a C++17 compiler and Go ≥ 1.25. `make test` also needs Python 3.

```sh
git clone --recursive https://github.com/JayChoi1736/liquiflow.git && cd liquiflow
make                 # build engine + gateway
make run-engine      # engine publishes on 127.0.0.1:9100
make run-gateway     # gateway serves on :8080 (viewer at http://localhost:8080)
```

```sh
websocat 'ws://localhost:8080/v1/ws?symbols=BTC-USD&types=trade,bbo'
curl -N  'localhost:8080/v1/stream?types=trade'
```

Other setups:

```sh
engine/build/liquiflow-engine --listen unix:/run/liquiflow.sock   # same-host consumers
bin/liquiflow -connect unix:/run/liquiflow.sock
make run                                                          # gateway spawns the engine (dev)
```

The engine TCP port has **no authentication or encryption**. `--listen` accepts loopback addresses (`127.0.0.0/8`, `::1`) and Unix sockets; any other host, including `0.0.0.0`, `[::]` and `::ffff:127.0.0.1`, is refused unless you also pass `--allow-external-bind`. That flag is not a security control: use it only on a restricted private network or behind an authenticated tunnel.

## Events

NDJSON, one event per line. Prices are integer ticks. The demo viewer displays them assuming 1 tick = 0.01 (`px:14999` → `149.99`); this is a display convention, not an exchange tick size.

```jsonc
{"seq":1,"ts":…,"type":"hello","symbols":["BTC-USD",…]}
{"seq":…,"type":"order","sym":"ETH-USD","event":"accept|cancel|reject|…","oid":38,"side":"sell","px":350009,"qty":190}
{"seq":…,"type":"trade","sym":"SOL-USD","px":14999,"qty":100,"aggressor":"sell","taker":71,"maker":41}
{"seq":…,"type":"bbo","sym":"ETH-USD","bid":{"px":349960,"qty":1300,"n":10},"ask":{"px":349963,"qty":700,"n":7}}
{"seq":…,"type":"depth","sym":"SOL-USD","bids":[[15008,150,3],…],"asks":[…]}   // [px, qty, orders], top 10
```

**Snapshot, then increments.** When you subscribe you first get `hello`, then the gateway's cached latest `depth` and `bbo` for each matching symbol, then live events. When you receive `hello`, reset your state; `seq` may restart after an engine restart.

- **Cached state is not a sequenced snapshot.** The cached events are the last ones the gateway saw: they may lack `"snapshot":true`, carry older `seq` values, and arrive in symbol order rather than `seq` order. Do not use them for gap detection.
- **Unfiltered live events are contiguous.** On a subscription without `symbols`/`types`, live events follow one another as `seq+1`, so a jump means loss.
- **Filtered streams skip.** `seq` (and the SSE `id`) is engine-global. A filtered stream legitimately skips other symbols and types, so `8 → 12` alone does not prove loss, and a filtered client cannot tell skips from loss.
- **Recovery.** A plain `/v1/stream` or `/v1/ws` subscription does not resume from `Last-Event-ID`. After an error or a closed stream, discard local state and resubscribe for a fresh `hello` and cached state. `/v1/snapshot/{symbol}` returns the latest depth/bbo, not a position in the stream. To resume after a short break instead, use `/v1/replay` or `/v1/ws?epoch=…&after=…` (see the bounded replay contract below). Lossless history needs an unfiltered feed and durable storage.

[`examples/filtered-consumer`](examples/filtered-consumer/main.go) is a small SSE client that follows these rules: `go run ./examples/filtered-consumer 'http://localhost:8080/v1/stream?symbols=BTC-USD&types=trade,bbo'`.

Subscription `symbols` must match names announced by the engine's current `hello` (check `/v1/symbols`); `--symbols` can change this list. `types` accepts comma-separated `hello`, `order`, `trade`, `bbo`, and `depth`. `hello` is always delivered regardless of the type filter. An omitted or empty filter means all symbols/types. Unknown symbols or types, empty list items and repeated parameters get a JSON HTTP 400 before SSE starts or the WebSocket upgrades. While the engine is not connected (before its first `hello`, or after a disconnect) symbols cannot be checked, so the subscription is accepted and waits for the engine.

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
| `GET /healthz` | stats; returns 503 while disconnected from the engine |

**REST snapshot freshness.** After engine `hello`, `/v1/snapshot/{symbol}` returns HTTP 200 with latest `depth` and `bbo` (either may be `null` before that type arrives). Event `ts` is engine generation time in nanoseconds, **not** HTTP query time or a cache expiry. An unknown symbol while ready returns 404. Before initial hello, or after a remote engine disconnect / spawned engine exit, the gateway clears stale state and returns `503 {"error":"engine unavailable"}` without old values; `Cache-Control: no-store` prevents reusing an earlier 200 response. After reconnect and a fresh hello/snapshot, it returns 200 again. Finite `-stdin` input is static event replay, not a reconnecting engine, so its cache remains available at EOF.

**Bounded replay contract.** Plain snapshot subscriptions remain unchanged. A replay client stores the `epoch` from the *same gateway* `/v1/cursor` and passes its last fully processed `seq` as `after`. For initial state, fetch `/v1/cursor`, subscribe to a snapshot via `/v1/stream` or `/v1/ws`, then recheck that epoch and retry from a snapshot if it changed. Replay sends missed events without a snapshot; registration and journal copying are atomic and preserve original JSON/order. `symbols`/`types` filters apply to both replay and live delivery, but changing filters cannot restore events omitted by the prior filter. SSE numeric `id` remains the sequence; `Last-Event-ID` takes precedence over the initial `after` query on automatic EventSource reconnection.

The journal is per-gateway **volatile memory**, bounded by `-journal-events` (4096 default) and `-journal-mb` (16 MiB default); zero disables retention. Replay also fails if its queued events exceed `-queue`. Expired/future cursors, different epochs after engine/feed/gateway restart, feed sequence gaps and queue overflow yield JSON **409** with snapshot-recovery guidance; malformed input yields **400**. Reconnect to the same gateway. A fresh snapshot after 409 restores current book state, **not** missed trades/orders. A `hello` on a replay connection means the epoch is gone: close the connection yourself (an `EventSource` would otherwise reconnect with the old epoch, get 409 and stop), reset state, and start over from `/v1/cursor` and a snapshot. Slow consumers remain subject to queue/write disconnection.

## Configuration

| Engine (`liquiflow-engine`) | Default | |
|---|---|---|
| `--listen ADDR` | stdout | `host:port` or `unix:/path` |
| `--symbols LIST` | 3 demo symbols | `SYMBOL:START_TICKS,…` |
| `--rate N` | 200 | order actions/s; `0` = unthrottled |
| `--max-backlog-mb N` | 64 | per-consumer backlog limit before disconnect |

| Gateway (`liquiflow`) | Default | |
|---|---|---|
| `-connect ADDR` | — | engine address (reconnects automatically) |
| `-addr` | `:8080` | HTTP listen address |
| `-queue` | 8192 | per-client queue length before disconnect |

## Roadmap

### Status

| Area | Today | Target |
|---|---|---|
| Data sources | Simulated order flow into a matching engine | Real-time KRX and US/global equity feeds through pluggable adapters |
| Delivery | JSON over WebSocket / SSE | JSON plus binary (Protobuf / SBE), compression, client SDKs |
| Storage | In-memory latest snapshot only | Tick and candle history in a time-series DB, durable event log with replay |
| Caching | Per-gateway snapshot cache | Shared cache for snapshots, candles and reference data |
| Users | Anonymous, single region | Auth, entitlements, rate limits, metering, many concurrent connections across regions |
| Operations | Logs and `/healthz` | Metrics, tracing, alerting, SLOs |

### Target architecture

```
 sources                    core                          storage / cache             edge                     clients
┌──────────────┐     ┌──────────────────────┐        ┌──────────────────────┐   ┌────────────────────┐
│ KRX adapter  │──┐  │ normalizer           │        │ event log            │   │ gateway × N        │──► Web / mobile
│ US adapter   │──┼─►│  instrument master   │──┬────►│ (Kafka / JetStream)  │──►│  auth, entitlements│──► Trading systems
│ vendor APIs  │──┤  │  sequencing, ts      │  │     │ time-series DB       │   │  JSON / binary     │──► SDKs (TS, Py, Go)
│ engine (sim) │──┘  │  book building       │  ├────►│ (ticks, candles)     │   │  conflation        │
└──────────────┘     └──────────────────────┘  │     │ PostgreSQL (meta)    │   └────────────────────┘
                                               └────►│ Redis (hot cache)    │──► REST history API
                                                     └──────────────────────┘
```

### Phase 1: Persistence and caching

- **Durable event log** (Kafka or NATS JetStream): every normalized event is written once and can be replayed. Consumers can resume from a given `seq` instead of re-snapshotting.
- **Time-series store** (TimescaleDB or ClickHouse): trades, quotes and order book snapshots, plus OHLCV candles aggregated at several intervals (1s, 1m, 1h, 1d).
- **Relational store** (PostgreSQL): instruments, exchanges, trading calendars, users, API keys and entitlements.
- **Hot cache** (Redis): latest snapshot per symbol, recent candles and reference data, shared by all gateways so new gateways start warm.
- **History API**: REST endpoints for candles, trades and snapshots at a point in time.

### Phase 2: Binary delivery and SDKs

- **Binary encodings**: Protobuf for broad compatibility, SBE for the lowest latency. Clients choose an encoding through the WebSocket subprotocol; JSON stays available.
- **Compression and batching**: per-message deflate and batching several events into one frame.
- **Client SDKs** for TypeScript, Python and Go. They handle reconnects, snapshot plus increment, gap detection and decoding.
- **Versioned schemas** so producers and consumers can evolve independently.

### Phase 3: Large-scale users

- **Authentication**: API keys for servers, JWT/OAuth for end users.
- **Entitlements**: access per exchange, per data type (trades, L1, L2) and per delay (real-time or delayed), as exchange licenses require.
- **Limits and fairness**: per-user connection, subscription and message rate limits.
- **Conflation**: slow clients get the latest state at a lower rate instead of being disconnected (best for UI clients).
- **Fan-out at scale**: per-symbol subscription index, shared encoding across subscribers, gateways spread across regions behind a load balancer.
- **Usage metering** for billing and license reporting.

### Phase 4: Real market data (domestic and international)

- **Feed adapters** that turn each source's protocol into the common event model:
  - **Korea**: KRX equities and derivatives (KOSPI, KOSDAQ), received through a licensed data provider.
  - **US**: consolidated feeds (SIP) and exchange direct feeds, or a market data vendor's API.
  - **Other markets** added as further adapters.
- **Instrument master**: one ID per instrument across ISIN, local tickers and exchange codes (MIC), with currency, tick size tables and lot sizes.
- **Market rules**: trading sessions, holidays, time zones, auctions, trading halts and price limits per market.
- **Corporate actions**: splits and dividends applied to historical data.
- **Feed resilience**: redundant feed lines with arbitration, gap recovery from the provider, and automatic failover.
- **Licensing and compliance**: redistributing exchange data requires agreements with each exchange or vendor. Usage reporting, delayed-data rules and display vs. non-display terms are enforced through the entitlement system.

### Phase 5: Production operations

- Prometheus metrics (throughput, end-to-end latency, queue depth, disconnects), OpenTelemetry tracing, alerting.
- Kubernetes deployment, rolling upgrades without dropping sessions, multi-region failover.
- Ongoing performance work: multi-core engine sharded by symbol, allocation-free hot path, cheaper parsing and batched writes in the gateway.
- TLS everywhere, audit logs, tenant isolation.

## Development

```
engine/            C++ engine: books, simulator, encoding, socket publisher
cmd/liquiflow/     gateway
cmd/lfbench/       throughput/latency probe for the event stream
internal/          feed (ingest, reconnect), hub (fan-out), server (HTTP)
third_party/       liquibook (submodule)
```

```sh
make test     # go vet, go test -race, engine sanity check, viewer test (needs Node.js 20+)
make bench    # pipeline throughput/latency
make isolation-test # Unix-socket slow-consumer isolation (engine + lfbench)
```

`make bench` runs the engine TCP/Unix and gateway WebSocket probes locally (`DURATION=10s make bench`). Each `lfbench` report starts with its run conditions: transport, the engine's configured `-rate` (a label you supply; `unknown` if omitted), connection count, duration and warmup. Latency is engine `ts` to client receipt, so compare it only on one host or with synchronized clocks.

`make isolation-test` launches a real engine on a private Unix socket (`--seed 42 --rate 20000 --max-backlog-mb 1`) and runs `lfbench -isolation` with two simultaneous engine clients: one reads continuously, the other waits 4 seconds before reading. The test requires the paused connection to reach EOF, the engine log to say `slow consumer (backlog limit exceeded)`, and the fast connection to receive contiguous live sequence numbers **before and after** the slow disconnect. It exits nonzero on a timeout, sequence gap, premature fast disconnect, or missing backlog-limit log. It checks engine-socket isolation, not the gateway's independent `-queue` limit; the kernel send-buffer size and host load can affect how quickly the slow peer reaches its limit. Override `RATE`, `BACKLOG_MB`, `HOLD`, `TIMEOUT`, `ENGINE_BIN`, `LFBENCH_BIN`, or `TMPDIR` for a local environment. For example: `RATE=20000 BACKLOG_MB=1 HOLD=4s TIMEOUT=25s make isolation-test`.

`lfbench -engine unix:/path -isolation -hold 4s -timeout 25s` also runs against an already running engine (its output confirms EOF and fast sequence continuity; use the engine log to confirm the *reason* for EOF). This is a regression check, not a throughput comparison or a claim of performance improvement.

`third_party/liquibook` points at our fork, [JayChoi1736/liquibook](https://github.com/JayChoi1736/liquibook). Commit changes in the fork, and push the fork before pushing this repo.

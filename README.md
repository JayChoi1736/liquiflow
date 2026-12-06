# liquiflow

A platform for processing and distributing real-time market data at high volume and low latency.

A matching engine generates order, trade and book events. liquiflow streams them to many consumers in order, without gaps, and as fast as possible.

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

Requires CMake ≥ 3.16, a C++17 compiler and Go ≥ 1.25.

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

The engine port has no authentication. It binds to `127.0.0.1` by default; keep it on a private network.

## Events

NDJSON, one event per line. Prices are integer ticks.

```jsonc
{"seq":1,"ts":…,"type":"hello","symbols":["BTC-USD",…]}
{"seq":…,"type":"order","sym":"ETH-USD","event":"accept|cancel|reject|…","oid":38,"side":"sell","px":350009,"qty":190}
{"seq":…,"type":"trade","sym":"SOL-USD","px":14999,"qty":100,"aggressor":"sell","taker":71,"maker":41}
{"seq":…,"type":"bbo","sym":"ETH-USD","bid":{"px":349960,"qty":1300,"n":10},"ask":{"px":349963,"qty":700,"n":7}}
{"seq":…,"type":"depth","sym":"SOL-USD","bids":[[15008,150,3],…],"asks":[…]}   // [px, qty, orders], top 10
```

**Snapshot, then increments.** When you connect, you get `hello` and then the current `depth` and `bbo` for each symbol. These snapshot events are marked `"snapshot":true` and reuse the current `seq`. Live events follow from `seq+1` with no gaps. When you receive `hello`, reset your state; `seq` may restart after an engine restart.

## Gateway API

| Endpoint | |
|---|---|
| `GET /v1/ws?symbols=A,B&types=trade,bbo` | WebSocket, one event per text message |
| `GET /v1/stream?symbols=…&types=…` | Server-Sent Events (`event:` = type, `id:` = seq) |
| `GET /v1/snapshot/{symbol}` | latest `depth` and `bbo` |
| `GET /v1/symbols` | symbols announced by the engine |
| `GET /healthz` | stats; returns 503 while disconnected from the engine |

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

- Gateway throughput: cheaper header parsing, batched WebSocket writes, per-symbol subscription index
- Binary encoding option alongside JSON
- Multi-core engine (shard by symbol)
- Real order entry (order flow is currently simulated)
- Event journal and replay from a given `seq`
- Metrics (Prometheus), TLS and authentication

## Development

```
engine/            C++ engine: books, simulator, encoding, socket publisher
cmd/liquiflow/     gateway
cmd/lfbench/       throughput/latency probe for the event stream
internal/          feed (ingest, reconnect), hub (fan-out), server (HTTP)
third_party/       liquibook (submodule)
```

```sh
make test     # go vet, go test -race, engine sanity check
make bench    # pipeline throughput/latency
```

`third_party/liquibook` points at our fork, [JayChoi1736/liquibook](https://github.com/JayChoi1736/liquibook). Commit changes in the fork, and push the fork before pushing this repo.

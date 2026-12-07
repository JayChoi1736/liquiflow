# Concurrent WebSocket subscribers (local only)

Build with `make all bench` after initializing the `third_party/liquibook` submodule. Start the engine and gateway on loopback (separate terminals):

```sh
engine/build/liquiflow-engine --listen 127.0.0.1:19100 --rate 2000
# in another terminal:
bin/liquiflow -addr 127.0.0.1:19180 -connect 127.0.0.1:19100 -queue 1000000
```

Then run **sequentially**, against the same configured engine rate:

```sh
bin/lfbench -ws ws://127.0.0.1:19180/v1/ws -subscribers 1 -warmup 1s -d 5s
bin/lfbench -ws ws://127.0.0.1:19180/v1/ws -subscribers 10 -warmup 1s -d 5s
```

Alternatively `DURATION=5s scripts/bench.sh` starts/stops the engine and gateway and includes both scenarios at 2000 **order actions/s**. That rate is not the number of output events/s (each action may emit several events). Each line `subscriber N` reports received events and events/s, throughput, sequence gaps, and latency p50/p99/p99.9/max; `closed` and `close error` identify premature transport closure, and `early closes X/N` totals them. Dial failure exits nonzero rather than claiming a partial run. Connections are all opened before a common warmup and measurement window. Planned deadline closure is not counted. Latency is engine event `ts` to local client receive; use the same host or synchronized clocks. Snapshots are counted in received events but excluded from latency. Report rates and timing are per subscriber, not aggregate; configured order-action rate should be recorded alongside results.

## Local verification (synthetic feed, not engine performance)

`go test ./cmd/lfbench -run TestGatewaySubscriberScenarios -count=1 -v` tests the actual gateway fan-out with an in-process ticker attempting **200 publishes/s**, queue 8192, warmup 50ms, duration 250ms, loopback WebSocket, same event format and fixed schedule for each sequential scenario. It also checks that subscriptions eventually disappear. One run on the local machine yielded:

| subscribers | received per subscriber | latency p50 per subscriber | latency p99 per subscriber | early closes |
|---|---|---|---|---|
| 1 | 50 | 118µs | 989µs | 0/1 |
| 10 | 50 each | 509, 432, 488, 457, 480, 526, 485, 460, 458, 458µs | 2.095, 2.933, 1.977, 2.880, 2.039, 2.822, 3.241, 3.093, 3.040, 2.986ms | 0/10 |

These short-run synthetic measurements are **not** engine-to-gateway pipeline benchmarks and do not establish production capacity or a performance improvement. Numbers vary across runs and machines. The full engine script could not be exercised in this worktree because the liquibook submodule is not initialized (`make all bench` stops at CMake's “liquibook submodule missing” error); no actual engine results are asserted here.

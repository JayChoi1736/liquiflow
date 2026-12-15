# Concurrent WebSocket subscribers (local only)

Build with `make all bench` after initializing the `third_party/liquibook` submodule. Start the engine and gateway on loopback (separate terminals):

```sh
make .liquiflow-dev/engine.token   # once: a random token for the engine's TCP port
engine/build/liquiflow-engine --listen 127.0.0.1:19100 --auth-token-file .liquiflow-dev/engine.token --rate 2000
# in another terminal:
bin/liquiflow -addr 127.0.0.1:19180 -connect 127.0.0.1:19100 -engine-token-file .liquiflow-dev/engine.token -queue 1000000
```

Then run **sequentially**, against the same configured engine rate:

```sh
bin/lfbench -ws ws://127.0.0.1:19180/v1/ws -subscribers 1 -warmup 1s -d 5s
bin/lfbench -ws ws://127.0.0.1:19180/v1/ws -subscribers 10 -warmup 1s -d 5s
```

Alternatively `DURATION=5s scripts/bench.sh` starts/stops the engine and gateway and includes both scenarios at 2000 **order actions/s**. That rate is not the number of output events/s (each action may emit several events). Each `subscriber N` block reports received events and events/s, throughput, sequence gaps, and latency p50/p99/p99.9/max over that subscriber's own measured window; `closed` and `close error` identify premature transport closure. A final `total` line gives the combined events/s, the worst p99 and `early closes X/N`. lfbench exits nonzero if a dial fails (10s timeout) or any subscriber closes early, rather than reporting a partial run. Connections are all opened before a common warmup and measurement window. Planned deadline closure is not counted. Latency is engine event `ts` to local client receive; use the same host or synchronized clocks. Snapshots are counted in received events but excluded from latency. Record the configured order-action rate alongside results.

## Local verification (synthetic feed, not engine performance)

`go test ./cmd/lfbench -run TestGatewaySubscriberScenarios -count=1 -v` drives the real gateway fan-out with an in-process feed publishing 200 events/s to 1 and 10 subscribers, and checks that every subscriber receives events and is released afterwards. It logs the report, but those short synthetic numbers are not engine pipeline benchmarks; record your own runs with the engine rate and host alongside them.

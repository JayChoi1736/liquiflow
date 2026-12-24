# Idle WebSocket connections: heap cost and connection budget

This benchmark measures the Go heap that one idle WebSocket connection costs one gateway. Use the result to estimate a first connection budget before a deployment. It needs only Go: no engine, Kafka, or submodule.

## Run it

From the repository root:

```sh
go test ./cmd/lfbench -run '^$' -bench IdleWebSocketHeap -benchtime 1x -count 5
```

The largest case allocates about 1.5 GB of heap. The gateway and the client process each need one file descriptor per connection. Go raises the soft limit to the hard limit by itself. If the run still fails with `too many open files`, raise the hard limit (`ulimit -Hn`).

For each case, the benchmark does the following:

1. It starts the real gateway handler with the default `-queue` of 8192 and one symbol's `hello`, `depth`, and `bbo` cached.
2. It checks that no connection is open, runs the garbage collector, and reads the heap. This is the baseline.
3. It starts a client process that opens 250 or 1,000 connections to `/v1/ws` and reads the three snapshot events on each one. No event follows, so the connections stay idle.
4. It checks that the gateway holds exactly that many connections, runs the garbage collector, and reads the heap again.
5. It closes every connection, including after a failure. The run fails if the gateway still holds a subscriber or a running `/v1/ws` handler 10 seconds later.

The clients run in their own process, so the heap figures contain gateway memory only.

## Read the result

Each line has two figures, both in bytes:

- `baseline-heap-B` is the live heap with no connections.
- `heap-B/conn` is (heap with connections - baseline) / connections.

These are the results of five runs on an Apple M1 Max with Go 1.26.0:

| Compression | Connections | `heap-B/conn`, median | Range |
|---|---|---|---|
| off | 250 | 220,311 | 220,078 to 221,372 |
| off | 1,000 | 220,240 | 220,222 to 220,877 |
| on | 250 | 1,427,236 | 1,427,172 to 1,427,286 |
| on | 1,000 | 1,427,331 | 1,427,330 to 1,427,354 |

The first baseline was 347,720 B. Later cases in the same run start higher, up to 1.6 MB here, because the Go runtime keeps some memory from earlier connections. Use the first line's baseline.

- **Both sizes should agree.** The cost per connection is then constant, and you can multiply it. If they differ by more than a few percent, do not extrapolate.
- **Use the `compression=on` figure unless you control every client.** The gateway accepts `permessage-deflate` from any client that offers it, and Chrome does. From the first message of 128 bytes or more, such a connection keeps its own compressor. That is about 1.2 MB with Go 1.26 and 0.8 MB with Go 1.27, which has a new `compress/flate`. The results above are for Go 1.26.0. Measure again with the version that builds your gateway.
- **`TestIdleHeapMeasurement` is judged with the Go version in `go.mod`.** `make test` selects that version. A direct `go test` with Go 1.27 fails by design, because compression must add at least 1 MiB per connection.
- **The queue is most of the uncompressed cost.** Each `-queue` slot takes 24 bytes per connection, used or not. If you deploy with another `-queue`, set `gatewayQueue` in `cmd/lfbench/idle_heap_test.go` to that value and run the benchmark again.

## Estimate a connection budget

```
connections = (memory budget - baseline usage - reserve) / heap per connection
```

- **Memory budget** is the memory that the gateway may use, such as its container limit.
- **Baseline usage** is the measured baseline plus what your configuration adds. The benchmark's replay journal is almost empty. A full one holds up to `-journal-mb` (16 MiB by default). With `-kafka`, add the Kafka client's buffers, which this benchmark does not measure.
- **Reserve** covers everything that the live heap leaves out. With Go's default `GOGC=100`, the heap can grow to about twice its live size before a collection, so start with at least half of the budget. Add room for goroutine stacks, kernel socket buffers, and traffic.

For example, take a 4 GiB container, a 17 MiB baseline (0.3 MiB measured plus a full journal, rounded up), and a 60% reserve of 2,458 MiB. The heap per connection is the median at 1,000 connections:

| Clients | Calculation | Budget |
|---|---|---|
| Compressed | (4,096 - 17 - 2,458) MiB / 1.361 MiB | about 1,190 connections |
| Uncompressed | (4,096 - 17 - 2,458) MiB / 0.210 MiB | about 7,720 connections |

The 60% reserve is a starting assumption, not a measurement.

## What the result does not tell you

- **It is not the memory of the whole process.** The Go heap excludes goroutine stacks, other Go runtime memory, and kernel socket buffers. It also excludes garbage that is not collected yet.
- **RSS can be lower than the estimate, and that is not spare capacity.** The operating system counts only the pages that Go has written to, and a new compressor leaves most of its memory unwritten. In one macOS check, 1,000 compressed connections took the gateway binary to about 0.5 GB of RSS, against 1.43 GB of heap. Go zeroes freed memory before it reuses it, so RSS moves toward the heap figure as clients reconnect.
- **It is not a production limit.** The connections are idle. Live traffic, replay, slow consumers, and reconnect storms add memory and CPU cost that this benchmark does not measure. Treat the budget as a first setting, and load-test it before you rely on it.

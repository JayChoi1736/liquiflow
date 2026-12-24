# Capacity for 10,000 clients on one gateway

**By calculation, one gateway with 12 cores and 4 GiB of memory serves the reference load with 10,000 clients. Nobody has run this many clients.** The largest number of connections in any measurement here is 50. [What the calculation does not prove](#what-the-calculation-does-not-prove) lists the gaps, and [Test it with real clients](#test-it-with-real-clients) has the commands that would close them.

`cmd/lfcapacity` does the calculation. It exits with 1 if the reference load misses a target. If a file for `-inputs` lacks a measured value, it names the value and exits with 1 without a result.

```sh
go run ./cmd/lfcapacity                      # the inputs, the result and the other loads
go run ./cmd/lfcapacity -medians             # with the median runs instead of the fastest
go run ./cmd/lfcapacity -clients 5000 -cores 8 -safety 4
```

## Result

The targets are those of [section 8 of the design](spot-api-architecture.md#8-capacity-model).

| Reference load, 10,000 clients | Calculated | Limit |
|---|---|---|
| Memory of the process and its sockets, with every budget full | 3.72 GiB | 4 GiB |
| Worst fan-out delay of a healthy client | 181 ms | 250 ms |
| CPU, busiest second | 9.7 cores | 12 cores |
| Network, busiest second | 2.57 Gbit/s | 10 Gbit/s |

With the median runs, the delay is 223 ms and the CPU use 10.3 cores.

The delay runs from the moment in which the gateway has read an event until the kernel has taken the message for the last healthy client. A client is healthy while its socket accepts each write at once. The target is a p99. The calculation gives the worst case for healthy clients, so it covers the p99 only while fewer than 1% of the deliveries go to clients that are not healthy. The [design](spot-api-architecture.md#connections-that-are-not-healthy) explains this condition.

**Reference load.** The engine runs at 500 actions per second over three symbols. Each client has `btcusdt@aggTrade`, `btcusdt@bookTicker` and `btcusdt@depth@100ms` on `/ws`.

## Inputs

All inputs are in [`cmd/lfcapacity/inputs.json`](../cmd/lfcapacity/inputs.json).

### Messages

`liquiflow-engine --rate 0 --max-actions 100000 --seed 1` runs without a clock. `lfcapacity` gives each action the time that it would have at the chosen rate, and applies the events to the gateway's own code. Five connections, which have every stream in every variant, receive the messages. Counts and sizes therefore depend only on the actions, not on the machine.

| Reference client | Average second | Largest of 199 seconds |
|---|---|---|
| Messages | 110.5 | 169 |
| Payload | 18,634 bytes, 168.6 per message | |
| WebSocket headers | 325 bytes | |
| Writes | 44.1 | 50 |
| Packets | 44.4 | |
| Bytes on the network | 21,887 | 32,156 |

The number of writes comes from a replay of the messages with the rule of `internal/fanout`: at most one write in 20 ms. A packet carries up to 1,448 bytes and adds 66 bytes for Ethernet, IP and TCP.

For the delay, `ready_ms` in the file has the shortest time in which 1, 2, 3 and more messages become ready. In the reference load, one action makes up to 5 messages ready, 11 can come within 10 ms, 28 within 72 ms, and 173 within a second.

### Times

The benchmarks ran on an Apple M1 Max with Go 1.26.0, each 5 or 12 times, at a load average between 4 and 6. A benchmark reports its median round. The calculation takes the fastest run and multiplies it by the safety factor 3. The machine has another processor, operating system and network than a server, which is why the factor is so large.

| Time | Fastest | Median | Source |
|---|---|---|---|
| Queue a shared frame for one of 10,000 receivers | 25.5 ns | 31.1 ns | `BenchmarkPublish` |
| Queue it and wake the writer | 233 ns | 291 ns | `BenchmarkWake` |
| One write of 1 frame | 5.54 µs | 6.16 µs | `BenchmarkDeliver` |
| One write of 3 frames | 6.32 µs | 6.69 µs | `BenchmarkDeliver` |
| One write of 11 frames | 7.00 µs | 7.80 µs | `BenchmarkDeliver` |
| A ping and its pong | 31 µs | 41 µs | `BenchmarkPong` |
| Accept a connection with three streams | 170 µs | 177 µs | `BenchmarkOpen` |
| Apply an action and encode every variant of every stream, average | 26.7 µs | 29.4 µs | replay, 5 runs |
| The same, slowest action | 2.63 ms | 2.71 ms | replay, 5 runs |
| CPU time of one garbage collection of 608 MiB | 776 ms | 789 ms | `BenchmarkCollect` |
| The pauses in it | 30 µs | 31 µs | `BenchmarkCollect` |

The 10,000 receivers of `BenchmarkPublish`, `BenchmarkWake` and `BenchmarkCollect` are objects in memory without a socket.

The time of a write is CPU time and contains the time to queue the frames, to wake the writer and to set its timer. With one processor, a write of 3 frames costs 3.56 µs instead of 6.32 µs in the same benchmark. The difference is the cost of threads that go to sleep and wake up. A busy gateway is between the two values. The calculation uses the higher one.

### Memory

| Size | Measured | Budget in the calculation |
|---|---|---|
| Heap of an idle connection, 3 JSON streams | 3,066 bytes | 64 KiB |
| Heap of an idle connection, 3 SBE streams | 2,791 bytes | 64 KiB |
| Heap of an idle connection, 1,024 streams, after a write of 64 frames | 50,951 bytes | 64 KiB |
| Stacks of a connection that has just worked | 9,028 bytes | 16 KiB |
| Books, trades and bars with a history of 32 days | 55 MiB | 80 MiB with the 16 MiB journal of `/v1` |
| Shared frames of 5 seconds, all streams in all variants | 4 MB, and 41 MB for three merged books of 50,000 levels | 64 MiB |
| Allocated for one receiver of a shared frame | 7.4 bytes, 0.12 allocations | |
| Allocated for one action | 14,219 bytes | |

`TestIdleConnectionHeap` fails if a connection needs more than its 64 KiB. The 41 MB are an estimate from the size of a level.

## Formulas

S is the safety factor 3, C the number of clients, N the number of cores, and t(n) the time of a write with n frames on the lines through the three measured points. The numbers are those of the reference load.

**CPU.** The largest numbers of a second are 169 messages and 50 writes, so a write has 3.4 frames.

```text
writes             S x C x 50 x t(3.4)       = 3 x 10,000 x 50 x 6.35 µs     = 9.53 cores
apply and encode   S x 500 x 26.7 µs                                         = 0.04
pings              S x C / 20 s x 31 µs                                      = 0.05
garbage collector  S x 776 ms x 1,402 MiB / 608 MiB, every 62 s              = 0.09
total                                                                          9.7 cores
```

A collection runs when the garbage fills the space between the live memory and the limit of the Go runtime. All deliveries together make 8.2 MB of garbage per second, and the actions 7.1 MB. A collection then takes 25% of the cores for 1.8 seconds. During this time, the gateway has 12 - 3 = 9 cores for 9.7 cores of work in the busiest second. The delay below assumes that this is always so.

**Delay.** One goroutine, the feed, applies the events and queues each message for every client. Then every client has a writer of its own.

```text
feed: 11 messages of 11 actions become ready
  apply and encode   3 x (2.63 ms + 10 x 26.7 µs)      =  8.7 ms
  queue the frames   3 x C x 11 x 25.5 ns              =  8.4 ms
  wake the writers   3 x C x 3 x (233 - 25.5) ns       = 18.7 ms
until the last message is in every queue                                  =  36 ms
wait for the round before          max(20 ms flush interval, 32 ms)       =  32 ms
two rounds   2 x 3 x C x t(28) / (0.75 x N - 1) = 2 x 3 x 10,000 x 8.45 µs / 8  =  63 ms
timers, scheduler and pauses of the collector, assumed                    =  50 ms
total                                                                       181 ms
```

- *Feed.* The program tries every number of messages n and takes the worst case. When the last of n messages arrives, the feed still has the work for all of them, less the time since the first one. This time is the shortest one from `ready_ms`. It is 10 ms shorter if the gateway reads from Kafka, because the bridge collects events for up to 10 ms, and all of them then arrive together. For the 11 messages, that leaves no time.
- *Wakes.* The first message wakes a writer, which writes at once. The second message wakes it again, and it then sleeps until the flush interval ends. After that, each interval of 20 ms can bring one more wake. The feed works for 36 ms here, so there are 3.
- *Round.* In a round, every client writes once. The feed has one core, and the garbage collector may have a quarter of all cores. In the 32 ms between two writes, a client can get the messages that became ready in 32 + 36 + 10 ms, which are 28. A longer round gives each write more frames, so the program repeats the calculation until the values fit together. t(28) continues the line through the points of 3 and 11 frames.
- *Second round.* It is a reserve, because Go does not promise to run goroutines in the order in which they became ready.

**Memory.**

```text
common part     256 MiB requests + 64 frames + 64 Kafka + 80 market data      =  464 MiB
connections     C x (64 KiB heap + 16 KiB stack + 16 KiB queue)               =  938 MiB
live memory                                                                     1,402 MiB, below the limit of 2,304 MiB

Go runtime      limit (GOMEMLIMIT)                                            = 2,304 MiB
program         outside of the Go runtime, assumed                            =    64 MiB
socket buffers  C x 2 x (64 KiB + 8 KiB), because Linux doubles both sizes    = 1,406 MiB
sockets         C x 4 KiB for other structures of the kernel, assumed         =    39 MiB
total                                                                           3,813 MiB = 3.72 GiB
```

The gateway sets the limit of the Go runtime when it starts with `-source`, unless the environment has `GOMEMLIMIT`. While all clients are healthy, the Go runtime needs about 0.36 GiB, and the send buffers are almost empty.

## Sensitivity

Each row changes the reference load. The network, the cores and the delay are for the busiest second, with S = 3. The fifth column has the delay for the median runs. If the two columns are on different sides of 250 ms, the measurements are not exact enough for a verdict.

| Load | Messages per client and second | Gbit/s | Cores | Delay, fastest runs | Delay, median runs | Targets |
|---|---|---|---|---|---|---|
| Reference | 110.5 | 2.57 | 9.7 | 181 ms | 223 ms | met |
| Reference on `/stream` | 110.5 | 3.12 | 9.7 | 181 ms | 223 ms | met |
| SBE: `@trade`, `@bestBidAsk`, `@depth` | 209.4 | 1.99 | 10.1 | 215 ms | 266 ms | delay uncertain |
| Three hot symbols, a third of the clients on each | 110.5 | 2.57 | 9.7 | 165 ms | 187 ms | met |
| Three hot symbols, every client has all three | 326.6 | 5.76 | 10.4 | 227 ms | 313 ms | delay uncertain |
| Every JSON stream of one symbol | 231.3 | 6.86 | 10.3 | 305 ms | 453 ms | **delay missed** |
| Events x 2 | 211.0 | 3.86 | 10.1 | 205 ms | 265 ms | delay uncertain |
| Events x 5 | 512.1 | 7.97 | 11.3 | 339 ms | no bound | **delay missed** |
| Events x 10 | 1,015.2 | 14.73 | 13.2 | no bound | no bound | **delay, cores and network missed** |
| Three symbols for every client, events x 5 | 1,512.9 | 21.80 | 14.4 | no bound | no bound | **delay, cores and network missed** |

- *Event rate.* The first limit is the one goroutine that queues the messages. In the reference load it is busy for 50% of the busiest second. More cores do not help it. With five times the events it is almost always busy, and with the median runs it does not keep up. The table says "no bound" for this case.
- *Streams.* The writes hardly change, because a client has at most 50 per second. The network and the time to queue the messages grow. A client with every stream of a symbol gets up to 52 messages at once at the start of a second.
- *Several hot symbols.* It does not matter much how the clients divide over the symbols. If every client has three of them, the network carries more than twice as much, and the delay grows by 46 ms.
- *Unit costs.* The cores are enough up to a safety factor of 3.7, and the delay stays below 250 ms up to 4.1. With the median runs these factors are 3.5 and 3.4.
- *Cores.* With 8 cores the delay is 245 ms, but the busiest second needs 9.7 cores.
- *Clients.* At the default `-ws-max-connections` of 11,000, the memory is 3.87 GiB, the CPU use 10.7 cores and the delay 197 ms. 12,000 clients would need more than 4 GiB.

For a load that misses the delay, use more gateways. The first change to the code would be to divide the subscribers of a stream among several goroutines.

## What the calculation does not prove

- **10,000 connections at the same time.** Costs that grow with the number of sockets, such as the poller of the kernel, do not show with 50.
- **Linux and a real network interface.** The writes went over the loopback interface of macOS. The safety factor has to cover interrupts, the driver and retransmissions.
- **The 50 ms** for timers, the scheduler and pauses. The measured pauses of the collector are far shorter, but nobody has measured the scheduler with 20,000 busy goroutines.
- **Even arrival.** The replay spaces the actions evenly, and the delay allows for 10 ms in which the log collects events. If the engine, the bridge or Kafka stops for longer, more events arrive together, and their messages wait longer.
- **Even use of the cores.** The formula for a round divides the work by the cores. Locks and cache misses between cores can make the queueing slower than on the test machine.
- **Memory of the kernel.** The 4 KiB for each socket are assumed. A send buffer with many small segments can hold less payload than its size.
- **Clients that are not healthy.** They wait up to 5 seconds until the age limit closes them. The share of such clients depends on their networks.
- **TLS, clients of `/v1`, requests over REST and `/ws-api/v3`, and the engine, Kafka and ClickHouse.** None of them is in the numbers. An idle `/v1` connection costs about 215 KiB, and 1.4 MiB with compression ([measurement](idle-connection-heap.md)).

After a restart, 10,000 clients need 5 seconds to connect again at the default `-ws-accept-rate` of 2,000 per second. The accepts take one core more during this time.

## Operating system settings

These are for a Linux host of one gateway. Set them before a real test and in production.

| Setting | Value | Reason |
|---|---|---|
| Open files, hard limit (`LimitNOFILE=`, `docker run --ulimit nofile=`, `ulimit -Hn`) | 32768 | One descriptor for each connection, and some for REST and Kafka. Go raises its soft limit to the hard limit itself. |
| `net.ipv4.tcp_mem` | `524288 786432 1048576` | Pages of 4 KiB for all TCP sockets, here 2, 3 and 4 GiB. The buffers of 11,000 clients can need 1.5 GiB. The default is about 9% of the memory, which is too little on a host with 16 GiB or less. |
| `net.core.wmem_max`, `net.core.rmem_max` | at least 65536 and 8192 | Smaller values would shorten the buffers that the gateway asks for. The Linux defaults are larger. |
| `net.core.somaxconn` | 4096 | The length of the accept queue after a restart. This is the default since Linux 5.4. |
| `net.netfilter.nf_conntrack_max` | at least 65536 | Only if the host has a stateful firewall or Docker's port mapping. |
| Memory limit of the container | at least 4 GiB | The memory of the sockets counts to it. |
| CPU limit of the container | at least 12 | Go takes the number of processors from it. |

On the machines with the test clients, the limit of open files must be above the number of clients. One machine can open about 28,000 connections to one address and port with the default `net.ipv4.ip_local_port_range`.

## Test it with real clients

**Do not run this on a developer machine.** The test needs one host for the gateway with 12 cores and 10 Gbit/s, and at least four other machines for the clients. Synchronize all clocks, for example with chrony, because `lfbench` compares the event time with its own clock.

1. Start the engine and the gateway on the gateway host, with the settings above. The two limits for new connections are off, because the clients of one machine share an IP address, and `lfbench` stops if the gateway refuses a connection.

	```sh
	make engine gateway
	engine/build/liquiflow-engine --rate 500 --seed 1 --listen unix:/tmp/liquiflow.sock &
	bin/liquiflow -connect unix:/tmp/liquiflow.sock -source any -addr :8080 -sbe-addr :8090 -ws-connect-limit 0 -ws-accept-rate 0
	```

2. Save the metrics before the clients start.

	```sh
	curl -s http://GATEWAY:8080/metrics > before.txt
	```

3. Start 2,500 clients on each of the four client machines at the same time. The warmup must be longer than the time in which all machines connect. Each process prints its result at the end, and exits with 1 if the gateway closed a client.

	```sh
	go build -o bin/lfbench ./cmd/lfbench
	ulimit -n 8192
	bin/lfbench -ws 'ws://GATEWAY:8080/ws/btcusdt@aggTrade/btcusdt@bookTicker/btcusdt@depth@100ms' -rate 500 -subscribers 2500 -warmup 60s -d 10m
	```

4. During the measurement, read the memory, the CPU use and the network of the gateway host.

	```sh
	ps -o rss= -p "$(pgrep -x liquiflow)"           # KiB of the process
	awk '/^TCP:/ {print $NF * 4 " KiB"}' /proc/net/sockstat
	pidstat -u -p "$(pgrep -x liquiflow)" 10        # 1200% are 12 cores
	sar -n DEV 10
	curl -s http://GATEWAY:8080/metrics > during.txt
	```

5. Repeat the test with the SBE streams, `ws://GATEWAY:8090/ws/btcusdt@trade/btcusdt@bestBidAsk/btcusdt@depth`.

Begin with 250 clients on each machine, then 1,250, then 2,500. Compare each step with `go run ./cmd/lfcapacity -clients N -safety 1`. The test confirms the calculation if all of these are true:

| What | Where | Pass |
|---|---|---|
| Clients | `liquiflow_ws_connections` in `during.txt` | 10,000 |
| p99 of the fan-out delay | `liquiflow_ws_send_delay_seconds_bucket`, difference between `during.txt` and `before.txt` | `le="0.25"` has at least 99% of `le="+Inf"` |
| Memory | process and sockets together | at most 4 GiB. Healthy clients need far less, so this does not confirm the 3.72 GiB. |
| Latency | p99 of `lfbench` | at most 250 ms, with the engine and the network |
| CPU | `pidstat` | below 1200% |
| Closed clients | `lfbench`, and `liquiflow_ws_slow_disconnects_total` | 0 |
| Lost messages | `depth gaps` of `lfbench` | 0 |
| Messages | `lfbench` | about 110 per second for each client |

The metric of the gateway begins when a message is encoded. It does not contain the time in which an event waits for the feed goroutine, but the latency of `lfbench` does. A high latency there with a normal metric therefore has one of two causes: the feed goroutine does not keep up, or the client machine is too slow. If fewer clients on the same machine show a low latency, look at the feed first.

### What was tried

On 2026-12-25, `lfbench` ran against a real engine and gateway on one Mac to check that it works, not to measure capacity. 50 clients had the reference streams for 5 seconds. Each got 108 messages per second. No depth update was missing, and no client was closed. The same was true for 50 clients with the SBE streams, at 200 messages per second.

## Measure the inputs again

```sh
make engine
scripts/capacity_inputs.sh /tmp/capacity
go run ./cmd/lfcapacity -inputs /tmp/capacity/inputs.json
```

The script takes about 6 minutes, opens at most 50 connections, and uses the version of Go in `go.mod`. The counts and sizes of the messages must come out the same. The times change with the machine and with its other work. To use new inputs, replace `cmd/lfcapacity/inputs.json` and correct the numbers of this document, also when they are worse.

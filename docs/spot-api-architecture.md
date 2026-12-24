# Spot market data API: architecture

This document fixes the design of a Binance-style spot market data API on top of liquiflow: REST, WebSocket streams, the WebSocket request API and SBE. Of the new endpoints, only those of the [work items](#work-items) `rest-1`, `rest-2`, `streams-1`, `streams-2`, `streams-sbe` and `ws-api` exist. The rest is a design, and nobody has tested 10,000 clients. The capacity result in [section 8](#8-capacity-model) is a calculation with stated conditions.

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
| Topics are created with the default replication factor of the broker. Only the number of partitions of the events topic is checked. | `EnsureTopics` in `internal/kafkalog/kafkalog.go` | Nobody notices a Kafka cluster in which a gateway can read an old end of the log ([one Kafka broker](#one-kafka-broker)). |
| Kafka writes its log to `/tmp/kafka-logs` and not to the volume `kafka-data`. | `compose.yaml` mounts the volume but does not set `KAFKA_LOG_DIRS`. Seen in a trial with the same settings. | A new container starts with an empty log. |

## Overview

```mermaid
flowchart LR
  E["liquiflow-engine<br/>assigns u, tid, aid<br/>keeps an ID file"] -->|"NDJSON"| B["lfbridge<br/>epoch, checkpoint, ID guard"]
  B --> K[("Kafka, one broker<br/>md.events, md.checkpoints")]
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
  F["feed goroutine"] --> H["internal/hub<br/>/v1"]
  F -->|"without Kafka"| M["internal/market<br/>book, trades, best bid/ask"]
  L["market.Log<br/>own connection to Kafka"] -->|"with Kafka"| M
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

**Decision.** The path stays engine, `lfbridge`, Kafka, gateways. The engine assigns every ID and publishes every change of a price level. A gateway only copies IDs. This version supports one Kafka broker ([section 2](#one-kafka-broker)). `-connect`, `-stdin` and a spawned engine keep working and use the same events, without recorded history. In these modes one engine feeds one gateway, and the new endpoints need an engine whose ID file names the source of this address ([section 2](#without-kafka)).

With `-kafka`, a gateway reads the log twice, over separate connections. The reader of `/v1` goes on when Kafka does not answer or the log has no source. The reader of the new endpoints applies nothing before the check of the broker has passed ([section 2](#one-kafka-broker)), and it starts again with each new connection. One reader could not follow both rules. The price is that each event is decoded twice, about 1,860 per second at 500 actions per second.

The engine adds the following to its NDJSON.

| Event | Addition |
|---|---|
| `hello` | `run`, `id_base`, `last_id`, `source` and `unused` ([section 2](#rules-for-the-engine)), and `instruments`: one object per symbol with `sym`, `base`, `quote`, `px_dec`, `qty_dec`, `min_px`, `px_step`, `min_qty`, `qty_step`. All present fields stay. |
| `trade` | `tid`, which rises by one per trade of the symbol, and `aid`, which rises by one when the action, the taker order or the price differs from the previous trade. An aggregate therefore never spans two actions. |
| `level` (new, live) | `sym`, `u`, `bids` and `asks` as `[px, qty]`. It lists every aggregated level that one order action changed, at any depth. `qty` is the new total, and 0 removes the level. It is the last event of the action. An action that changes no level sends none. |
| `book` (new, snapshot only) | `sym`, `u`, `tid`, `aid`, and all levels as `[px, qty]`, best first. It follows `depth` and `bbo` in the snapshot of each new consumer and reuses the current `seq`. |
| `heartbeat` (new, live) | No fields. Sent when the engine published nothing for 100 ms. It ends the depth batches of the JSON streams in a quiet market and shows that the feed is alive. |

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
- A client that sets `types` sees them only if it asks for `level` or `heartbeat`. A quiet market produces 10 heartbeats per second.
- The hub drops `book`. It reuses a `seq`, so nothing looks missing.
- `trade` and `hello` carry additional fields. The bridge puts the source of the log into Kafka record headers, which `/v1` does not show. The headers of a trade also name the trade before it, and those of a `hello` name the cluster, the broker and the topic.
- Unfiltered traffic grows from about 1,357 to 1,857 events per second at 500 actions per second. The default of `-journal-events` rises from 4,096 to 8,192 so that the replay journal does not cover less time than today.

**Effect on the checkpoint.** `kafkalog.State` applies `level` events to a full book per symbol. A checkpoint then holds `hello`, `depth`, `bbo` and `book` per symbol, and last the `trade` events since the most recent `level` event of each symbol, each with its `prev` ([section 4](#4-derived-data)). The `tid` and `aid` in its `book` are those at that `level` event, so the trades that follow are not taken for duplicates. A checkpoint can fall in the middle of an action, and without those trades a restored gateway would send a wrong aggregate trade. One checkpoint record must stay below Kafka's default limit of 1,000,012 bytes, which is about 50,000 levels before compression. Kafka refuses a larger one. The bridge then logs an error and counts it in the metric `lfbridge_checkpoints_too_large_total`. It tries again with each later checkpoint, so a higher limit takes effect without a restart. The same limit applies to a `book` event in the log. This version therefore supports up to about 50,000 levels per symbol. A larger book would stop the recording. A gateway that finds no newer checkpoint reads more of the log at its start. The operator must raise `max.message.bytes` of the topic before Kafka deletes the records after the last checkpoint, because the next start of the bridge would then end the source. A checkpoint without events (the bridge is disconnected) becomes a valid start for a gateway that has no state yet: it reads on from the checkpoint's offset and waits for a `hello`. Today it reads the log from the beginning. The BTC-USD books of the runs in this document ended with 17 to 30 levels.

**Upgrade order.** Kafka settings, ClickHouse migration ([section 4](#4-derived-data)), bridge, engine, gateways. The settings are `KAFKA_LOG_FLUSH_INTERVAL_MESSAGES` = 1 and `KAFKA_LOG_DIRS` = `/var/lib/kafka/data`. They come first, because the log takes its source only from the first `hello`, and only if the check of the broker passes. The new directory is empty, so the log starts again. The older history of `/v1` stays in ClickHouse. The bridge comes before the engine, because an old bridge would record trades with IDs and write checkpoints without `last_trade`. A new gateway would then not look for these trades. An old gateway ignores the new checkpoint entries. A new gateway serves `/v1` from an old log and answers the new endpoints with 503 until the log contains a `book`. Before the first start of the new engine, the operator runs the setup command and gives the gateways the source ([section 2](#new-deployment)). A log from before the upgrade has no `max_id` and no source, so the bridge accepts the new engine and the log takes its source. If the operator keeps such a log, its checkpoint names no topic. The first start of the new bridge then reads every record that Kafka still has, and records nothing until it has finished. A log on a cluster with several brokers or replicas gets no source. `/v1` works there as before, and the new endpoints need a deployment with one broker. After a rollback to an old bridge, the newest records of the log have no source. The next upgrade is then a new deployment. If the operator keeps the log instead, the new bridge finds the IDs from before the rollback and refuses the old engine, so `/v1` gets no events until the new engine runs.

**Rejected.**

- *Raise `kDepthLevels`.* Each change would send the whole book again, and any fixed number still hides levels.
- *Let each gateway rebuild the book and count trades from `order` and `trade` events.* A gateway that starts from a checkpoint would count from another point and assign other IDs.
- *Give `level` no `seq`.* It would stay invisible to `/v1`, but gateways would lose the check that finds a missing record in the log.
- *A second Kafka topic for the new events.* The order between trades and book changes would be lost.

## 2. IDs

**Decision.** Per symbol, the depth update ID `u`, the trade ID `tid` and the aggregate trade ID `aid` all start at `id_base`, and each rises by one per item. The first item of a run gets `id_base` + 1. `id_base` is the engine's start time in Unix microseconds, or the number after the highest one that an earlier run was allowed to use if that is larger. The engine keeps the highest allowed number in a file. `lastUpdateId`, `U`, `u`, `t`, `a`, `f` and `l` in the API are these numbers without conversion.

A restart uses only what the ID file or the log proves. The clock, the output of a program and the memory of an operator prove nothing. If a program finds that the proof is lost, the service does not come back on its address. It refuses to start or answers 503, and the operator opens a [new deployment](#new-deployment) on a new address. The disadvantage is plain: after such a loss every client must change the address. With `-kafka`, the proof also needs a Kafka with exactly one broker, which is a [single point of failure](#7-several-gateways), and the setting `flush.messages` = 1, which must not change during the whole life of the deployment ([condition](#conditions)). The table [What each restart relies on](#what-each-restart-relies-on) lists all cases, and [What proves each value](#what-proves-each-value) lists every value that a program trusts.

**Guarantee.** It holds only while the operator keeps the [conditions](#conditions). With `-kafka`, one of them is that `flush.messages` stays 1 for the whole life of the deployment. If somebody changes this setting, even for a short time, and the host of Kafka crashes, a trade that a client has already seen can be lost, and a later answer can carry a lower ID with status 200.

- On one connection, the IDs of a stream never go down.
- After a client has received an ID from the new endpoints of any gateway, no gateway answers a later request there as if that ID did not exist yet. The first event of a new connection or subscription, and the newest item of an answer about the current state, never have a lower `u`, `lastUpdateId`, `t` or `a`. Pages of past trades contain lower IDs, of course, and a batch may begin (`U`) below the client's snapshot, as the documented procedure expects. A gateway that cannot give such an answer yet answers 503. An empty list would also deny an ID that the client has seen. IDs from `/v1` are outside the guarantee, because `/v1` shows a trade before its action has ended.
- One ID has one meaning. The same `u` is the same book on every gateway, and the same depth batch has the same `U`, `u`, `E` and levels. Only a 10 ms batch of SBE can be divided on one gateway and not on another (gateway rule 5). The same trade or aggregate trade is equal on every gateway, from memory and from history.

Two connections that are open at the same time can be at different points of the stream. No rule covers the order between them.

**Why.**

- *Two records prevent a step back.* The ID file holds a limit that no ID has passed. An update of the file that stops in the middle leaves the old or the new limit, and a damaged file is never used. With `-kafka` and under the [conditions](#conditions), the log holds every ID that a client can have seen, so the bridge can also check a run whose ID file is new. The clock is no such record. It keeps the numbers near the time and gives a new deployment its first number.
- *They stay below 2^53.* Unix time in microseconds is about 1.8 × 10^15 today and reaches 2^53 in the year 2255.
- *They are equal on every gateway*, because only the engine assigns them.

IDs are not contiguous across a restart. They jump forward. A client pages with `fromId` as "this ID or later", so a jump skips nothing that exists. The trade count of a ticker is a real count, not `lastId - firstId + 1`.

### Rules for the engine

1. **Run.** Each `hello` carries `run`, 16 random hex digits chosen when the process starts, `id_base`, and `last_id`, the highest ID of any kind that the process has used. A new connection to the same process shows the same `run`. A restart shows another one. With an ID file, `hello` also carries the `source` from the file.
2. **ID file.** With `--id-file PATH`, the engine keeps its limit in a file. The limit is the highest ID that it may use. At its start the engine reads the limit, takes `id_base` = max(clock, limit + 1) and stores `id_base` + 1,000,000 as the new limit. It sends its first event only after the new limit is confirmed. When fewer than 500,000 IDs are left, it raises the limit by 1,000,000 in the same way. It never assigns an ID above the confirmed limit.
    - *Setup.* `liquiflow-engine --id-file PATH --id-file-create kafka` creates the file with the limit 0 and a new source: the letter `k` and 15 random hex digits. With `connect` instead of `kafka` the letter is `c`. It prints the source and exits without starting the engine. If a valid file exists, it only prints the source of that file. It never replaces a damaged one. No other command creates the file, so an automatic restart cannot do it after a loss.
    - *Content.* The file is one line of 46 bytes, for example `v1 1798074020999999 k5f0c91d27ab3e84 7325323b` and a newline: the limit with 16 digits, the source, and the CRC-32 of zlib over the 36 bytes before the third space. The engine accepts nothing else. It never uses the number of a line whose checksum is wrong.
    - *Unused file.* The limit 0 says that no consumer has received an ID of this source. While the file says 0, the engine keeps its limit in memory only. It stores the limit before the first consumer gets its first event. Only the `hello` of this one connection says `"unused":true`.
    - *Update.* The engine never changes the file in place. It writes a new file `PATH.tmp`, which replaces one that an earlier stop has left, syncs it, renames it to `PATH` and syncs the directory. The new limit is confirmed when all four steps have succeeded. Until then the old limit applies. On macOS a sync is `fcntl(F_FULLFSYNC)`, because `fsync` can leave the data in the cache of the drive there.
    - *Stop in the middle.* After a kill or a power loss, the next start finds the complete old line or the complete new line. Both are high enough, because the engine has used no ID above the old limit. The engine never reads `PATH.tmp`. The setup writes the file in the same four steps. If it stops, there may be no file, and the operator repeats it.
    - *Failed step.* The new limit is not confirmed. At its start the engine then exits before it sends anything. Later it continues below the old limit and repeats all four steps once per second with a new file. It does not repeat only the sync, because the kernel may have dropped the data and would then report success. It exits with an error before the first action that could pass the old limit. An action uses at most one `u`, and at most one `tid` and one `aid` per resting order of its symbol. An engine that only paused would still send heartbeats and look like a quiet market.
    - *File system.* The engine and the setup command ask the system for the type of the file system that holds the directory. On macOS this is `statfs`. On Linux it is the name in `/proc/self/mountinfo`, because `statfs` reports the same number for ext2, ext3 and ext4. They accept ext4, XFS and APFS, which keep what they have synced and replace a name in one step. With any other type the engine does not start. This refuses a network file system, a directory of macOS that is mounted into a container, and a container without a volume.
    - *Lock.* The engine locks `PATH.lock` before it reads the file or opens its socket, and holds the lock until it ends. A second engine with the same path does not start, and it does not touch the socket of the first one. `PATH.lock` is never renamed or removed. A lock on `PATH` itself would be lost with the first rename.
3. **Missing or damaged file.** The engine does not start if the file is missing, cannot be read, has any other content or is a symbolic link. A rename would replace the link and not the file behind it. Nothing else replaces the limit: not the clock, not the earlier output of the engine and not a number that nobody can check.
    - *`-connect`.* The limit was recorded nowhere else, so the address is lost with the file. The operator opens a [new deployment](#new-deployment) on a new address. The gateway of the old address refuses the new engine, because the setup has made another source.
    - *`-kafka`.* Under the [conditions](#conditions), the log proves the highest ID. The operator removes what is left of the file, runs the setup command and starts the engine, and the bridge compares the new run with the log. If the bridge refuses it, the operator starts the engine with `--id-base` and the number that the bridge has logged, `max_id` + 1. The engine then starts at max(clock, N, limit + 1). The bridge checks this run as well, so a number that is too low does no harm. The flag only raises `id_base` and may stay in the start command. The log keeps its source, so the `-source` of the gateways does not change. In `-connect` mode nobody could check the number, so the flag has no use there. If the log is gone too, only a new deployment is left.
    - *A copy.* An ID file from a backup or a snapshot counts as lost. Its checksum is right, but nothing proves that it is the newest one, and the engine cannot see this. The directory of the file is therefore left out of backups and snapshots. After a restore the file is then missing, and the engine does not start.
4. **Largest ID.** The largest ID is 2^53 - 1 = 9,007,199,254,740,991. If a new limit would be higher, the engine does not start, or it finishes the current action and exits with an error. It never wraps around. The gateways then follow rule 7 below. Only a clock after the year 2255 or a wrong `--id-base` can cause this, because the remaining 7.2 × 10^15 IDs last 1.4 million years at 166 per second. Clients cannot accept lower numbers, so the way out is a [new deployment](#new-deployment).
5. **Without `--id-file`**, IDs start at the clock, `hello` has no `source`, and rule 7 does not apply.
6. **Time.** `ts` never goes down. It is a monotonic clock plus an offset. The offset makes `ts` equal to the clock when the engine starts. Later the offset only rises, when the clock is ahead of `ts`, for example after the machine was asleep. A clock that is set back while the engine runs therefore has no effect until the next start. With `--time-base T` the engine starts at max(clock, T).
7. **One consumer with `-connect`.** If the source begins with `c`, the engine serves one consumer at a time. It closes any other connection before the `hello`. After a connection has ended, it accepts the next one only when the consumer has closed its side too. A gateway does this only after it has stopped answering (gateway rule 7). Two gateways can therefore not read from one engine at the same time. If a gateway or its machine hangs and never closes its side, the engine accepts nobody. The operator then ends the old gateway and restarts the engine.

### New deployment

A deployment is one ID file, with `-kafka` also one log, and the addresses that clients use for it. The random source ties them together, and each part names it.

| Part | Where the source is |
|---|---|
| ID file, engine | in the line, and in `hello` |
| Log | in a header `source` on every record, and in each checkpoint |
| ClickHouse | in a column `source` of `md.trades` and `md.klines_1m` |
| Address | in the flag `-source` of each of its gateways |

The first letter of the source fixes the mode. A gateway with `-connect` does not start with a `-source` that begins with `k`, and one with `-kafka` does not start with `c`. The bridge never gives a log a source that begins with `c`. An address therefore cannot change between the modes. A gateway in `-connect` mode shows IDs that the log does not have yet, and trades that the log may never get.

1. The operator stops the engine and the bridge, removes an ID file that is still there, and runs the setup command for the mode of the new address. It prints the new source.
2. With `-kafka`, the operator deletes the topics of the log and of the checkpoints, or starts a new broker. The bridge creates the topics again when it starts, and ClickHouse keeps its settings. The bridge must be the first consumer of the engine, because only the first one sees that the source is unused. Otherwise the log gets no source, and the operator repeats the setup.
3. The operator starts the gateways with `-source` and this value on an address that no client has used with another source, and gives this address to the clients.

After a loss, the old gateways may keep running with the old `-source`. They refuse the new source and answer 503. A client starts at the new address with a new snapshot. The trades of the old deployment are not available there.

`-source any` accepts every engine and every log, also without a source. It is for local trials and for recorded `-stdin` input, and the guarantee does not hold with it. The check of the Kafka broker applies with `any` as well. The gateway then takes the source of the newest `hello`, also an empty one, for its queries to ClickHouse. With `-stdin`, the new endpoints accept only `any`, because a recording contains the source of its engine and can be played again. The compose file runs the setup command in a one-shot service before the engine and uses `any` unless `LIQUIFLOW_SOURCE` is set, so a local trial still needs one command. Whoever deletes the volumes of such a trial must also restart its clients. If `LIQUIFLOW_SOURCE` is set, the service is safe as well: after a loss it makes another source, which the bridge or the gateways check.

### One Kafka broker

**Decision.** With `-kafka`, this version supports exactly one Kafka broker, which is also the only controller. Both topics have one partition with one replica. The compose file already runs Kafka in this way. The bridge and the gateways check the broker and the replica and refuse everything else. They do not check the controller. It holds no part of the log, and the metadata names [any live broker](https://github.com/apache/kafka/blob/4.1.0/core/src/main/scala/kafka/server/KafkaApis.scala#L982) in this field. This is an assumption of this version. Support for several brokers can be added later without a change of the IDs or of the API.

**Why.** A gateway trusts the end of the log that Kafka reports (gateway rule 6). In a cluster with several brokers, a leader that is cut off from the others still answers, and its old end looks like any other. In a trial with Kafka 4.1.0 and two brokers, the new leader reported the end 74 and the old one 73. The old one still did so 12 seconds later. If a partition has only one replica, no other broker can have a newer end.

**The check.** A program asks the broker for the end of the log and then for the metadata of both topics. It asks the broker directly. The metadata that the Kafka library keeps can be 5 seconds old, and `kadm` uses it by default. The check passes only if all of this is true:

1. Kafka lists exactly one broker.
2. Each of the two topics has one partition with one replica, and the broker from point 1 holds it.
3. The IDs of the cluster, the broker and the two topics are the same as in the first complete answer after the start of the program.
4. The setting `flush.messages` of both topics is 1. The programs read it at their start, after each new connection to Kafka and once per second. This finds a wrong setting. It proves nothing about the records between two readings, so the setting is also a [condition](#conditions).
5. For a gateway only: the last record below the end was stored under the present leader epoch. This is a number that Kafka raises with each restart of the broker and stores with each record. The [reason](#is-each-record-on-the-disk) is below. If the log has no record, the end is not proven.

The number of brokers alone is not enough. The metadata lists [every assigned replica](https://github.com/apache/kafka/blob/4.1.0/core/src/main/scala/kafka/server/metadata/KRaftMetadataCache.scala#L58-L68), also one that does not answer. In the trial, the old leader still listed two brokers and two replicas while it was cut off. After the other broker had been stopped, Kafka listed one broker but still two replicas. A second broker without a replica does no harm yet, but the partition could move to it.

An answer without a broker, without a leader or with an error code is not a complete answer. It does not mean that something has changed. A broker that is stopped in the normal way gives such an answer first. In a trial, its metadata showed no leader, and at the end no broker either, for up to 90 ms before it ended. If this counted as a change, each restart of Kafka could cost the address.

| | Gateway | Bridge |
|---|---|---|
| When it checks | At its start, after each new connection to Kafka, and with each question for the end of the log (rules 6 and 7). Point 4 uses the last reading. After a new connection it reads the records up to the end, but it applies and sends none of them until the check has passed. If the connection ends before that, it drops them and later reads again from its position. | At its start, after each new connection to Kafka before it writes to it, with each question about the log, once per second, and before each `hello`. Point 4 uses the last reading. |
| Points 1 to 4: Kafka shows something else, such as two replicas or another ID | It [refuses at once](#rules-for-a-gateway) (rule 7) until it is restarted. After a change of `flush.messages`, a restart does not bring the guarantee back ([condition](#conditions)). | The log loses its source, or does not get one. |
| Point 5: the last record is older than the last restart of the broker | It refuses at once until the next record arrives. The bridge writes at least 10 records per second. | It writes no checkpoint until Kafka has acknowledged a record on this connection. |
| An error, or no complete answer within 1 second | The end is not proven. It refuses at once until the next complete answer. | It hands over no record until the next complete answer. The log keeps its source. |

**The place of the log.** Point 3 says nothing to a program that starts after a change. The bridge therefore writes the IDs of the cluster, the broker and the events topic into headers of each `hello` and into each checkpoint. A `hello` or checkpoint that names another place than Kafka shows now counts as one without a source. Kafka gives each topic a random ID, so this also notices a topic that was created again. A checkpoint without a source names the place as well, because its offset counts only in that topic.

#### Is each record on the disk?

A crash of the host must not remove a record that somebody has read. With one replica and a `flush.messages` that has always been 1, this is true as long as the process of the broker runs, but not right after a restart. No program can prove that the setting has always been 1. It is a [condition](#conditions), and this part relies on it. The documentation of the setting promises only the sync, so the rest was read in the source of Kafka 4.1.0, the version in the compose file.

- *When the running broker appends a record while the setting is 1*, a consumer can read this record only after the broker has synced it. The broker appends a batch and syncs it [under one lock](https://github.com/apache/kafka/blob/4.1.0/storage/src/main/java/org/apache/kafka/storage/internals/log/UnifiedLog.java#L1224-L1248). It raises the limit for consumers [after that, under the same lock](https://github.com/apache/kafka/blob/4.1.0/storage/src/main/java/org/apache/kafka/storage/internals/log/UnifiedLog.java#L567-L580), and the end that it reports [is this limit](https://github.com/apache/kafka/blob/4.1.0/core/src/main/scala/kafka/cluster/Partition.scala#L1577-L1609).
- *After the process was killed*, the broker keeps every complete batch that it finds in its files, [without a new sync](https://github.com/apache/kafka/blob/4.1.0/storage/src/main/java/org/apache/kafka/storage/internals/log/LogSegment.java#L478-L512), and [raises the limit to the end of the log](https://github.com/apache/kafka/blob/4.1.0/core/src/main/scala/kafka/cluster/Partition.scala#L821-L822). The last batches may exist only in the memory of the host. If the host then stops as well, they are gone, although consumers could read them.
- *While the setting has another value*, the broker does not sync after each record, and consumers can read records that are not synced. Kafka [uses a changed value at once](https://github.com/apache/kafka/blob/4.1.0/storage/src/main/java/org/apache/kafka/storage/internals/log/LocalLog.java#L220-L222). After a change back to 1, these records stay unsynced until the next record arrives. No rule covers them. The condition excludes this case.

Point 5 covers the second case. A record with the present leader epoch was appended by the running process, so under the condition it is synced. This sync also stores everything before it, because the broker syncs the log from the point up to which it knows that all is stored. A crash of the host can lose the newest metadata, and Kafka then uses an epoch a second time. This does no harm, because everything that can be read after such a crash comes from the disk. Kafka takes the leadership away when the broker stops, and [when a new process of the broker registers](https://github.com/apache/kafka/blob/4.1.0/metadata/src/main/java/org/apache/kafka/controller/ClusterControlManager.java#L432-L436). Each change of the leader raises the epoch. In a trial it rose after a kill, after a normal stop and after `docker restart`. Without point 5, a gateway could answer with trade 1,798,070,414,300,154 from the memory of the host, and after the crash with 1,798,070,414,300,151 as the newest one.

The bridge does not need point 5, because a `max_id` that is too high does no harm. If the host crashes before the next record, the bridge gets a new connection and rebuilds its state from what is left. Under the condition, no client and no checkpoint has seen the lost records, so the log keeps its source. Whoever changes the version of Kafka must check this part again.

#### Settings and tests

`EnsureTopics` will create both topics with the replication factor 1 instead of the default of the broker. The compose file gets three new settings for Kafka. `KAFKA_LOG_FLUSH_INTERVAL_MESSAGES` = 1 is the default of the topic setting `flush.messages`. Nobody changes it later or gives a topic a value of its own ([condition](#conditions)). `KAFKA_LOG_DIRS` = `/var/lib/kafka/data` puts the log on the named volume. `KAFKA_RESTART` belongs to the [condition](#conditions) for the disk. In a short trial with 3,000 records in 3 seconds, the broker synced about 1,190 times instead of 12, and the median time of an acknowledgement stayed at 1 ms.

The `engine` and `market` work items turn the table below into tests with a fake source of metadata and offsets. No real cluster is needed. `kfake`, which the present tests use, can add and remove brokers, move partitions and replace single answers. It does not know `flush.messages`, so case i needs a replaced answer. The hook `OnBrokerConnect` of `kgo` reports each attempt to connect. The first connections have a negative number instead of the ID of the broker.

| Case | Expected |
|---|---|
| a. An old leader reports a well-formed lower end, and its metadata shows two replicas. | 503 at once, although the last check was 2 seconds ago |
| b. The metadata shows two brokers, or one broker and two replicas. | Gateway: 503 at once. Bridge: the log gets no source. |
| c. The ID of the broker, the cluster or a topic changes while the gateway runs. | 503 until the gateway is restarted |
| d. There is one broker. | A normal answer after everything below the end has been applied |
| e. Kafka does not answer for 1 second and then answers completely. | The streams are closed with 1012, requests get 503, then normal service. The log keeps its source. |
| f. A gateway starts after the ID of the broker has changed. | 503, because the `hello` names another broker |
| g. The log has lost its last records and has grown to the old length again. | 503 (gateway rule 4) |
| h. A gateway restarts, and the newest records have no source. | 503 at once, without a wait for the age limit |
| i. A reading shows that `flush.messages` is not 1. | Gateway: 503. Bridge: the log gets no source. |
| j. The last record has an older leader epoch than the metadata shows. | Gateway: 503 at once. After the next record a normal answer, without a restart of the gateway |
| k. The metadata shows no leader, or no broker, and later the same broker again. | As case e |
| l. A gateway stands still while Kafka is killed and starts again. The log then has one more record, which is not synced, and Kafka loses it before the next one. | The gateway sends nothing of this record. It goes on with the next record, without a restart. The log keeps its source. |
| m. A gateway asks at position 4,990. Kafka reads the end 5,000. The gateway has applied 5,001 records when the answer arrives. | A normal answer, because 5,000 is not lower than 4,990 |

### Rules for the bridge

Each checkpoint stores `run`, `max_id`, `max_ts`, the source, the place of the log ([One Kafka broker](#one-kafka-broker)), one `last_trade` per symbol ([section 4](#4-derived-data)), and `base`, `quote`, `px_dec` and `qty_dec` of every symbol that the source has ever had. `max_id` is the highest ID of any kind and any symbol in the log, including `id_base`. `max_ts` is the newest `ts` in the log. A disconnect marker, a `hello` and a restart of the bridge do not clear them, and a `hello` that the table below refuses does not change them. Every other record of the log counts for them, also behind such a `hello` or with an older epoch, because an earlier version of the bridge can have recorded it. Today a marker empties the whole checkpoint. The other content of a checkpoint follows the rules for a gateway below, so it equals the state of a gateway after the same record. On start, after a failed write and after each new connection to Kafka, the bridge rebuilds this state from the latest checkpoint and the records after it, before it accepts a `hello`. It writes the next checkpoint only after Kafka has acknowledged that `hello`. After a failed write it hands over no further record of this connection. It waits until Kafka has acknowledged or refused everything that it has sent, and then rebuilds. The epoch of a new connection is higher than every epoch that it has found there. A record whose write failed still counts for `run`, `max_id` and `max_ts`, because Kafka may have stored it after all.

On each connection the bridge checks the `hello` against this table before it writes anything. One row that says "refused" is enough to refuse. It then writes the `hello` and waits until Kafka has acknowledged it before it writes the rest. No record of a run is therefore in the log without its `hello`.

| `hello` | Decision |
|---|---|
| Same `run` as the log, `last_id` equal to `max_id` or higher | Accepted. The process has only counted on. |
| Same `run`, `last_id` lower than `max_id` | Refused. The process was set back, for example with a snapshot of its virtual machine. The bridge keeps refusing this `run` until one of the two restarts, also after it has counted past `max_id`. |
| Another `run`, `id_base` higher than `max_id` | Accepted. Every ID of the new run is higher than every old one. |
| Another `run`, `id_base` equal to `max_id` or lower | Refused |
| An ID above 2^53 - 1, here or in a later event | Refused |
| Any `run`, `ts` lower than `max_ts` | Refused. The clock was set back. |
| The log has a source, and `base`, `quote`, `px_dec` or `qty_dec` of a symbol differs from an earlier `hello` of this source | Refused. IDs that clients have seen would stand for other prices, and an open book would be wrong without a sign. |
| No `run` (an engine from before the upgrade) | Accepted only while the log has no `max_id` |
| The log has a `max_id`, but its beginning with the `run` was deleted, and there is no checkpoint | Accepted if `id_base` is higher than `max_id`, or if `last_id` is not lower. The second case can be the process that has written the log. Such a log has no source. |

A log without `max_id` has nothing to compare with, and the bridge accepts the run. This proves nothing, so the source decides what clients get to see.

- *The log takes a source* when it has none and the bridge accepts a `hello` with `"unused":true`. Nobody has received an ID of this source yet, so nothing can be missing.
- *The log keeps its source* when the engine gets a new ID file. `max_id` proves that the IDs go on.
- *The log gets no source* from an ID file that was used before. If the topic was deleted, the ID file still proves the IDs. Nothing proves which trades the clients have seen, and a gateway would answer with an empty list. The bridge records the run without a source. `/v1` works as before, and the new endpoints answer 503.
- *The log loses its source* when the bridge finds a sign that it may not know every record since the source began. The bridge then writes a checkpoint without a source at once, before it reads the log again, so a crash cannot make it forget what it has noticed. If Kafka does not take this checkpoint, the bridge writes it before the next `hello`. After that it connects to the engine again and records the run without a source. Only `run`, `max_id` and `max_ts` stay. There are four cases:
    - When the bridge rebuilds its state, it does not find the latest checkpoint and every record after it. The checkpoint must be from this topic. Its offset is that of the last record in it. The record must be below the end of the log, and the log must begin at the next offset or earlier. Without a checkpoint, the log must begin with a `hello` at offset 0. A log that has never had a record passes as well.
    - Kafka acknowledges a record at an offset that is not higher than every offset that it has acknowledged to this process before.
    - The newest `hello` or checkpoint names another place. The cluster or the broker is another one, or the topic was created again.
    - The check of the broker shows something else than one broker with the only replica, or another value of `flush.messages`.
- The source of a log is that of its latest checkpoint, or of the newest record after it. A checkpoint without a source therefore ends the source of the records before it. If the first `hello` of a new source is refused or not stored, the log stays without one, because the next `hello` is not `unused`. No client of this log has received anything then. The operator removes the ID file and repeats the setup.

The bridge connects to the engine only after Kafka has given a complete answer and the state is rebuilt. Otherwise the first `hello` of a new source could be lost while Kafka is not ready. If the answer shows something else than the one broker, the bridge still connects and records the run without a source, so `/v1` works. For the rebuild, it reads the latest checkpoint first and asks for the start and the end of the log after that. It keeps asking while it reads. As long as this connection lasts, Kafka has not restarted, so the connection for writing may open after the rebuild. A checkpoint is from this log only if it names the ID of the present events topic and its offset fits. The offset alone proves nothing, because a new topic can already have a record there. From any other checkpoint, also from one that names no topic, the bridge takes only `run`, `max_id`, `max_ts` and the epoch. It then reads every record that the log still has, and replaces the checkpoint before it connects to the engine. Otherwise the new log could grow past the old offset, and the next rebuild would skip the records before it. If the topic is created again while the bridge runs, the bridge notices this at the latest before it writes the next `hello`, and rebuilds its state first.

The check uses `id_base` and not the `u` of the new book. A new run that started too low would otherwise be accepted as soon as it had counted up to the old `u`, and one `u` would stand for two books.

The check of `ts` keeps the log in the order of time. A trade with an older `ts` would fall into a bar that is already closed, and a request by time would miss it.

Records of an earlier bridge can become visible late. Before its first write the bridge therefore waits 1 second, so that Kafka can finish the last request of the old process. When Kafka has acknowledged the `hello`, the bridge knows its offset. If the log has records before it that the bridge does not know, the bridge reads them, applies them to its state and checks the `hello` again. If one of them has an epoch that is not lower than that of the `hello`, the bridge rebuilds its state and starts again with a higher epoch. A record of an older epoch behind the `hello` counts for `max_id` and `max_ts`, and otherwise for nobody (gateway rule 3). The offsets of the acknowledged records must follow each other without a gap. A gap means that another process writes to the topic. The bridge logs this and does the same as after a failed write. From a failed write until the rebuild has ended, the bridge writes no checkpoint. Otherwise `last_trade` could miss a recorded trade, and a gateway that starts from this checkpoint would not know the trade.

When the bridge refuses an engine, it writes nothing more, not even a disconnect marker. Only a `hello` that fails the second check is already in the log. No event of its run follows, so it does no harm. It logs `max_id` and `max_ts` and retries, so a clock that is a few seconds back needs no operator. Only the first `hello` of a new source cannot be repeated. Gateways on the log, `/v1` included, stay unready meanwhile, as in any outage of the bridge. If the names or decimals of a symbol differ, the operator starts the earlier version of the engine again, or opens a new deployment for the new values. Otherwise the operator corrects the clock and restarts the engine, after a lost or damaged ID file with `--id-base` set to `max_id` + 1. If the log itself is ahead, because an earlier clock was wrong, the operator sets `--time-base` to `max_ts`. The engine's time then runs ahead of the clock. Each later start needs the flag again, with the `max_ts` of that moment, until the clock has passed `max_ts`. An automatic restart repeats the old value, and the bridge refuses the engine until the operator has updated it.

### Rules for a gateway

1. **Start of an engine.** A `hello` without `"snapshot":true` means that every book is empty at `id_base`. It takes the place of the `book` events that rule 3 waits for.
2. **No way back.** A gateway uses only events of the source in its flag `-source`. It takes the source from the record header, or in `-connect` mode from `hello`. With Kafka it also compares the place in each `hello` and checkpoint with the one that Kafka shows ([One Kafka broker](#one-kafka-broker)). Without the flag it uses no event. For each `hello` it also repeats the bridge's check of the IDs, but not of `ts`. It compares with the `run` and the highest ID of the events that it has used and of the checkpoint that it has restored. A refused `hello` and a new connection change neither. If a check fails, or if a record has another source or none, the gateway uses no event from there on and refuses at once (rule 7). A record of an older epoch does not count here, because rule 3 ignores it. It must not wait for the age limit. A log can lose its source because Kafka has lost records, and a gateway that has just started then knows less than a client has seen. Only a `hello` that passes all checks ends this state. This concerns only the new endpoints. `/v1` does not look at the source. It still ignores a checkpoint that names another topic than Kafka shows, and then reads the log from its beginning.
3. **Merge.** When the log itself has a hole, all gateways miss the same events. A hole is a disconnect marker, a missing `seq`, a new epoch, or a `level` whose `u` is not one higher than the book's. The last case matters because snapshot events reuse a `seq`, so a lost `book` leaves no gap in `seq`. A record whose epoch is older than that of the newest `hello` is ignored and is no hole. A running gateway waits in the hole for the next `hello` and restores no checkpoint. After the `hello` it uses no `level` of a symbol until the symbol's `book` has arrived. Trades are complete without a book, so rule 8 applies to them in a hole as well. The hole ends the open depth batch. The gateway then compares its old book with the new `book` event and publishes the difference at once as a batch of its own, with `U` = `u` of the old book + 1 and `u` = the new `u`. If no ID was used in between, there is nothing to send. Clients continue without a resync.
4. **Restart.** When only this gateway missed events, it closes every stream connection of the new endpoints with code 1012 and starts from the new state. This happens when it restores a later checkpoint or skips offsets, and when its connection to the engine ends in `-connect` mode. Another gateway may have shown a client a state from inside the hole, so a merge would not be safe. A gateway that keeps running also notices when Kafka has lost records that it has applied. The end that Kafka reports must never be lower than the position that the gateway had when it sent the question, or than an end that had passed the check by then. The position at the arrival of the answer proves nothing, because newer records can arrive before the answer. After each new connection to Kafka, the gateway also reads the last record again that it has applied. A comparison of the ends is not enough, because the log can have grown to the old length again. If the end is lower, or if this offset has no record or another one, the gateway refuses at once until it is restarted, whatever the next `hello` says. Only a log that begins exactly at the next offset is no loss, because Kafka deletes old records from the beginning of the log. On its start, a gateway reads the latest checkpoint first and asks for the start and the end of the log after that. If the offset of the checkpoint is not below the end, if it names another place, or if the log begins later than at the next offset, the gateway does not use the checkpoint and answers 503. It looks for a new checkpoint once per second, because only the bridge can write one that fits, and does so within one checkpoint interval after it has started to record. The gateway does not read such a log from its beginning instead. It would then not know the highest ID and the last trade of the records that are missing. It waits in the same way if more than 100,000 records follow the checkpoint, or if the log has more than that and no checkpoint, because it holds all of them in memory until the check of the broker has passed. At 1,860 events per second this is the log of 54 seconds, and the bridge writes a checkpoint every 10 seconds. A running gateway that is further behind than that starts again as well. Without any checkpoint, it reads the log from its beginning and starts at the first `hello` ([section 4](#4-derived-data)). When a running gateway starts again in this way, it checks each `hello` from that record on. The highest ID that it had must then be back when it has reached the end. If it is not, Kafka has lost records.
5. **Common batches.** A depth batch ends at the first event in the log whose engine `ts` lies in another window than the `ts` before it. The window number is `ts` divided by the length of the window (10 ms, 50 ms, 100 ms or 1 second), rounded down. In the JSON streams (100 ms and 1 second) the gateway's own timer has no part in it, so all gateways cut at the same record. In a quiet market the heartbeat ends the last batch, at most 100 ms late. A gateway that restored its state takes the window of the first record it reads as the open one. It begins to serve when the next 1-second window starts, because its first batch is incomplete.
    - *Short windows.* The SBE streams have windows of 10 ms and 50 ms. These are shorter than the 100 ms between two heartbeats, so in a quiet market a heartbeat would end them too late. They end at the same records as on every other gateway, and also by the gateway's clock. The gateway adds the time since the newest event arrived to the `ts` of this event, and ends a window 5 ms after its end.
    - *Late records.* A record that reaches the gateway more than 5 ms late can miss the batch of its window. It then goes into another batch, which ends at the same record as on every other gateway. One gateway can therefore send two 10 ms batches where another sends one. The update IDs still have no gap, and the book after the second batch is the same. A client notices nothing, because each connection begins with a new snapshot.
6. **Read to the end first.** Before a gateway answers a request for market data, accepts a stream connection or confirms a `SUBSCRIBE`, it asks Kafka for the end of the log. It sends this question after the request has arrived, checks the broker with it ([One Kafka broker](#one-kafka-broker)), and waits until it has applied every record below the answer. The leader epoch of the last one completes the check. While the connection lasts, the broker is still the process that the gateway has checked, and with `flush.messages` = 1 that process shows no record before its sync. The gateway can therefore send live events between two questions. It would not see a change of the setting between two readings, so this relies on the [condition](#conditions). If the check does not pass, the end is not proven, and the gateway refuses at once. All gateways read from the same broker, and under the conditions its log never loses a record that a gateway has sent. What a client has seen is therefore below the end, so this gateway now has it too. A record counts as applied when everything it causes has been queued for all subscribers. Queries show a trade only after that, and timed streams (klines, tickers, average price) take their values and publish them on the goroutine of the feed, before the next event is applied. One question serves all requests that arrived before it was sent, and a new one starts at most every 5 ms. A request that waits longer than 1 second gets 503, a `SUBSCRIBE` gets an error reply.
7. **Freshness and refusal.** A gateway stops answering in two ways.
    - *Refuse at once.* All new endpoints stop in the same moment. Requests and upgrades get 503, a `SUBSCRIBE` gets an error reply, all stream connections are closed with 1012, `/readyz` answers 503, and the log says why. `/v1` goes on. The gateway does this when the end of the log is not proven, when it has refused a `hello` or a record, and when it notices that Kafka has lost records. In `-connect` mode it also does this when the connection to the engine ends. The end of a `-stdin` input does not count as such an end.
    - *Age limit.* An outage of the bridge or the engine alone does not make the state of the gateway wrong. It is still the newest one that any client has seen, so the gateway answers for a while. At least once per second, it asks for the end of the log and checks the broker. If the end has grown since the previous question and the gateway has applied everything below it, its data was current at the time of the previous question. The time since then is the data age. In `-connect` mode the data age is the time since the last event was read. While the gateway waits for a `hello` or for the `book` of any symbol, the data age keeps growing, whatever else the log contains. When it passes `-max-data-age` (5 seconds), the gateway closes every stream connection of the new endpoints with 1012 and answers their requests and upgrades with 503.
    - *Notes.* Only the gateway's own monotonic clock is used, so no clocks need to be synchronized. `/metrics` shows the age. It is the distance to the end of the log. The distance between the engine and the log is a metric of the bridge and is the same for all gateways. 0 turns the age limit off, for example for a finite `-stdin` input, but not the refusal at once.
8. **Trades.** A gateway publishes the trades of an action, and one aggregate per `aid`, when the action ends. The end is the next `level` of the symbol, a disconnect marker or a `hello`. A missing `seq` does not end it. The gateway also uses the trades and the ends of actions that the log contains between a missing `seq` and the next `hello`. ClickHouse stores the same trades, so an aggregate in memory equals the rows with its `aid`, and a restored gateway has the same trades as one that never stopped. ClickHouse stores a trade before its action has ended, so rule 10 limits what a query takes from it.
9. **Removed symbols.** When a new `hello` no longer lists a symbol, the gateway closes the connections that subscribe to it with 1012. Freshness is measured for the whole feed and would not notice. The same happens when the `hello` gives a symbol other steps or minimums. It is then a new symbol, and requests for its depth and best prices get 503 until its `book` has arrived.
10. **Complete trades or an error.** Rule 6 brings the gateway to the end of the log. It does not bring back the trades from before the gateway's start, because a checkpoint does not contain them. Two IDs per symbol therefore limit each answer about trades. P is the newest trade that the gateway has published. L is the ID after which the gateway has received every recorded trade itself. Normally this is the newest finished trade from before its start. P equals L until the gateway publishes a trade of its own.
    - *Upper limit.* The gateway reads P after the wait of rule 6. The answer contains or counts every recorded trade with a `tid` in the requested range up to P, and none above P. A row in ClickHouse above P belongs to an action that has not ended for this gateway, and its aggregate may still grow.
    - *Lower limit.* The memory holds every recorded trade from its oldest one to P. It gives up the trades of a whole aggregate at a time, so it never holds a part of one. ClickHouse supplies only trades that are older than the memory, and only as an unbroken chain. Each trade names the recorded trade before it (`prev`, [section 4](#4-derived-data)). The chain begins with the trade that the oldest one in the memory names, and it goes back to the first trade before the range. If a link is broken, ClickHouse is behind, has never read this part of the log, or Kafka did not store the trade. Trades would then be missing without a sign.
    - *One moment.* The gateway copies P and the needed part of the memory in one step, before it asks ClickHouse. Trades that leave the memory during the query are then still in the answer.
    - *Error.* If the gateway cannot get all trades that the answer needs, it answers with status 503 and code -1001. It never sends an empty or shortened list instead.
    - *Without history.* A gateway without ClickHouse answers a request for trades only if its own trades cover it. Its bars and windows are the one exception. They restore nothing and count from L on, so a 24-hour volume is too low until 24 hours have passed. The user guide says so. Before the first trade after L, the gateway answers 503.

    This rule applies to REST and the WebSocket API, to aggregates, to the last price and to every ticker, average price and kline. Depth, the best bid and ask, and live trade events do not wait for it. [Section 4](#4-derived-data) lists the answers for each situation.
11. **Feed time.** Bars, windows and the default end of a time range use the `ts` of the newest applied event, heartbeats included. They do not use the gateway's clock. At the same record, this time is the same on every gateway, and with Kafka it never goes back. A bar closes at the first event whose `ts` has reached the end of the bar. If a trade of the symbol still waits for the end of its action, the bar closes after that trade. The feed time also decides when a timed stream sends: at the first event of a new second. The heartbeats keep this going in a quiet market, at most 100 ms late. A timer of the gateway would send at other moments than those of the other gateways, and it would repeat old values with a new time while the feed stands still. With its own clock, a gateway would also close a bar before the last trades of the bar have arrived.

### Rule for a client

A new connection needs a new snapshot. This is step 3 of the documented order book procedure, and every close code in [section 7](#7-several-gateways) repeats it. The same holds after a new `SUBSCRIBE` to a depth stream. A client that keeps its old book across connections is outside the procedure and outside the guarantee. The same applies to a value that a client kept from `@bookTicker`, which sends the next change and not the current value, so the client asks REST for the current value after it has subscribed. The streams of all symbols (`!miniTicker@arr`, `!ticker_*@arr`) also send changes only. The partial depth streams send the best levels in every window, as Binance documents it, and the klines, tickers and average prices of one symbol send in every period, also if nothing has changed.

### Without Kafka

- One engine feeds one gateway. The engine refuses a second one (engine rule 7). Stop the old gateway before you start the new one. Several gateways behind a load balancer need `-kafka`, because there is no common log end to wait for.
- When the connection to the engine ends, the gateway first refuses at once, then closes its side, and then connects again. While one engine process runs, a second gateway can therefore not get newer data as long as the first one still answers with older data. A new engine process does not know the gateway of the old one, so one gateway for each address stays a [condition](#conditions).
- With one gateway, rule 6 holds by itself. The snapshot of a new engine connection is newer than everything the engine sent before. The lock of the ID file allows only one engine for each source.
- Each new engine connection starts without trades, because the snapshot contains none. L is then the `tid` and `aid` of the `book`, or `id_base` if the engine has just started. Requests for trades get 503 until there are as many trades after L as the request asks for (rule 10). An empty or short list would deny the trades that the gateway sent before its restart.
- `-clickhouse` serves only `/v1` in this mode. Its trades come from the log of a bridge, which this gateway does not read.
- The gateway answers the new endpoints only if `hello` has the source of its flag `-source`. An engine without an ID file has none, and an engine with a new ID file has another one. `/v1` is not affected.
- Requests for trades by time get 503. The ID file proves that the IDs of two runs are in order. Nothing proves the same for their times, because the clock may have been set back while the engine was stopped. For the same reason, bars and windows can show a time again that an earlier run already had. They contain only trades after L.

### What each restart relies on

A restart picks an ID, or answers with restored data, only with the evidence in this table. Where the log is the evidence, it counts only under the [conditions](#conditions), above all that `flush.messages` has always been 1. With `-source any` the table does not hold. In the compose file, the setup service creates a missing ID file. If `LIQUIFLOW_SOURCE` is set, the bridge or the gateways then refuse instead of the engine, because the file has another source.

| What restarts or is lost | What is picked or restored | Evidence | Without the evidence |
|---|---|---|---|
| Engine, ID file present | `id_base` | The limit in the file, which was confirmed before any ID above the old one was sent | The engine does not start. |
| Engine, first start after the setup | `id_base` from the clock | The limit 0: nobody has received an ID of this source. | The gateways of another address refuse the source. If a log keeps its own source, its `max_id` is the evidence. |
| ID file lost or damaged, `-connect` | nothing | none | The engine does not start. New deployment. |
| An older copy of the ID file comes back, `-connect` | nothing | none, and the engine cannot notice it | The file is in no backup ([condition](#conditions)). After a restore it is missing, and the engine does not start. |
| ID file lost or damaged, `-kafka` | `id_base` | `max_id` in the log. The bridge has read the log to the end that the only broker reports, and compares. | The bridge refuses the run. |
| ID file and log lost | nothing | none | The log has another source, and the old address answers 503. New deployment. |
| Log lost, ID file present | nothing | The file proves the IDs, but nothing proves which trades clients have seen. | The log gets no source, and the address answers 503. New deployment. |
| The engine's machine is set back to a snapshot with its memory | nothing | none. The process can count past the highest known ID before a consumer looks. | This must not happen ([condition](#conditions)). As a help, a bridge or gateway that still knows a higher ID refuses the run. |
| Bridge | `run`, `max_id`, `max_ts`, source, epoch, `last_trade` | The place of the log, the latest checkpoint and every record after it, up to the end that the only broker reports | The log loses its source, and the address answers 503. New deployment. |
| Engine time, `-kafka` | `ts` | `max_ts` in the log, read to the same end | The bridge refuses the run. |
| Gateway, `-kafka`: book and live events | the state at the end of the log | Checkpoint and log, up to the end that the only broker reported after the request (rule 6). The metadata asked with it show one broker and one replica. | 503 at once |
| Gateway, `-kafka`: trades, bars, tickers | trades before its start | The same end, and `last_trade` in the checkpoint, or without a checkpoint the `prev` of the first own trade. In ClickHouse an unbroken chain of trades from this one back to before the range (rule 10) | 503 for every answer that needs them. Without ClickHouse there is no history. Bars and windows then restore nothing and count from this trade on. |
| ClickHouse on a new or older volume, or after a long stop | older trades and bars | The same chain | 503 for ranges that need the missing part |
| Kafka broker, same disk | the end of the log | The last record has the present leader epoch. If `flush.messages` has always been 1 ([condition](#conditions)), everything below it is therefore on the disk. The place is the same, and the last applied record is still there (rule 4). | 503 at once, until the bridge has written the next record |
| Checkpoint topic lost, log present | everything in the rows above | The log itself, if it still begins with a `hello` at offset 0 | The next start of the bridge ends the source, and the address answers 503. New deployment. |
| A second broker or replica is added, or the partition moves | nothing | none. Kafka cannot prove which leader is current. | 503 at once, and the log loses its source. New deployment. |
| Disk of the broker lost | nothing | none. The new topics have other IDs. | The log gets no source. New deployment. |
| Disk of the broker set back to a backup or a copy | nothing | none. A running gateway or bridge notices it, but after a restart of all programs nothing does. | This must not happen ([condition](#conditions)). |
| `flush.messages` had another value, also for a short time, and the host of the broker crashes | the log without the lost records, so an answer can carry a lower ID with status 200 | none. A change that is undone before the next reading is not seen, and programs that have restarted do not notice that records are missing. | No program refuses. This must not happen ([condition](#conditions)). |
| Gateway or its connection, `-connect`: book and live events | the state of the engine | The snapshot from the running engine. The lock allows one engine for each ID file, and the engine serves one gateway. | 503 at once |
| The same: trades | nothing | none for trades before the snapshot | 503 until the trades after it cover the request, and always for a lower `fromId` and for trades by time. Bars and windows restore nothing and count from the snapshot on. |

The reviews of this design found the same kind of fault again and again: a restart used a value that nobody could prove. The table shows each finding about IDs and restored data with its numbers and the rule that now applies. Review 6 is the exception: a condition excludes its case, and no rule prevents it. The third finding of review 1 was about the capacity model, which [section 8](#8-capacity-model) answers. The rows "own check" come from going through all cases after reviews 4 and 5. The numbers come from the model and the trials described below, except in the rows marked "example".

| Found in | Case | What a client had, and what it could have got | Evidence | Result now |
|---|---|---|---|---|
| [Review 1](https://github.com/JayChoi1736/liquiflow/pull/39#pullrequestreview-6485107043) | `-kafka`. The ID file is lost, and the new book has the same `u` as the old one. | Highest ID 1,798,074,018,128,006. The new run starts at …018,128,000 and reaches …018,128,006 with another book. | `max_id`, compared with `id_base` | Refused, …018,128,000 is not higher. |
| Review 1 | `-connect`. Engine and gateway restart together, one hour back. | `u` 1,798,074,011,526,023, then a start at 1,798,070,418,128,000 | Limit 1,798,074,012,526,000 in the file | The first snapshot has `u` 1,798,074,012,526,007. |
| Review 1 | `-kafka`. The client changes to a gateway that is behind. | Trade 1,798,074,011,526,007, then a gateway that knows …526,003 | End of the log after the request, record 74 | The gateway answers after record 74. |
| Review 1 | `-kafka`. A client changes the gateway in a quiet market and keeps its book. | `u` …526,021. The next change, …526,022, is sent before the client subscribes. Its book stays one change behind without a sign. | A new snapshot for each connection | The snapshot has `lastUpdateId` …526,022. |
| [Review 2](https://github.com/JayChoi1736/liquiflow/pull/39#pullrequestreview-6486202742) | `-kafka`. A restarted gateway has read the log but not restored its trades. | Trade 1,798,070,400,230,075, then an empty list. ClickHouse is at …230,065. | `last_trade` …230,075, and this trade in ClickHouse | 503 until ClickHouse has …230,075 |
| Review 2 | `-kafka`. ClickHouse has the first of two trades of an action that has not ended. | Aggregate …150,506 with one trade, and later the same aggregate with two | P, the newest trade that the gateway has published, is …230,075. | The aggregate is sent once, with trades …230,076 to …230,077. |
| [Review 3](https://github.com/JayChoi1736/liquiflow/pull/39#pullrequestreview-6487180905) | `-connect`. A stop leaves a part of a new line in the ID file. | `u` 1,798,074,019,599,999, then a start at 1,798,074,011,000,000 | Checksum, and an update in one step | The engine does not start on 1,798,074,010,999,999. |
| [Review 4](https://github.com/JayChoi1736/liquiflow/pull/39#pullrequestreview-6487829342) | `-connect`. After a quick restart, the ID file and the last line of the output are lost. The clock is right. | Trade 1,798,074,021,000,007, then trade 1,798,074,021,000,002 | none | The engine does not start. The old address answers 503. A new address begins with trade 1,798,074,020,500,001. |
| [Review 5](https://github.com/JayChoi1736/liquiflow/pull/39#pullrequestreview-6490366711) | `-kafka` with several brokers. A client changes from gateway A to gateway B, and B asks an old leader that is cut off. | `u` 1,798,074,011,526,022 from A, which has read to the end 74. Then `lastUpdateId` …526,021 with status 200 from B. The old leader has reported the end 73, and the last check of B is 2 seconds old. | none, the old end looks like any other. The metadata shows more than one broker or replica. | 503 at once, and the log has no source |
| [Review 6](https://github.com/JayChoi1736/liquiflow/pull/39#pullrequestreview-6492584818), example | `-kafka`. Somebody raises `flush.messages` and sets it back to 1 between two readings. The host crashes before the next sync, and all programs restart. | Trade 1,798,070,414,300,154 on a stream, then …300,151 as the newest one with status 200 | none | Not prevented. The [condition](#conditions) forbids the change, and the guarantee does not cover it. |
| Own check | `-kafka`. The ID file and the log are lost. | Trade 1,798,074,021,000,007, then trade 1,798,074,020,500,001 | none | The old address refuses the new source and answers 503. |
| Own check | `-kafka`. Only the log is lost. | Trade 1,798,074,021,000,007, then an empty list. The next run starts higher, at 1,798,074,022,000,002. | The ID file, but only for the IDs | The log gets no source. 503. |
| Own check | ClickHouse stops for longer than Kafka keeps records, or gets a new volume. | A client asks for trades from 1,798,074,021,002,001 on and gets …021,003,001 as the first one. 1,000 trades are missing without a sign. | Trade …021,003,001 names …021,003,000 as the one before it, and ClickHouse does not have this one. | 503 |
| Own check | `-connect`. After a restart with a clock one hour back, a client asks for trades since 00:00:21. | Trade 1,798,074,021,000,007 of 01:00:20.200, then an answer that begins with trade 1,798,074,022,000,007 of 00:00:21.036 and lacks the other one | none | 503 |
| Own check, example | A gateway without ClickHouse has run for 5 minutes since L, trade 1,798,070,400,230,075. Its memory holds the last 10,000 trades. | Trade …230,100, then for `fromId` …230,101 a list that begins with …239,246. 9,145 trades are missing. | none for trades that have left the memory | 503 for a `fromId` below …239,246 |
| Own check, example | `-connect`. Only the gateway restarts, and a client asks for the newest 500 trades. | Trades up to 1,798,074,021,000,007, then a list with …021,000,008 alone | none | 503 until there are 500 trades after the restart |
| Own check, example | `-kafka`. The bridge is down for 8 days. Kafka deletes all records, also those after the last checkpoint. | Trade 1,798,074,021,000,095 at offset 5,100, then …021,000,088 as the newest one. This is `last_trade` in the checkpoint at offset 5,090. | none, because the log begins at 5,101 and not at 5,091 | The log loses its source. 503. |
| Own check, example | `-kafka`. The topics are created again while the bridge runs. | Trade 1,798,074,021,000,007, then an empty list from the new log, which would still name the old source | ID of the topic in the `hello` | The log gets no source. 503. |
| Own check, example | `-kafka`. The virtual machine of the engine is set back to a snapshot with its memory. | `u` 1,798,074,018,900,000, then 1,798,074,018,500,050 from the same `run` | `last_id` 1,798,074,018,500,000, compared with `max_id` 1,798,074,018,900,000 | Refused. The operator restarts the engine. |
| Own check | `-kafka`. Kafka has lost its last records, and the log has lost its source. A gateway starts from an older checkpoint. It refuses the records without a source, but still answers until the age limit. | Trade 1,798,070,400,000,054, then …000,051 as the newest one | none, the records have no source | 503 at once (rule 7) |
| Own check | `-kafka`. Kafka has lost its last records, and the log has grown again to the position of a gateway that was behind. | Trade 1,798,070,429,400,001, then 1,798,070,427,800,001 as the newest one from the gateway that sees no missing record | The last applied record, read again after the new connection | 503 (rule 4) |
| Own check | `-kafka`. The partition has moved to another broker without its last records, and the gateways have restarted. | Trade 1,798,070,400,000,181, then `lastId` …000,178 in the 24-hour ticker | ID of the broker in the `hello` | The log loses its source. 503. |
| Own check | `-kafka`. The process of the broker is killed and starts again. A gateway reads the last records from the memory of the host. Then the host stops as well, and all programs restart. | Trade 1,798,070,414,300,154, then …300,151 as the newest one | Leader epoch of the last record, compared with the metadata | 503 until the next record, which stores the others too |
| Own check | The same, but the gateway stood still while Kafka restarted. Its streams are still open when it connects again. | Trade 1,798,070,423,400,068 on a stream, then `lastId` …400,066 in the 24-hour ticker | The same check, before the first record of a new connection is sent | The gateway sends none of these records. |
| Own check, example | `-kafka`. A new version of the engine describes SOL-USD with 3 price decimals instead of 2. | An ask at 150.13 (15,013 ticks). The merge removes it as 15.013, and the client keeps 150.13 without a sign. | `px_dec` in the checkpoint, compared with the `hello` | The bridge refuses the engine. |
| Own check, example | The operator starts a gateway with `-connect` on an address that `-kafka` gateways serve. | `u` 1,798,074,021,000,100 from the engine, then …000,090 from a gateway that reads the log | The first letter of the source | The gateway does not start. |
| Own check, example | `-connect`. A new gateway starts while the old one still answers. | `u` 1,798,074,021,000,100 from the new one, then …000,090 from the old one | One consumer for each engine | The engine closes the second connection. The new gateway answers 503 until the old one has ended. |

**Review 4 in detail.** The engine starts at 1,798,074,020,000,000 and stores the limit 1,798,074,021,000,000. It restarts after 0.2 seconds, so its new `id_base` is 1,798,074,021,000,001, which is 0.8 seconds ahead of the clock. It stores the limit 1,798,074,022,000,001 and publishes trade 1,798,074,021,000,007. Then the file and the line with the last limit are lost. At 0.5 seconds an operator still sees the limit 1,798,074,021,000,000 and a correct clock. Both together give the first trade 1,798,074,021,000,002, which goes back by 5. The number of quick restarts has no limit, so no safety margin would be large enough.

**Review 5 in detail.** The model has the same numbers when nobody looks at the brokers. Gateway A has read 74 records. The old leader has 73 of them, answers B with the end 73, and B has applied all 73. Rules 6 and 7 were both satisfied, so B answered with 200. The end of a log cannot show that a newer one exists elsewhere. A longer wait or a shorter age limit does not change this. The design therefore excludes the second log, and the metadata shows whether there can be one.

### What proves each value

This table lists each value that a program reads and then trusts in sections 2, 4 and 7. If a program finds that a proof is missing, it refuses. Where no program can check something, the last column names the [condition](#conditions). Every value from Kafka also relies on the condition that `flush.messages` is always 1. Otherwise a crash of the host can remove records that somebody has read, and it is possible that no program notices the loss.

| Value | Trusted by | What proves that it is current | Otherwise |
|---|---|---|---|
| Limit in the ID file | engine | Checksum, update in one step on a known file system, lock | The engine does not start. An old copy is excluded by a condition. |
| `run`, `id_base`, `last_id`, `ts` in `hello` | bridge, gateway | They come from the only running engine for this ID file. The receiver compares them with the highest ID and time that it knows. | Refused. An engine set back with its memory is excluded by a condition. |
| `unused` in `hello` | bridge | The limit 0 in the file. The engine replaces it before the first event. | The log gets no source. |
| `instruments` in `hello` | gateway | The bridge compares names and decimals with every earlier `hello` of the source. With `-connect`, the streams are closed and older trades get 503. | The bridge refuses the engine. |
| Epoch and `seq` of a record | gateway | One bridge writes the log, and each of its epochs is higher than all before it. | An older epoch is ignored. A missing `seq` is a hole (rule 3). |
| `source` in `hello` and in the record headers | gateway | It is equal to the flag `-source`. The bridge writes it only while it knows every record. | 503 at once |
| End of the log | gateway, bridge | It was asked for after the request. The answer comes from the only broker with the only replica. For a gateway, the last record below it has the present leader epoch. If `flush.messages` has always been 1, everything below it is therefore on the disk. | 503 at once. A disk set back and a change of `flush.messages` are excluded by conditions. |
| List of brokers and replicas, leader epoch | gateway, bridge | They come directly from the broker, in the same step as the end. | 503, or the log loses its source |
| `flush.messages` | gateway, bridge | A reading at the start, after each new connection and once per second proves the value of that moment. Nothing proves the value between two readings. | 503, or the log loses its source, if a reading shows another value. Every change during the life of the deployment is excluded by a condition. |
| Start of the log | gateway, bridge | The same answer from the same broker | The checkpoint is not used, or the log loses its source. |
| IDs of the cluster, the broker and the topic | gateway, bridge | They are the same as in the first answer after the start of the program, and as in the newest `hello` or checkpoint. | 503, or the log loses its source |
| Records that were read before a new connection | gateway | The last one is still in the log at its offset. | 503 until a restart |
| Offset of an acknowledgement | bridge | It follows the offset before it. A lower one shows lost records, a gap shows another writer. | The log loses its source, or the bridge rebuilds its state. |
| Latest checkpoint | gateway, bridge | It was read to the end of its topic on the same broker, and the log still has every record after it. An older checkpoint gives the same state after these records. | It is not used, or the log loses its source. |
| `max_id`, `max_ts` | bridge | The latest checkpoint and every record after it | The log loses its source. |
| `last_trade`, `prev` | gateway | The bridge writes them only while it knows every record of the source. | 503 for trades |
| Trades and bars from ClickHouse | gateway | An unbroken chain of `prev`, from a trade that the memory, the checkpoint or the first own trade names, to before the range. Nothing above P is used. | 503 |
| Snapshot and events with `-connect` | gateway | They come over an open connection from the only running engine, which serves one gateway. | 503 at once when the connection ends |
| Age of the data | gateway | Its own monotonic clock and two answers from Kafka | 503 after 5 seconds |
| Address that clients use | operator | nothing. No program sees who has used an address before. | excluded by a condition |

### Conditions

No program can check the following points, or not at every moment, so the operator must keep them. What a program can check completely is a rule above and not a condition.

- The operator never gives an address that clients have used another `-source`. The gateways can compare the source, but they cannot see whether an address is new.
- In `-connect` mode, an address has one gateway at a time. The engine refuses a second one as long as it runs, but after its own restart it does not know the gateway of the old process.
- Adding a broker, moving the partition or replacing the data of the broker needs a new deployment on a new address. The running programs notice each of these changes, and later the place in the log shows another cluster, broker or topic. Nothing in the log shows a change that was undone while the bridge was stopped. Examples are a second broker that led the partition with fewer records and was removed again, and a disk that was set back. The data of Kafka is therefore never restored from a backup, a snapshot or a copy under an old address, with or without the ID file.
- `flush.messages` is 1 for both topics during the whole life of a deployment, from the creation of its topics until no client uses its address any more. The operator never changes it for a topic and never changes the broker default that it comes from (`log.flush.interval.messages`), not even for a moment. The guarantee does not cover a deployment in which this has happened, even if a program has noticed it.
    - *Why no program can close this gap.* The bridge and the gateways read the setting at their start, after each new connection to Kafka and once per second. They refuse when a reading shows another value. They do not see a change that is undone before the next reading, or a change and a crash of the host between two readings. While the setting has another value, consumers can read records that Kafka has not synced.
    - *What can then happen.* If the host crashes before Kafka has synced these records, a trade that a client has already seen is lost. A program that keeps running can still notice this. Programs that have restarted do not, and a later answer can carry a lower ID with status 200. For example, a client has received trade 1,798,070,414,300,154, and a later request for the newest trade returns …300,151. The IDs of the order book can go back in the same way.
- The disk of the broker keeps what it has synced. When a sync fails, Kafka logs the error and ends itself. The operator then treats the disk as lost, because Linux can report the next sync as successful although the data is gone. Kafka must therefore not start again by itself. The compose file gets `restart: ${KAFKA_RESTART:-unless-stopped}`, and a deployment that sets `LIQUIFLOW_SOURCE` also sets `KAFKA_RESTART=no`. The operator reads the log of Kafka before each start. Nobody has tested a real crash of the host.
- The disk of the ID file keeps what it has synced as well. A drive that reports a sync too early can bring back an older line that is complete and has the right checksum. The volume must contain the directory of the file, because Linux refuses to replace a file that is mounted alone. The engine then does not start.
- The directory of the ID file is in no backup and in no snapshot (engine rule 3), and the file that the setup has written is never copied to another place. In `-connect` mode nothing else would notice an older file. With `-kafka` the bridge does as long as the log exists. A copy with the limit 0 would give the old source to a new log.
- The machine of the engine is never set back to a snapshot that contains the memory of the running engine. If it happens, the ID file counts as lost, and the operator restarts the engine under engine rule 3. A gateway that is restarted instead has nothing to compare with in `-connect` mode.

Three more points are no conditions for the guarantee, but the operator should know them.

- *One bridge writes to a topic.* A new bridge starts only after the old one has ended, and its first write comes after Kafka has finished the last request of the old one. The bridge waits 1 second for this, which a broker that stands still for longer can break. A second writer leaves a gap in the offsets of the bridge, which then rebuilds its state. No ID goes back. ClickHouse can hold a trade that the running gateways have ignored. The same can happen with a trade that a crash of the host has removed from the log. The chain of trades is broken there, and requests over it get 503. This does not end by itself. The operator can delete such a trade from `md.trades`: the trade after it does not name it, but names the one before it. The producer is idempotent, which is the default of the library that the bridge uses. Kafka then never stores a record of one process behind a later one of the same process.
- *ClickHouse may lose data*, because a missing trade is a missing link. To get a missing part back, the operator sets the consumer group to the start of the log. What Kafka has deleted by then (after 168 hours in the compose file) stays lost, and requests that need it get 503.
- *Several gateways need ClickHouse.* Without it, their IDs are still equal, but the bars and tickers of each gateway begin at its own start.

### Open connections when the epoch changes

| Event | `-kafka` | `-connect`, `-stdin`, spawned engine |
|---|---|---|
| The bridge or its connection restarts, same `run` | Stay open. The merge covers the hole. | Closed with 1012 when the connection ends |
| The engine restarts, new `run` with a higher `id_base` | Stay open. The merge removes the old levels and sets the new ones. | Closed with 1012 when the connection ends. The next snapshot has higher IDs. |
| The bridge refuses the new run | The log shows nothing. Closed with 1012 when the data age passes 5 seconds, then 503 | does not apply |
| The gateway refuses the new run, or it has another source or none | Closed with 1012 at once, then 503 | Closed with 1012 when the connection ends, then 503 |
| The engine has stopped or does not start | Closed with 1012 when the data age passes 5 seconds, then 503 | Closed with 1012 when the connection ends, then 503 |
| Kafka restarts or does not answer, or the check of the broker does not pass | Closed with 1012 at once, then 503 | does not apply |
| Only this gateway missed events | Closed with 1012 | same |

Trades that were made while the bridge was away were never recorded, so trade IDs jump. A client that is behind the log waits for a signal for at most about 7 seconds with Kafka. This is the limit of 5 seconds, 1 second between two questions and 1 second for the slower depth stream. If Kafka itself fails, the signal comes after at most about 2 seconds, 1 second between two questions and 1 second without an answer. In `-connect` mode it is about 11 seconds, if the gateway first stands still for 5 seconds and the engine then hangs without closing the connection.

### Walk-through

The numbers are the output of the model described below. One engine started at 2026-12-24 00:00:00 UTC, so `id_base` is 1,798,070,400,000,000. One hour later the client is connected to gateway A.

| Step | A sends `U` | A sends `u` | Client's book |
|---|---|---|---|
| Normal batch | 1,798,070,400,598,697 | 1,798,070,400,598,701 | equal to the engine |
| **Bridge restarts.** 500 changes and 381 trades are never recorded. | 1,798,070,400,598,702 | 1,798,070,400,599,201 | equal, one batch with 13 levels |
| **Engine restarts** at 01:00:11.5. New `id_base` 1,798,074,011,526,000. | 1,798,070,400,599,202 | 1,798,074,011,526,008 | equal, 15 levels: old levels removed, new ones set |

**Gateway switch, the new gateway is behind.** A has sent trade …526,007, aggregate trade …526,004 and `u` …526,020. The client now connects to B, which has applied 54 of 74 records.

| Step | B's newest trade | What B does |
|---|---|---|
| The connection arrives. Kafka answers that the log ends at 74. | none of this run | waits, sends nothing |
| B has applied 62 records. | 1,798,074,011,526,003 | waits, sends nothing |
| B has applied 74 records. | 1,798,074,011,526,007 | accepts the connection |
| The next action trades. | 1,798,074,011,526,010 | sends trades …526,008 to …526,010 and aggregates …526,005 and …526,006, all new to the client |
| The client takes its snapshot. | | `lastUpdateId` is 1,798,074,011,526,021, and the book is equal |

**Gateway switch, the new gateway has not restored its trades.** This is a separate history with the same `id_base`. A has published trade …230,075 in aggregate …150,505. B restarts from a checkpoint with this trade as `last_trade`. The log has only heartbeats after it, and B has applied all 120 records.

| Step | ClickHouse holds trades up to | B's answer to `trades` | B's answer to `aggTrades` |
|---|---|---|---|
| B has read the log to the end. | 1,798,070,400,230,065 | 503 | 503 |
| ClickHouse receives L. | 1,798,070,400,230,075 | newest is …230,075 | newest is …150,505 |
| An action trades twice under one `aid`. The first trade is in the log and in ClickHouse. | 1,798,070,400,230,076 | newest is …230,075 | newest is …150,505 |
| The second trade and the `level` arrive. | 1,798,070,400,230,076 | newest is …230,077 | newest is …150,506 with trades …230,076 to …230,077 |

Without rule 10, B would send an empty list in the first step. In the third step it would send aggregate …150,506 with one trade, and later the same aggregate with two.

**Gateway switch in a quiet market.** The client disconnects with `u` …526,021. One more change happens, and B sends `U` = `u` = …526,022 before the client subscribes. After that there are only heartbeats. The new snapshot has `lastUpdateId` …526,022 and is complete at once. Without a snapshot the client's book would stay one change behind until the next change, …526,023, shows the gap. This is why a new connection needs a new snapshot.

**Restarts that could go back.**

| Case | Highest ID before | New `id_base` | Result |
|---|---|---|---|
| `-connect`. Engine and gateway restart together, and the clock is one hour back (1,798,070,418,128,000). | 1,798,074,011,526,023 used, 1,798,074,012,526,000 in the file | 1,798,074,012,526,001 | The first snapshot has `u` 1,798,074,012,526,007, which is higher. |
| `-kafka`. The ID file is lost, and after six changes the new book has the old `u`. | `max_id` 1,798,074,018,128,006 | 1,798,074,018,128,000, book `u` 1,798,074,018,128,006 | Refused, because `id_base` counts |
| `-kafka`. The ID file is lost, and the clock gives exactly the highest known ID. | `max_id` 1,798,074,018,128,006 | 1,798,074,018,128,006 | Refused, because it is not higher |
| `-kafka`. The operator corrects the clock and passes `--id-base` 1,798,074,018,128,007. | The refused run stored 1,798,074,019,128,006, and the clock is still below it. | 1,798,074,019,128,007 | Accepted. The first book has `u` 1,798,074,019,128,013. |
| `-kafka`. The clock is one hour back. The ID file is present. | any | higher than `max_id` | Refused, because `ts` is lower than `max_ts`. |
| The clock is in the year 2256. | any | above 9,007,199,253,740,991 | The engine does not start. |

**Update of the ID file stops.** `-connect` mode. The limit is 1,798,074,019,999,999, and a client has seen `u` 1,798,074,019,599,999. The engine raises the limit to 1,798,074,020,999,999 and stops during the update. The clock is then set back to 1,798,074,011,000,000, and the engine and the gateway restart together. As in the model, the first snapshot comes after six changes.

| Case | Limit in the file | New `id_base` | Result |
|---|---|---|---|
| Stop before the rename has reached the disk | 1,798,074,019,999,999 | 1,798,074,020,000,000 | The first snapshot has `u` 1,798,074,020,000,006, which is higher. |
| Stop after that | 1,798,074,020,999,999 | 1,798,074,021,000,000 | The first snapshot has `u` 1,798,074,021,000,006, which is higher. |
| The file is damaged and shows 1,798,074,010,999,999. | none, the checksum is wrong | none | The engine does not start, and the address answers 503 for good. A new deployment has another address. |

An engine that overwrites the number in place can leave the third number after a power loss, because only two digits differ between the old and the new limit. Without a checksum it would start from the clock, and the first snapshot would have `u` 1,798,074,011,000,006. This is 8,599,993 below what the client has seen, so its book would freeze.

The `engine` work item turns this table and review 4 into tests of the real program. The tests stop the process at each step of the update, let each step fail once, and start the engine without a file and on lines that are cut, mixed or edited. They do this with a clock that was set back and, after quick restarts, with a clock that is right. The engine must start above every ID that it has sent, or it must not start. The `market` work item adds the test that a gateway with the old `-source` answers 503 after the setup command.

**Evidence.** A throwaway model ran one engine with an ID file, a bridge, Kafka brokers with a log and checkpoints, ClickHouse, two gateways (one in `-connect` mode) and four clients that follow the documented procedure. Each gateway asked its own broker for the end of the log, which could be an old leader. The versions of the model before review 5 had one common end for all gateways and could not show that finding. The memory of a gateway held only 30 trades, so trades left it all the time. The model checked these points every 100 ms:

- No client received a lower `u`, `t`, `a` or `lastUpdateId` than before its request.
- Two gateways never sent different content under one ID.
- Each book equals the engine's book at the same `u`. No connected client stayed behind longer than stated above.
- Each successful answer to `trades` and `aggTrades`, by ID and by time, contains exactly the recorded trades of its range up to P. Without ClickHouse it is an error if the gateway does not have them all.
- The `lastId` of the 24-hour ticker is not lower than a trade that the client has seen.
- With ClickHouse, each closed bar of one second is equal on both gateways and has all its trades.
- After a loss the operator opened a new address. The gateways of the old address kept running, and their clients, who had seen the old IDs, asked them again.

The faults were restarts of each part alone and of the engine and all gateways together, clocks set back by an hour, runs that start at the highest known ID or up to 11 below it, stops during an update of the ID file, damaged and lost ID files, lost logs, lost checkpoints, failed writes (also of a full book), outages in the middle of an action, stalled gateways and quiet markets. For Kafka they were a second broker with or without a replica, an old leader that was cut off and lacked up to 2 records, a partition that moved without its last records, a broker that lost its last records while the bridge ran, a broker that did not answer, and a broker that was killed before it had synced up to 3 records, sometimes followed by a crash of its host. ClickHouse was up to 3 seconds behind, stood still, was down, got a new volume, missed a part of the log or read the log again. The model is not part of the repository.

| Run | Histories | Histories with a violation |
|---|---|---|
| All rules, `-kafka` with ClickHouse | 10,000 | 0 |
| All rules, `-kafka` without ClickHouse | 10,000 | 0 |
| All rules, `-connect` | 10,000 | 0 |
| All rules, `-kafka` with ClickHouse, no faults of the Kafka broker | 10,000 | 0 |
| The bridge compares the book's `u` with "not lower" instead of `id_base` with "higher" | 2,000 | 21 |
| The bridge accepts a `ts` that is lower than `max_ts` | 2,000 | 93 |
| The bridge does not know records of an earlier bridge that became visible late | 2,000 | 10 |
| `-kafka`, a gateway does not compare the source with that of its address | 2,000 | 1,505 |
| `-connect`, a gateway does not compare the source with that of its address | 2,000 | 838 |
| An empty log takes the source of an ID file that was used before | 2,000 | 524 |
| `-connect` without an ID file | 2,000 | 1,677 |
| `-connect`, the ID file is overwritten in place and has no checksum | 2,000 | 102 |
| `-connect`, the operator trusts the clock after a loss of the ID file and keeps the address | 2,000 | 1,143 |
| `-connect`, the operator starts above the highest limit that the engine has printed and keeps the address. The last line is lost, and the clock is always right. | 10,000 | 59 |
| `-connect`, a gateway answers requests for trades by time | 2,000 | 847 |
| Nobody looks at the brokers, the replicas and their IDs, as before review 5 | 2,000 | 382 |
| A gateway checks them with each question, but stops only at the age limit | 2,000 | 89 |
| A gateway checks them only at its start | 2,000 | 48 |
| A gateway checks them once per second and not with each question | 10,000 | 3 |
| A gateway does not compare its broker with the one in the `hello` | 10,000 | 21 |
| A gateway that has refused a record or a `hello` answers until the age limit | 10,000 | 117 |
| After a new connection to Kafka, a gateway does not read its last record again | 10,000 | 2 |
| A gateway trusts the end although the last record is older than the last restart of the broker | 10,000 | 196 |
| After a new connection to Kafka, a gateway sends records before the check has passed | 10,000 | 26 |
| A gateway answers without reading to the end first | 2,000 | 2,000 |
| A client keeps its book on a new connection | 2,000 | 59 |
| Each gateway ends batches with its own timer | 2,000 | 2,000 |
| A restored gateway sends its first, incomplete batch | 2,000 | 241 |
| Merge also when only one gateway missed events | 2,000 | 297 |
| A lost `book` or a jump of `u` is not treated as a hole | 2,000 | 15 |
| The data age does not grow while a gateway waits for a `hello` or `book` | 10,000, no faults of the broker | 121 |
| Trades between a missing record and the next `hello` are not used | 2,000 | 521 |
| A hole does not end the open batch, so a second outage can hold a merge back | 10,000, no faults of the broker | 2 |
| No freshness limit | 2,000 | 2 |
| `trades` succeeds before the restore is complete | 2,000 | 77 |
| A query takes rows above P from ClickHouse | 2,000 | 595 |
| A query does not check that ClickHouse reaches the memory | 2,000 | 2,000 |
| A query ignores that a trade names one that ClickHouse does not have | 2,000 | 2,000 |
| An aggregate counts as whole although the trade before it is missing | 10,000, no faults of the broker | 7 |
| The memory gives up single trades and cuts aggregates | 2,000 | 1,897 |
| A request gets the ticker of the last one-second timer | 2,000 | 2,000 |
| A gateway closes bars by its own clock | 2,000 | 2,000 |
| Without ClickHouse, `trades` succeeds with an empty list | 2,000 | 179 |
| Without ClickHouse, `trades` succeeds with fewer trades than asked for, although older ones exist | 2,000 | 113 |
| Trades that have left the memory still count as own trades | 2,000 | 2,000 |
| Without ClickHouse, a request for older trades gets newer ones | 2,000 | 2,000 |

Six of the broken rules were also tried in `-connect` mode and one without ClickHouse, with the same result. The model found a violation in every one of the 49 runs with a broken rule. The faults of the broker stop the gateways often. This hides three rare faults that have nothing to do with it, so these three runs left them out. In four of the runs about the broker, the bridge checked it only before a `hello`. Its other checks would have hidden that the check of the gateway was missing.

Four more throwaway trials checked parts that the model takes as given.

- *Enumeration of the ID file.* The engine was stopped by a kill or a power loss after each step, and each step also failed once. After every stop, each state that the disk can then have was read by the next start, also with a clock that was set back. One case covers two runs with two updates each and the start of a third run. In 127,026 starts no ID went back, and no start was refused. IDs went back when the program overwrote the file in place without a checksum, did not sync the directory, or used new IDs before the limit was confirmed. Of 135,858 cut, mixed or edited lines, none was accepted with a number other than the old or the new limit.
- *Real ID files.* The same update ran with real system calls on macOS (APFS) and in a Linux container (ext4). It was killed at each of eight points, 25 times each. The file always held the complete old or the complete new line.
- *Real Kafka.* Two brokers and a controller of Kafka 4.1.0 ran in containers. After 73 records, the network between the leader and the two others was cut, but a client still reached it. One more record went to the new leader. The new leader reported the end 74 and gave a consumer 74 records. The old leader reported 73, gave 73 records and listed the brokers 1 and 2 and the replicas 1 and 2, also 12 seconds later. When broker 2 was stopped later, broker 1 listed one broker and two replicas. A topic that was deleted and created again had another ID.
- *Restart of Kafka.* One Kafka 4.1.0 with the settings of the compose file was killed, stopped and restarted, and a program asked for the metadata every 20 ms. The leader epoch rose from 0 to 2, 4 and 6. After each restart, the last record had a lower epoch than the metadata, and the first new record had the same one. The records ended with the epochs 0, 2, 4 and 6. Before a normal stop and before `docker restart`, the metadata showed no leader for 90 and 76 ms. After the kill it did not. The trial did not show a record that was read and then lost, because this needs a crash of the host.

Nobody has tested a real power loss. For this case the design depends on the [conditions](#conditions) for the disks and, with Kafka, for `flush.messages`.

The model has one symbol, bars of one second and no longer windows, and it does not reach the largest ID. It takes each answer in one step and runs one version of each program. When Kafka loses records, there are three cases: the bridge is running and notices it, the partition has moved to another broker, or the records were never on the disk. The model therefore does not cover gateway rule 9, engine rule 4, the part "One moment" of gateway rule 10, records that Kafka stores late behind a new `hello`, the ID of a topic, the setting `flush.messages`, other decimals of a symbol, a sync that fails, a log that loses only its beginning, a second consumer of the engine, a process that was set back, and the order of an upgrade. The `engine`, `market` and `stats` work items turn all these cases into tests of the real code. For `flush.messages` this is only case i, a reading that shows another value. In the model the setting is always 1, so its results say nothing about a deployment in which somebody has changed it.

**Rejected.**

- *`seq` as the update ID.* It restarts at 1. A client ignores events with a lower `u`, so its book would freeze without an error.
- *An engine whose clock was set back, because its IDs are higher anyway.* Its trades would fall into closed bars, and requests by time would miss them.
- *The clock alone.* It can be set back. In `-connect` mode nothing would notice after a restart of both processes.
- *Recovery of a lost ID file in `-connect` mode from the clock, from the limits that the engine has printed, or with a safety margin.* The clock can be behind the IDs although it is right, and nobody can see that the last line of an output is missing (review 4).
- *A second record of the limit, for example in the gateway.* The address would survive the loss of one file. But the second record needs the same proof that it is current, and the case that both are lost remains.
- *A start command that creates a missing ID file.* The option would stay in the command. After a loss, an automatic restart would run with another source, and only the gateways would show that something is wrong.
- *Inode and creation time in the ID file, to notice a copy.* They show a copied file but not a volume that was set back to a snapshot. The rule about backups would still be needed.
- *The offsets of the log as proof that nothing is missing.* An earlier draft stored which offsets ClickHouse had read. A gap inside one block was invisible, the rows about offsets and the trades became visible at different times, and a repeated read made a gap disappear although bars had been written without its trades. Links between the trades have none of these faults, because the proof is in the same row as the trade.
- *A source for an empty log from an ID file that was used before.* The IDs would go up, but a gateway would deny the trades of the lost log.
- *Overwriting the ID file in place.* A power loss can leave a mix of old and new digits that is a valid lower number. With a checksum the number is not used, but then the engine cannot start after an ordinary power loss.
- *Two limits in one file, of which the newer valid one counts.* If the newer one is damaged, the engine would use the older one, although it has already sent higher IDs.
- *Epoch and sequence packed in one number.* The nanosecond epoch alone is larger than 2^53.
- *IDs from Kafka offsets.* They do not exist in `-connect` mode and restart when the topic is created again.
- *Several Kafka brokers in this version.* Kafka gives a consumer no proof that the leader that answers is current. The proof would have to come from the only writer, for example from offsets that Kafka has acknowledged to the bridge. A later version can add this without a change of the IDs or the API.
- *Replication factor 3 and a reachable current leader as conditions for the operator.* An earlier draft did this. Nothing noticed when the condition did not hold (review 5), and a network fault alone could break it. The condition for `flush.messages` is different: only an operator can break it, and the programs still look for a wrong value.
- *A proof for each record that it is on the disk.* It would also cover a change of `flush.messages` between two readings. Kafka tells neither the bridge nor a gateway up to which record it has synced, so the programs have nothing to base this proof on. Only an operator changes the setting, so it is a condition instead (review 6).
- *The age limit alone when the end is not proven.* A gateway would still answer with old IDs for up to 5 seconds.
- *A readiness check instead of rule 6.* A gateway with fresh data can still be some records behind another one, and those records decide whether an ID goes back.
- *Sticky sessions or a resume token.* The Binance protocol has no field for a token, and a sticky session ends with its gateway.
- *Sending the last batch again to each new subscriber*, so that a client could keep its book. A gateway that has just restored its state has no last batch. The snapshot is already part of the procedure.
- *A jump of `U` that makes every client start again after each hole.* 10,000 clients would request a snapshot in the same moment.

## 3. Fan-out

**Decision.** A new package, `internal/fanout`, holds a map from stream name to subscribers and one writer per connection. It knows nothing about Binance payloads. `internal/hub` stays as it is for `/v1`, except that it drops `book`.

| Topic | Decision |
|---|---|
| Index | Each stream has its own subscriber list. A message touches only its receivers. |
| Encoding | A JSON stream has several variants: raw, combined, and both again in microseconds. Each message is encoded at most once per variant, and only if that variant has a subscriber. An SBE stream is a stream of its own with one variant, because the JSON stream with the same name has another speed or puts its trades into other messages. |
| Sharing | The encoder's result is a complete unmasked WebSocket frame, header included. It never changes afterwards, and all receivers queue a pointer to it. |
| Locks | One mutex per stream guards its list. Each connection has one for its subscriptions and one for its queue. The order is subscriptions, stream, queue. The registry lock covers the creation of a stream, the set of connections, the connection limits and the draining state. No lock is held during a socket write. |
| Writes | A connection writes at once if its last write is at least 20 ms old. Otherwise it waits until those 20 ms have passed or 64 entries are queued. It sends what is queued with `writev` (`net.Buffers`), at most 64 entries per call. The flag is `-ws-flush-interval`. |
| Queue | It starts empty and grows on demand to 1,024 entries of 16 bytes. Entries that are being written count as well. |
| Age limit | A frame that the kernel has not accepted completely 5 seconds after its publication closes the connection with 1013 `slow consumer`. The writer sets the write deadline from the oldest frame it holds. The flag is `-ws-max-queue-age`. |
| Bytes for one client | Replies and pongs, and client messages above 512 bytes, count against one limit for the whole gateway, `-request-memory`. A request that finds no room gets 503. A reply to a control message of a stream connection that finds none closes the connection with 1013, because the client would not know its subscriptions. A connection that sends a long message is not read until there is room. Then the client has one minute to complete the message. While the connection waits for room, its pongs are not read either, so it closes with 1008 after more than a minute without room. |
| Slow client, ordered streams | On overflow of the queue or at the age limit, the connection closes with 1013. The unsent frames are dropped, and a frame that was cut off is completed before the close frame. The client gets an unbroken beginning and then the code. |
| Slow client, latest-value streams | When the current socket write has been blocked for longer than the flush interval, or the queue is full, a new frame replaces the unsent ones of its stream, in the queue position of the oldest. A full queue without a frame of that stream closes the connection as above. A client that keeps up gets every frame. A client that reads slowly stays connected. One that accepts nothing for 5 seconds is closed by the age limit. |
| Close and removal | A publisher that finds a full queue only marks the connection as ended and wakes its writer. The writer then leaves the streams, without holding the lock of its queue. After that, `Subscribe` finds a mark under the lock of the subscriptions and returns an error. `Accept` checks the draining state under the registry lock. A connection has 1 second from the start of its end to take what is queued, to take the close frame and to answer it. Then the gateway closes the socket. It resets the connection (`SO_LINGER` 0) unless both sides have sent a close frame. Otherwise the kernel would keep the unsent data of a dead client after the close. A connection counts against `-ws-max-connections` until then. |
| Compression | Off. The server does not negotiate `permessage-deflate`. |
| Per connection | Two goroutines, reader and writer. The read buffer has 512 bytes and grows only for a longer request. There is no write buffer. `SO_SNDBUF` is 64 KiB and `SO_RCVBUF` is 8 KiB. |
| Ping and pong | The writer sends a ping frame through the same queue, unless that is full. The reader accepts only a pong with the payload of a sent ping, because Binance does not count unsolicited pongs. A pong also answers the pings before it. Neither goroutine waits for the other. |

The mode of each stream follows from its content. A message that contains the complete current value may be replaced. A message that later messages build on may not.

| Mode | Streams |
|---|---|
| Ordered | `@trade`, `@aggTrade`, `@depth`, `@depth@100ms`, `@kline_*` (the closing message must arrive), `!miniTicker@arr`, `!ticker_*@arr` (they list only changed symbols), and all replies |
| Latest | `@bookTicker`, `@bestBidAsk`, `@depth5`, `@depth10`, `@depth20`, `@miniTicker`, `@ticker`, `@ticker_*`, `@avgPrice` |

**Why.**

- *Batching.* A complete write of one 170-byte frame took 6.2 µs and a write of eleven took 8.7 µs. The number of writes decides the cost, not the number of messages. At the reference load, 20 ms cuts 110.6 messages per second to 42.8 writes and adds 7.6 ms on average.
- *One walk.* Queueing one shared frame for 10,000 in-memory receivers took 0.54 ms on one goroutine. Subscribing to the same stream waits about that long, plus the time to encode.
- *Encoding inside `Publish`.* The registry calls the encoder under the stream lock. A client that subscribes with a new variant therefore cannot fall between the check "does anybody want this variant" and the delivery.
- *A slow client stays cheap.* Payload bytes are shared. A full queue holds 1,024 entries of 16 bytes. The entries alone would not limit the bytes, because one slow client can hold old frames that everybody else has sent. The age limit does: no frame is held longer than 5 seconds, which is about 5 MB for all streams together ([section 8](#memory)).

**Library.** `github.com/gobwas/ws` v1.4.0 (MIT, with `httphead` and `pool`, also MIT) does the handshake and parses frame headers. liquiflow writes its own prepared frames to the `net.Conn`.

**Rejected.**

- *One system call per message.* It needs about twice the CPU ([section 8](#8-capacity-model)).
- *One global 20 ms tick for all connections.* All 10,000 writes would start together, and a message in a quiet market would wait for no reason.
- *`coder/websocket` for the new endpoints.* It writes a header and flushes for each message and accepts no prepared frame.
- *`gorilla/websocket` with `PreparedMessage`.* It shares the frame but still makes one write per message.
- *A copy-on-write subscriber list.* Each of 10,000 reconnecting clients would copy a list of up to 80 KB.
- *An epoll loop without goroutines per connection.* It would save about 60 MB of stacks and add code for each operating system. The stacks are a small part of the memory.
- *Dropping frames of ordered streams.* The client's book would be wrong until it noticed the gap.

## 4. Derived data

**Decision.** Each gateway computes derived data in memory from the same events. ClickHouse stores history and restores a gateway. Kafka restores only the book and the IDs.

**Why.** Three symbols cost each gateway about 45 MB and little CPU, all gateways get the same values from the same log, and no further service can fail.

| Data | Live source | After a gateway restart |
|---|---|---|
| Full book, best bid and ask | `book` + `level` | Kafka checkpoint, then the log |
| Recent trades and aggregate trades, last 10,000 per symbol | `trade` | ClickHouse `md.trades` |
| 1-second bars, last 24 hours and 1 minute | trades | `md.trades` |
| 1-minute bars, last 32 days | trades | `md.klines_1m`, and `md.trades` for the minutes that it lacks |
| Current bar of each kline interval, in every time zone | 1-second bars for `1s`, 1-minute bars for the others | follows from the bars |
| 24-hour ticker, 5-minute average price | 1-second bars | follows from the bars |
| Rolling windows (1 minute to 7 days), trading day | 1-minute bars | follows from the bars |
| Klines, trades and aggregate trades that are older than the memory | ClickHouse query | no state |
| Klines in other time zones | 1-minute bars, and ClickHouse for the part before them | no state |

- For the streams, the gateway recomputes each window from its bars once per second. For a request, it recomputes the window when it answers. A stored value could be one second old, and its `lastId` could be lower than a trade that the client has seen. A day has 1,440 minute bars per symbol, so no incremental window structure is needed. The 24-hour ticker uses second bars only for the incomplete minute at each end.
- The 24-hour ticker moves in steps of 1 second. Its `openTime` is the start of a second, so the window is up to 999 ms longer than 24 hours. A rolling window begins at a minute, as documented. The trading day ends with the last millisecond of the day.
- One bar needs 112 bytes, and only bars with trades are kept. One day and one minute of seconds and 32 days of minutes are at most 132,540 bars per symbol, so three symbols need up to 45 MB, and up to 56 MB while Go enlarges the lists. 32 days are enough for the longest month, so every current bar is the sum of bars that are in memory.
- An aggregate trade is complete when the `level` event of its action arrives. It needs no timer.
- `internal/market` holds one mutex per symbol. A REST request copies its levels under that mutex and encodes them after it.
- A trade whose ID is not higher than the last one is ignored. This removes duplicates in memory. ClickHouse removes them with `FINAL`.

**ClickHouse.** `md.trades` gets the columns `tid`, `aid`, `prev` and `source` and a `minmax` index on `tid` and on `aid`. A new table, `md.klines_1m`, holds one bar per source, symbol and minute, with the first and last `tid` and the `prev` of the first trade. Every query of the new endpoints asks for one source.

- A refreshable materialized view, `md.klines_1m_mv`, with `REFRESH EVERY 1 HOUR APPEND` fills it from the rows of `md.trades FINAL` with `tid` > 0. The table is a `ReplacingMergeTree`, so a bar that is written again replaces the old one. Queries read it with `FINAL`, because each run writes some bars again.
- Each run covers the time from 10 minutes before the newest bar to the newest trade. It writes a bar only if the minute is proven complete: each of its trades names the trade that is stored before it (or 0, if there is none) and is named by the trade that is stored after it. The newest minute has no next trade, so it is left out.
- A query first reads the bars that exist from this table and then every other minute from `md.trades`. `internal/stats` goes back from the new end: from each trade to the one that it names, over a stored bar if one ends there, and else over the trades before it, at most one hour at a time while they are many.

**Links between trades.** ClickHouse reads the log on its own and can miss a part of it, for example when it stands still for longer than Kafka keeps records. Each trade in the log therefore has a header `prev`. It holds the `tid` of the trade of the same symbol that the bridge handed to Kafka before it. On the first trade after a rebuild of its state ([section 2](#rules-for-the-bridge)), this is the newest recorded trade, or 0 if the source has none. If Kafka stores a later trade although the write of this one failed, the link stays broken, and requests over it get 503.

Rows form a chain if each one names the row before it. The query compares each `prev` with the `tid` of the row before it, with a window function over the rows in the order of `tid`. A bar takes part in this as one row with its last `tid`. An answer that uses ClickHouse needs a chain with these two ends:

- *New end.* It is the trade that the oldest one in the memory names. If the answer ends earlier, because of its limit or its end time, it is the first trade after the last aggregate of the answer.
- *Old end.* It is a trade before the range, or the first trade of the source with `prev` 0. The trade before the range is not part of the answer. It proves that nothing is missing at the start of the range and that the first aggregate is whole.

Otherwise the request gets 503. A gap outside the chain does no harm. Duplicates do no harm either, because the queries read with `FINAL`. A row that arrives during the query can only be missing, which gives 503 as well.

Two trials ran on ClickHouse 25.8.33. In the first, 92,160 of 1,152,000 trades were delivered twice and the last three hours arrived in one late batch. The bars were equal to those computed from the trades, and a page by `fromId` read 2 of 154 granules. In the second, the view ran while ClickHouse was 7.5 seconds behind. Bars and remaining trades together gave every trade once.

A third trial read `source` and `prev` from the record headers of Kafka 4.1.0. ClickHouse stopped, Kafka deleted 1,001 records that it had not read, and it went on. The comparison found the broken link in both ranges that were tried over the gap and none in the minutes after it. The query of the view wrote no bar for the two minutes that lack trades. A new volume that began behind the gap showed a first trade that names a missing one. When the old volume read another log with another source, the trades of the two stayed apart. A topic that was deleted and created again had another ID, and ClickHouse went on with the new one. The comparison of 1,440,000 bars, the minutes of 1,000 days, took 0.05 seconds.

An existing volume needs a migration, because the schema file runs only on an empty one. It is `deploy/clickhouse/upgrade-trade-ids.sql`, followed by the schema file, and may run twice. It adds the columns with `ALTER TABLE md.trades` and then changes the view with `ALTER TABLE md.trades_mv MODIFY QUERY`. The view stays attached, so no trade is lost. A batch that ClickHouse is reading at that moment keeps the old query until it ends, up to 8 seconds later, and stores its trades with `tid` 0. The migration therefore detaches `md.events_queue` and attaches it again as its last step, which ends that batch. The migration must run before the engine is upgraded. In the trial, a trade that arrived between the two statements was stored with `tid` 0. Trades recorded before the upgrade have `tid` 0 as well. Their records have no headers, so the view must store an empty source and `prev` 0 for them. A plain conversion of the missing header would fail and stop the consumer. The new API leaves them out, and `/v1` still returns them.

**Restore without a gap or a duplicate.** The checkpoint has a field `last_trade` per symbol with the `tid` and `aid` of the newest recorded trade whose action has ended (gateway rule 8). Unlike `tid` in `book`, it is always a recorded trade, also right after an engine restart. It is the L of gateway rule 10. The bridge clears it when the log takes or loses its source. A checkpoint without `last_trade` for a symbol therefore says that the symbol has no recorded trade of this source. Under the [conditions](#conditions), the log keeps its source only while the bridge knows every record since the source began, so this is proven. The restore of the symbol is complete at once, and an empty list is then the right answer.

1. The gateway restores the checkpoint and reads the log. Book streams start at the first new 1-second window. It keeps every trade that it applies itself. Their IDs are higher than L.
2. It polls ClickHouse until L has arrived there. ClickHouse reads the same log, a few seconds later. If ClickHouse has the first own trade and not L, or if the first own trade names another trade than L, there is a gap at L that will not close by itself. The gateway then ends the restore with its own trades alone.
3. Bars before the minute of L come from `md.klines_1m`, or from `md.trades` if the table does not have them. Bars of seconds come from `md.trades`. They must form a chain that ends at L. If the chain breaks, the gateway takes only the minutes that begin after the break.
4. The minute of L comes from rows with 0 < `tid` ≤ L, followed by the gateway's own trades. If the chain breaks inside this minute, the bar is not used.
5. The recent trades come from the newest rows of the chain that ends at L, followed by the gateway's own trades. The query also reads the next older row, because the memory must know the newest trade that it does not hold and may begin only with a whole aggregate. If that row is missing, the first aggregate of the chain is not used. If own trades have already left the full memory, the gateway needs no older rows.
6. After every loss that only this gateway had (gateway rule 4 in section 2), it drops its trades and bars and repeats these steps.

Without a checkpoint, the gateway starts at the first `hello` in the log, or waits for the next one if the log has none. It keeps the trades after that `hello`, and L is the trade that the first of them names. If it names none (0), the source has no older trade, and the restore is complete. Until the first trade arrives, requests for trades get 503.

**Answers while history is missing.** Gateway rule 10 leads to this table. It applies to a REST path and to the WebSocket API method with the same data alike. 503 stands for status 503 with code -1001. A request for several symbols needs the data of each of them.

| Situation | Depth, best bid and ask, live events | `trades`, `historicalTrades`, `aggTrades`, `ticker/price` | Klines, other tickers, average price |
|---|---|---|---|
| The gateway [refuses at once](#rules-for-a-gateway), because the end of the log is not proven, or the log has no or another source | 503, streams closed with 1012 | 503 | 503 |
| Restore is running | live | 503, unless the gateway's own trades cover the whole request | 503, except klines that begin after the minute of the first own trade, and older ones as soon as ClickHouse has the whole chain. Streams accept the subscription and send nothing yet. After the restore, a kline stream first sends the closing message of each bar that ended during the restore, at most 20 in one period, so that they do not fill the queue of a connection. It leaves out the bars that lack trades for good. |
| ClickHouse fails or falls behind after the restore, or has not read a part of the log | live | Memory answers what it covers. A request for older trades gets 503, unless a chain covers it. | Memory answers what it covers. Older ranges get 503 without a chain. A bar or window that begins before the end of a gap gets 503 as well, and streams send nothing for it. |
| No ClickHouse, or no Kafka | live | Own trades if they cover the request, otherwise 503. Without Kafka, 503 for every time range ([section 2](#without-kafka)). | Values that count from L on. 503 before the first trade, and for a range that ends before it. Streams send nothing before the first trade. The user guide says so. |

The gateway's own trades are those after L. When the memory gives up trades, the newest of these takes the place of L here and in the table. Otherwise the gateway would miss trades that it once had. The own trades cover these requests:

- the newest trades or aggregates, as soon as there are `limit` of them, or at once if the source has no older trade
- a request with `fromId`, if this ID is higher than L
- a time range, if it begins later than the oldest own trade and the gateway reads from Kafka
- `ticker/price`, from the first own trade on

At the reference load 500 trades of BTC-USD take 8 seconds, so `trades` recovers even while ClickHouse is down.

A 24-hour volume that is too low looks correct, so an error is better.

**Rejected.**

- *The trades that a gateway has during its restore, without an error.* The list would be empty or short and look complete. A client that has seen trade 320 would be told that it does not exist.
- *The sum of `tid` - `prev` instead of a comparison of each row.* The sum is equal to the highest `tid` minus the lowest `prev` for each chain. But it can also be equal when one trade became visible late and another one is missing. In a trial with the trades 8, 9, 20, 21 and 23, both numbers were 16 although trade 22 was missing.
- *`tid` without gaps, so that no `prev` is needed.* The `tid` jumps at each start of the engine and when the bridge was away. A jump would look like a loss, or a loss like a jump.
- *A rule that the operator loads a new ClickHouse volume from the start of the log.* The gateways could not see whether he did, and Kafka may no longer have the start.
- *No service at all until the restore is complete.* Depth and live streams do not need ClickHouse and would stop with it.
- *Recent trades in the Kafka checkpoint.* 1,000 trades for each of three symbols are about 0.6 MB as log records of about 210 bytes, almost two thirds of the largest allowed record, every 10 seconds. Older pages would still need ClickHouse.
- *One service that computes and publishes derived data.* It would be a new single point of failure for three symbols that cost each gateway almost nothing.
- *A migration that drops and creates `md.trades_mv`.* Two other views read `md.events_queue` and keep consuming, so the trades in between would be lost.
- *An incremental view for bars.* Kafka delivers at least once, and such a view counts a duplicate twice. The present schema avoids it for the same reason.
- *Bars from raw trades at query time only.* 1,000 daily bars would read about 5.5 billion trades per symbol.
- *Klines and tickers in the Kafka checkpoint.* Each record, written every 10 seconds, would grow by the bars of 32 days.

## 5. Listeners

**Decision.**

| Address | Paths |
|---|---|
| `-addr` (`:8080`) | `/api/v3/*`, `/ws`, `/ws/<stream>`, `/stream`, `/ws-api/v3`, `/v1/*`, `/healthz`, `/readyz`, `/metrics` |
| `-sbe-addr` (off by default, published on `127.0.0.1` in compose) | `/ws`, `/ws/<stream>`, `/stream` with SBE data in binary frames and control replies in JSON text frames |

**Why.** Binance uses the same paths on `stream.binance.com` and `stream-sbe.binance.com`. A client changes only the host, so liquiflow must separate them by address. `@trade` and `@depth` exist on both sides with different content. The flag is off by default so that two gateways on one host do not compete for a port. TLS ends at the load balancer.

**Rejected.** A path prefix such as `/sbe/ws` or a query parameter would need changes in client programs. Selection by `Host` header fails for clients that connect to an IP address. A second listener for the WebSocket API is not needed, because `/ws-api/v3` is a different path.

## 6. Limits

**Decision.** Each limit in the table is a gateway flag with the documented value as its default. 0 turns a limit off, and the memory result of section 8 then no longer holds. The queue of 1,024 entries and the client message of 64 KiB are constants.

| Flag | Default | When exceeded |
|---|---|---|
| `-ws-max-streams` | 1,024 per connection | Error reply to `SUBSCRIBE`, HTTP 400 for a URL |
| `-ws-max-messages` | 5 per second, counting ping, pong and text messages. The fragments of a message count only if they are empty. | Close 1008. It does not apply to `/ws-api/v3`, which uses request weight. |
| `-ws-connect-limit` | 300 attempts per IP in 5 minutes, all WebSocket paths together | HTTP 429 with `Retry-After` |
| `-rest-weight-limit` | 6,000 per IP and minute, REST and WebSocket API together. Opening a WebSocket API connection costs 2. | HTTP 429 with `Retry-After` and code -1003 |
| `-ws-max-lifetime` | 24 hours | Close 1001 |
| `-ws-ping-interval`, `-ws-pong-timeout` | 20 seconds, 60 seconds | Close 1008 |
| `-ws-max-connections` | 11,000 per gateway (not from Binance) | HTTP 503 |
| `-ws-accept-rate` | 2,000 upgrades per second and gateway (not from Binance) | HTTP 503 with `Retry-After` |
| `-ws-max-queue-age` | 5 seconds (not from Binance) | Close 1013 |
| `-request-memory` | 256 MiB for all clients together (not from Binance). The value of the flag is in MiB. | Status 503 |
| `-trusted-proxies` | none (not from Binance) | The peer address is the client IP. |

A client message is limited to 64 KiB, which is enough for 1,024 stream names. A longer one closes the connection with 1009. The minute to complete a message above 512 bytes ([section 3](#3-fan-out)) is a constant as well. The weights of the endpoints are in the [tables below](#rest).

The request weight counts per minute of the gateway's clock, and `Retry-After` is the number of seconds until the next minute. A request that gets 429 adds nothing. A wrong request adds its weight like a correct one. A client has 10 seconds to read a REST reply, because the reply counts against `-request-memory` until then. An answer that waits for ClickHouse gets 503 after 10 seconds, the time limit that Binance documents for a request.

`-trusted-proxies` lists the networks whose `X-Forwarded-For` header is believed. Behind a load balancer it is required. Without it all clients share one IP and the 301st connection in 5 minutes is refused. An IPv6 client is counted by its /64 network.

**Why.** Each gateway counts alone, in memory. The limits protect one gateway, and one gateway's memory is what they must protect.

**Rejected.** A shared counter in Redis would add a dependency to each request for a more exact limit. Automatic bans (HTTP 418) are left out: 429 already protects the gateway, and a ban list needs its own operation. Fixed constants would make a later load test from one machine impossible.

## 7. Several gateways

**Decision.** Gateways share nothing. A load balancer sends a client to any gateway with `/readyz` 200. No session is sticky. Several gateways need `-kafka`, and ClickHouse for equal bars and tickers. All of them read from the same Kafka broker, and each one checks that it is the only one ([section 2](#one-kafka-broker)). A client that changes to another gateway takes a new depth snapshot, and rule 6 of [section 2](#rules-for-a-gateway) keeps its IDs from going back while the operator keeps the [conditions](#conditions).

`/readyz` is 200 when the last answer from Kafka has proven the end of the log, the data is fresh, the first complete 1-second window has begun, the restore has finished or 60 seconds have passed, and the gateway is not draining. `/healthz` keeps its meaning.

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
  G->>C: serverShutdown, T = end of this connection
  Note over G,C: 30 s, connections close evenly with 1001
  C->>L: reconnect
  L->>C: gateway B, same IDs
  G->>O: exit
```

The flag `-drain` sets the 30 seconds. With 0, the gateway leaves out the wait of 5 seconds and closes all connections at once. The process manager must allow 40 seconds before it kills the gateway. A second SIGTERM ends it at once.

**Reconnect storms.** A planned stop of 10,000 clients causes 333 reconnects per second. After a crash all clients return at once, and two limits protect the other gateways. `-ws-accept-rate` spreads the upgrades, and `-ws-max-connections` refuses what does not fit in memory. The depth snapshots cost little, because each is a copy of a small book. With N gateways, plan for (N - 1) × 10,000 clients so that the loss of one leaves room.

**Kafka is a single point of failure in this version.** While the broker is down, all gateways answer the new endpoints with 503 and close their streams with 1012. `/v1` goes on without new events. When the broker is back with its disk and the bridge has written the next record, the gateways serve again, and under the [conditions](#conditions) no ID goes back. In a deployment that needs the guarantee, Kafka does not start again by itself after a crash, so the outage lasts until an operator has read its log ([condition](#conditions)). The clients then all return at once, and `-ws-accept-rate` lets 10,000 of them in within 5 seconds for each gateway. If the disk of the broker is lost, the service needs a new address. The disk therefore needs protection against its own failure, such as a mirror. A backup does not help, because an old copy of the log is not a proof. Several gateways behind a load balancer still work and still protect against the loss of a gateway.

**Why losing one gateway loses no data.** A gateway holds only copies. The engine and the bridge do not wait for it. Under the [conditions](#conditions) of section 2, the log keeps every recorded event for the Kafka retention time, and all gateways use the same IDs. The client takes a new depth snapshot from another gateway. It fetches the trades it missed with `aggTrades` or `historicalTrades` and the last ID it saw plus one. While the new gateway restores its trades, this request can get 503, and the client repeats it. A gateway without ClickHouse does not have trades from before its start and always answers 503 to it. Without Kafka there is no second gateway, and trades from before the start of the gateway are not available.

**Close codes.**

| Code | Meaning | Client action |
|---|---|---|
| 1001 | Planned stop or 24-hour limit | Reconnect and take a new snapshot |
| 1002, 1003, 1007 | The client broke the WebSocket protocol, sent a binary message or sent text that is not UTF-8 | Correct the client, reconnect and take a new snapshot |
| 1008 | Too many messages, no pong, or a message that was not completed in time | Correct the client, reconnect and take a new snapshot |
| 1009 | Message too long | Correct the client, reconnect and take a new snapshot |
| 1012 | The gateway's state restarted or is stale, or nothing proves that it is current | Reconnect and take a new snapshot |
| 1013 | The client was too slow, or the gateway had no memory for a reply | Reconnect and take a new snapshot |

A client that does not read may see a broken connection instead of the code. It never sees a silent gap.

**Rejected.** Sticky sessions add state to the load balancer and gain nothing, because all gateways are equal. Closing all connections at once moves the whole load in one second. Sharing sessions between gateways would need a common store on the path of each message. Several Kafka brokers are later work ([section 2](#one-kafka-broker)).

## 8. Capacity model

**Decision.** One gateway for 10,000 clients is sized at 12 cores, 4 GiB of memory and a 10 Gbit/s network interface, with a flush interval of 20 ms. The calculation gives 3.72 GiB with every memory budget full, and 136 ms from an event to the socket of a healthy connection. The targets are 4 GiB and a p99 of 250 ms. The host must also allow this much TCP memory ([Memory](#memory)). A core means one core of the measured machine.

**What the result is.** It is an estimate with conditions, not a measurement and not a bound for every client. Nobody has run 10,000 clients.

| | Included | Not included |
|---|---|---|
| Delay | from the moment the gateway has read the event, or the event that ends a depth batch, until the kernel has accepted the frame for the client's socket | engine, bridge and Kafka before that; the network and the client after that |
| Connections | healthy ones, whose socket accepts each write at once | connections with a full send buffer, see [below](#connections-that-are-not-healthy) |
| Memory | the Go process and the kernel's socket memory, with every budget below full at the same time | Kafka, ClickHouse, TLS in the gateway, REST connections, clients of `/v1` (each costs a queue of 8,192 slots) |

**Reference load.** C = 10,000 clients on one gateway. Each subscribes to `btcusdt@aggTrade`, `btcusdt@bookTicker` and `btcusdt@depth@100ms`. The engine runs at 500 actions per second over three symbols.

### Event counts

The counts come from `liquiflow-engine --rate 0 --max-actions 100000 --seed 1`, scaled to 500 actions per second (99,894 counted actions, 199.8 seconds). Sizes are those of our own JSON with 8 decimals and 16-digit IDs.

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

The benchmarks of `internal/fanout` measure these values with real connections, except for t_push, which has receivers without a socket.

```sh
go test ./internal/fanout -run '^$' -bench Publish -benchtime 3000x -count 12
go test ./internal/fanout -run '^$' -bench Deliver -benchtime 100x -count 12
go test ./internal/fanout -run '^$' -bench Idle -benchtime 2x -count 5
```

They ran twice, each time in one process, on an Apple M1 Max with Go 1.26.0, while other work kept the machine at a load average between 28 and 113. The times are the fastest of all 24 runs, and the memory values are the higher of two medians. For t_write, each run reports the fastest of its 100 rounds. Only rounds in which every connection waited for its flush interval count, because a write without this wait costs less.

The times depend on the other work on the machine. The median run gave 9.34 µs for t_write and 110 ns for t_push, and the slowest run gave 11.0 µs for t_write. The safety factor below allows 22.7 µs. If you apply the same factor to the medians, the delay is 158 ms and the CPU use is 12.0 cores. The delay target then still holds, but the 12 cores have no reserve. A message needs 5 memory allocations for each variant, for all receivers together.

| Symbol | Meaning | Value |
|---|---|---|
| t_push | queue one shared frame for one of 10,000 receivers | 54 ns |
| t_write | CPU time of one complete write of 3 frames of 170 bytes on loopback: queue the frames, wake the writer, wait for the flush interval, `writev` | 7.58 µs |
| h | heap of an idle connection after a write of 64 frames, with 3 streams and with 1,024 streams | 6,719 and 51,055 bytes |
| s | stack of an idle connection (2 goroutines) | 7,356 bytes |

### Formulas

- m is the number of messages per client and second, and p is their payload in bytes per second.
- g is the number of moments per second at which at least one message becomes ready. It is 67.6 here.
- f is the flush interval, N the number of cores, and S = 3 the safety factor for times.
- N' = 0.75 · N. Go's garbage collector uses 25% of the cores while it marks, and the delay is calculated as if it always did.

| Quantity | Formula |
|---|---|
| Writes per client and second | W = 1 / (f + e^(-g·f) / g) |
| Messages per second | C · m |
| Bandwidth | C · (p + m · header + W · 66), with 2 or 4 header bytes per frame and 66 bytes of Ethernet, IP and TCP headers per write |
| CPU cores | S · C · W · t_write |
| Time of one round (one message to all clients) | T = C · t_push + C · t_write / N' |
| Fan-out delay of a healthy connection | D = A + max(f, S · T) + 2 · S · T + R |
| Live Go memory | L = B + C · (heap + stack + queue) |
| Kernel memory | K = C · (send buffer + receive buffer + socket structures) |
| Process memory | `GOMEMLIMIT` + K + 64 MiB for the program itself, as long as L stays below `GOMEMLIMIT` |

A is a budget of 5 ms to apply an event, encode it and walk the subscriber lists. R is a budget of 50 ms for timers, the scheduler and pauses of the garbage collector. Both are [not measured](#not-measured-yet).

Each connection has at most one entry in the run queue. A message waits until its connection may write again and then for one round. The second round is a reserve, because Go does not promise to run goroutines in the order in which they became ready. If a round takes longer than f, each connection writes once per round with more frames per write, so the queue of the scheduler does not grow.

### Delay

| Part | Calculation | Result |
|---|---|---|
| Apply, encode and walk the lists (A) | budget | 5 ms |
| Wait for the flush interval or the round | max(20, 3 × 8.97) | 26.9 ms |
| Two rounds | 2 × 3 × 8.97 | 53.8 ms |
| Timers, scheduler and collector pauses (R) | budget | 50 ms |
| **Fan-out delay of a healthy connection** | | **136 ms**, target 250 ms |

One round takes T = 0.54 ms + 10,000 × 7.58 µs / 9 = 8.97 ms. The 114 ms that are left can absorb a larger R, or unit costs of 7.2 times the measured values instead of 3.

#### Connections that are not healthy

A write waits only when the socket's send buffer is full. The buffer holds between 1.3 seconds (busiest second, combined payload, 1,300 bytes of kernel overhead per write) and 6.9 seconds (average, raw payload, no overhead) of the reference streams. This range is an estimate. A connection is therefore healthy as long as the client has acknowledged everything that was sent more than about 1.3 seconds ago. A client that reads more slowly than the streams run is not healthy, even if it acknowledges all the time.

- A write that waits 500 ms is possible on a connection that is not healthy, and the gateway does not close it yet. Its messages reach the socket up to 5 seconds late, and the client later still. After 5 seconds the age limit of [section 3](#3-fan-out) closes the connection.
- The value of 136 ms is therefore no p99 over all deliveries. The p99 over all deliveries stays within 250 ms only while fewer than 1% of them go to connections that are not healthy. For the reference load this means fewer than 100 of the 10,000 clients.
- `/metrics` counts the connections whose current write waits and shows the delay as a histogram, so that an operator can check this condition.

### Memory

The code enforces the limit in each line, except where "budget" or "test" is written.

| Part | What limits it | Amount |
|---|---|---|
| Shared frames that a slow client still holds | A frame leaves every queue within 5 seconds. All streams of all three symbols in all variants are about 1 MB per second, so 5 MB. Merges of three books with 50,000 levels each add 41 MB. The klines, tickers, average prices and partial depths in JSON are 0.45 MB of the 1 MB. `BenchmarkFrame` shows their sizes in the longest form: 404 bytes for a kline, 478 for `@ticker`, 226 for `@miniTicker`, 365 for `@ticker_1h` and 1,367 for `@depth20`. The other sizes are assumed. | budget 64 MiB |
| Client messages above 512 bytes, and replies for one client | `-request-memory`, one counter for REST and WebSocket. The largest reply is about 480 KB. | 256 MiB |
| Kafka client | fetch size | budget 64 MiB |
| Bars, books, recent trades, `/v1` journal | fixed sizes | budget 72 MiB |
| **B, common part** | | **456 MiB** |
| Heap per connection with subscriptions and limits, and one write of 64 entries | `TestIdleConnectionHeap` fails above 64 KiB, also with 1,024 streams. The design budget is 16 KiB, for a few streams. | test 64 KiB |
| Stacks per connection | 7.4 KB measured when idle | budget 16 KiB |
| Queue per connection | 1,024 entries of 16 bytes | 16 KiB |
| **L, live Go memory** | 456 MiB + 10,000 × 96 KiB | **1.36 GiB** |
| Go process | `GOMEMLIMIT=2304MiB`, 1.65 times L | 2.25 GiB |
| Program outside the Go runtime | assumed | budget 64 MiB |
| Send buffers, all full | `SO_SNDBUF` 64 KiB, which Linux doubles | 1.22 GiB |
| Receive buffers, all full | `SO_RCVBUF` 8 KiB, which Linux doubles | 0.15 GiB |
| Socket structures | assumed 4 KiB per connection | budget 0.04 GiB |
| **Process and kernel** | | **3.72 GiB**, target 4 GiB |

- `GOMEMLIMIT` is a soft limit of the Go runtime. The gateway sets it at start, unless the environment does. It holds because the live memory is far below it. The collector has 65% of headroom in the worst case. With the design budget of 16 KiB per connection the live memory is 0.90 GiB, and the collector starts at twice that, as `GOGC=100` says.
- The queue limit counts entries, not bytes. The bytes are limited by the age limit for shared frames and by `-request-memory` for frames with one receiver.
- At `-ws-max-connections` (11,000) the sum is 3.87 GiB and the headroom 55%. With 12,000 it would pass 4 GiB.
- Linux limits the memory of all TCP sockets together to about 9% of the machine's memory by default (`net.ipv4.tcp_mem`). The 1.4 GiB above, and the 1.55 GiB at 11,000 connections, need a machine with more than 16 GiB or a higher value of this setting.
- The present design needs 2 × 10,000 × 220,240 bytes = 4.1 GiB for idle connections alone.

### CPU and bandwidth

The replay of the recorded messages gave W = 42.8. The formula gives 42.0.

| Quantity | Calculation | Result |
|---|---|---|
| Messages | 10,000 × 110.6 | 1.11 million per second |
| Bandwidth, raw | 10,000 × (18,630 + 325 + 2,825) | 218 MB/s, 1.74 Gbit/s |
| Bandwidth, combined | 10,000 × (22,870 + 442 + 2,825) | 261 MB/s, 2.09 Gbit/s |
| CPU | 3 × 10,000 × 42.8 × 7.58 µs | 9.7 of 12 cores |
| CPU, busiest second (W ≤ 50) | 3 × 10,000 × 50 × 7.58 µs | 11.4 of 12 cores |
| CPU while the collector marks | 9.7 + 3 | 12.7, more than the 12 cores |

While the collector marks, the cores are saturated. A round then takes 26.9 ms, which is longer than the flush interval, and each write carries more frames. The delay above already assumes this. The CPU numbers leave out the feed, encoding, statistics, readers and pings, which do not grow with the number of messages times the number of clients.

The choice of the flush interval follows from the same numbers.

| Flush interval | Writes per client and second | Average added delay | Cores with S = 3 |
|---|---|---|---|
| none, one write per message (6.16 µs for a single frame) | 110.6 | 0 ms | 20.4 |
| 0 ms, only what is ready together | 67.6 | 0 ms | 15.4 |
| 10 ms | 58.4 | 2.3 ms | 13.3 |
| **20 ms** | **42.8** | **7.6 ms** | **9.7** |
| 50 ms | 19.9 | 23.6 ms | 4.5 |

The first two rows are a little too high, because these writes would not need a timer.

### Sensitivity

- *Event rate.* W cannot pass 1/f = 50, so five times the events cost about one sixth more writes. Bandwidth grows in proportion, to 7.8 Gbit/s raw and 9.6 Gbit/s combined. The network is the first limit.
- *Unit costs.* With 3.7 times the measured values the 12 cores are full and D is 154 ms. D reaches 250 ms at 7.2 times. Each write then carries more frames. Connections are not lost.
- *Several hot symbols.* Clients that split over symbols cause shorter rounds. Clients that subscribe to three symbols triple p.

### Not measured yet

| Input | Used here | Measured by |
|---|---|---|
| Write cost on Linux with a real network interface | loopback on macOS × 3 | a later test on separate machines |
| Time to apply and encode (A), about 700 encodings per second and variant, 3,500 if all variants are in use. Only the encoding of SBE events is [measured](#sbe-streams). `BenchmarkFrame` in `internal/spot` encodes the messages of `streams-1` and `streams-2`. It has not been used for a measurement of time. | budget 5 ms | `capacity` |
| Timers, scheduler and collector pauses (R) | budget 50 ms | `capacity` for one process, a later test under load |
| Stack of a busy connection | budget 16 KiB | `capacity` |
| Even use of all cores, order of goroutines, t_push and t_write on Linux | N' cores in full, one round in reserve, measured values × 3 | a later test on separate machines |
| CPU for feed, encoding, statistics, readers and pings | left out of the CPU numbers | `capacity` |
| Kernel memory of a socket, and how it counts small segments | 4 KiB, 1.3 to 6.9 seconds | a later test on separate machines |
| Share of clients that are not healthy | condition, below 1% | operation |
| Handshake cost during a reconnect storm | not included | `capacity` |

`cmd/lfcapacity` will replace those assumptions that a single process can measure with values from the finished code.

**Rejected.** A load test was ruled out for now, because this machine cannot carry it. With 8 cores the delay would be 174 ms, but the average load would already need 9.7 cores. A flush interval of 50 ms halves the CPU again but adds 16 ms to each message on average, and the target does not need it. Sizing by average cost without a safety factor would hide that the unit costs come from another operating system. A shorter age limit, such as 250 ms, would bound the delay of every delivered message, but it would disconnect clients on a mobile network for each short pause.

## Packages

```text
engine/src/          level, book and heartbeat events, tid, aid, instruments, run, ID file, setup command, one consumer with -connect, time
internal/feed/       new event types, full book of a symbol, place of the log; feedtest has an engine for tests
internal/bridge/     check of each hello against run, max_id and max_ts; source of the log; prev of each trade
internal/kafkalog/   check of the only broker with the end of the log; full book, run, max_id, max_ts, source, place, decimals and last_trade in the checkpoint; shared or local loss
internal/hub/        /v1 only; drops book events
internal/server/     existing routes; accepts level and heartbeat in ?types=; mounts the new endpoints
internal/metrics/    gets a histogram type
internal/market/     full book, trades, aggregate trades, best bid and ask, decimal strings
internal/stats/      bars, klines, tickers, average price, restore from ClickHouse
internal/history/    ClickHouse queries by trade ID and by bar
internal/fanout/     stream registry, connection reader and writer, limits, drain
internal/budget/     the counter behind -request-memory
internal/sbe/        SBE encoders
internal/spot/       REST, streams, WebSocket API, request weight, errors
cmd/lfcapacity/      capacity calculation
examples/            local order book client, SBE decoder client
```

`internal/fanout` and `internal/sbe` import no other liquiflow package except `internal/metrics` and `internal/budget`. `internal/market` does not import `internal/spot`.

## Interfaces between the work items

Names may change in the implementation. The behavior in the comments may not, unless the change also corrects this document.

```go
package feed

// An Event from the Kafka log also has the content of its record headers.
type Event struct {
	// ...
	LogSource string // source of the log, "" for none
	LogPlace  Place  // of a hello
	Prev      int64  // of a trade: the trade before it in the log, 0 for none
}

// Place says which log a program reads. The bridge writes it into each hello and
// each checkpoint.
type Place struct {
	Cluster string
	Broker  int32
	Topic   TopicID // of the events topic, 16 bytes
}

// Hello has the fields of a hello event that only some consumers need.
func ParseHello(raw []byte) (Hello, error)

// Book is the full book of a symbol. ParseBook makes one from a book event, and
// NewBook an empty one after a hello without "snapshot". Apply returns
// ErrUpdateGap and changes nothing if the u of a level event is not U + 1.
func ParseBook(ev Event) (*Book, error)
func NewBook(idBase int64) *Book
func (b *Book) Apply(ev Event) error
```

```go
package kafkalog

// Check has the names of both topics. Use gives it a new connection to Kafka and
// lets it read flush.messages again. Place is that of the latest complete answer.
func (c *Check) Use(conn kmsg.Requestor)
func (c *Check) Place() feed.Place

// Bounds asks the broker for the ends of the log and then for the metadata, never
// from a cache, and applies points 1 to 4 of the check of section 2, "One Kafka
// broker". For point 4 it uses the last reading of flush.messages, which can be up
// to a second old. The bridge and the gateway use the same code. epoch is the present
// leader epoch. The gateway compares it with that of the record before end (point 5).
// ErrNoAnswer ends with the next complete answer. ErrPlace says that Kafka shows
// something else than the one broker or another flush.messages than 1, and stays
// until a restart.
// The questions go through an interface, so tests need no Kafka.
func (c *Check) Bounds(ctx context.Context) (start, end int64, epoch int32, err error)
```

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
	Prev               int64 // the trade before it in the log, 0 for none (section 4)
	Time               int64 // engine ts in nanoseconds
	BuyerMaker         bool
}

type AggTrade struct {
	ID, FirstID, LastID, Px, Qty, Time int64
	BuyerMaker                         bool
}

type BBO struct{ Bid, Ask Level } // a zero Level is an empty side

// AppendDecimal appends v × 10^-dec with exactly 8 decimals.
func AppendDecimal(dst []byte, v int64, dec int) []byte

// Update is the effect of one order action, or a merge after a hole. FirstID and
// LastID are the update IDs (U and u) that it covers. FirstID is 0 if the book has
// not changed. A merge can have IDs and no levels.
type Update struct {
	Sym             *Symbol
	FirstID, LastID int64
	Time            int64
	Trades          []Trade
	AggTrades       []AggTrade
	Bids, Asks      []Level // changed levels, new totals, 0 removes
	BBO             *BBO    // nil if unchanged
}

type Listener interface {
	OnUpdate(*Update) // on the feed goroutine; must not block or keep the slices
	// OnBatchEnd ends the depth batches of this window length: the engine ts
	// entered a new window, a window of 10 or 50 ms ended without an event (gateway
	// rule 5), the log has a hole, or a merge was just delivered.
	OnBatchEnd(window time.Duration)
	// OnTime reports that the feed time of the symbol has entered a new second
	// (gateway rule 11). It waits while a trade of the symbol is not published.
	OnTime(sym *Symbol, ts int64)
	OnRemoved(*Symbol) // gateway rule 9: close the streams of this symbol, which Symbols already lacks
	OnRestart()        // missed events, or refusal (rule 7): close all streams with 1012
}

// Config describes where the events come from. Without Kafka, Trades refuses every
// range by time. History says that trades from before the start can be restored: the
// gateway reads from Kafka and ClickHouse is configured. MaxAge is -max-data-age.
type Config struct {
	Source         string // the flag -source
	Kafka, History bool
	MaxAge         time.Duration
}

func NewState(l Listener, c Config) *State
func (s *State) Apply(ev feed.Event) // without Kafka
func (s *State) Disconnected()       // without Kafka
func (s *State) Watch(ctx context.Context) // enforces the age limit, ends short windows on time

// NewLog returns the reader of the log for s. Run applies the events of the log and
// ends when only a restart of the gateway can help.
func NewLog(s *State, opts []kgo.Opt, topic, checkpoints string) *Log
func (l *Log) Run(ctx context.Context) error

// Err is nil while the end of the log is proven, the data is complete and fresh
// and the first complete window has begun. Every query returns it.
func (s *State) Err() error

// Sync returns when every record is applied that was in the log when Sync was
// called. The caller calls it after a request has arrived and before it answers
// or subscribes (gateway rule 6). It returns an error at once if the end is not
// proven, and OnRestart has then closed the streams. Without Kafka it waits only for
// the event that is being applied.
func (s *State) Sync(ctx context.Context) error

func (s *State) Symbols() []*Symbol
func (s *State) Depth(sym *Symbol, limit int) (u int64, bids, asks []Level, err error)
func (s *State) BBO(sym *Symbol) (u int64, best BBO, err error)

// LastTrade returns the trade with the last price. ok is false if the source has
// no trade yet.
func (s *State) LastTrade(sym *Symbol) (t Trade, ok bool, err error)

// Range selects trades by count, by ID or by time. A field that the client did
// not send is -1, because 0 is a valid fromId and a valid startTime.
type Range struct {
	Limit      int
	FromID     int64 // of a trade for Trades, of an aggregate for AggTrades
	Start, End int64 // engine ts; End is the last nanosecond of the client's endTime
}

// Page is the part of an answer that is in memory, copied in one step. If Older
// is not 0, the range also needs trades up to this trade ID. Only ClickHouse has
// them, and its rows must form a chain from this trade to before the range
// (section 4).
type Page[T Trade | AggTrade] struct {
	Items  []T // whole aggregates only
	Older  int64
	Source string // for the query to ClickHouse; not always Config.Source, see "any"
}

// Trades and AggTrades apply gateway rule 10. They return ErrTrades if the answer
// cannot be complete, even with the help of ClickHouse.
func (s *State) Trades(sym *Symbol, r Range) (Page[Trade], error)
func (s *State) AggTrades(sym *Symbol, r Range) (Page[AggTrade], error)

// Wanted returns L, the trade that ClickHouse must hold before the restore of the
// symbol can continue, and the first own trade, 0 if there is none yet. If ClickHouse
// has own and not last, there is a gap at last. source is the one to ask for. ok is
// false while L is unknown.
func (s *State) Wanted(sym *Symbol) (source string, last, own int64, ok bool)

// AddHistory completes the restore of the symbol. last is the result of Wanted from
// before the query. If it has changed since then, AddHistory returns false and the
// caller starts again. older is the chain that ends at last and begins with a whole
// aggregate. It is empty if there is a gap at last. next is the trade that the first
// one of older names, or last if older is empty. 0 says that the source has none.
// They are not used if own trades have already left the full memory.
func (s *State) AddHistory(sym *Symbol, last int64, older []Trade, next int64) bool
```

```go
package fanout

// Options are the limits of sections 3 and 6. DefaultOptions returns their
// defaults, without RequestMemory.
type Options struct{ /* ... */ }

func New(o Options) *Registry

type Mode uint8

const (
	Ordered Mode = iota // every frame, or the connection closes with 1013
	Latest              // for a blocked client, a newer frame replaces an unsent one
)

type Variant uint8 // meaning defined by the caller

// Frame is a complete unmasked WebSocket frame and the time of its publication,
// from which the age limit counts. It is never modified.
type Frame struct{ /* ... */ }

func NewFrame(binary bool, payload []byte) *Frame

// Stream returns the stream with this name and creates it if needed. The
// caller checks names from clients first, so they cannot create streams.
func (r *Registry) Stream(name string, mode Mode) *Stream

// Publish calls encode at most once for each variant that has a subscriber.
// It never waits for a socket.
func (s *Stream) Publish(encode func(Variant) *Frame)

// HasSubscribers lets a caller leave out a value that nobody gets.
func (s *Stream) HasSubscribers() bool

// Close closes every connection that subscribes to the stream.
func (s *Stream) Close(code ws.StatusCode, reason string)

type ConnOptions struct {
	OnText      func(*Conn, []byte) // on the reader goroutine, must not keep the bytes
	MaxMessages int                 // per second, 0 for /ws-api/v3
	Session     any                 // of the caller; Conn.Session returns it, for example to the notice of Drain
	Refuse      func(w http.ResponseWriter, status int, reason string) // answers what Accept refuses, nil for plain text
}

// Accept checks the connection limits, upgrades the request and starts the
// two goroutines of the connection. After an error it has answered the request.
func (r *Registry) Accept(w http.ResponseWriter, req *http.Request, o ConnOptions) (*Conn, error)

// Subscribe takes effect before it returns: every later Publish reaches c.
// For a stream that c already has, it changes the variant.
func (c *Conn) Subscribe(v Variant, streams ...*Stream) error

// Unsubscribe also removes the unsent Latest frames.
func (c *Conn) Unsubscribe(streams ...*Stream)

func (c *Conn) Streams() []*Stream

// Send queues a reply, ordered. Its bytes count against the request memory until
// the kernel has them.
func (c *Conn) Send(f *Frame) error

// Close sends what is queued and then a close frame.
func (c *Conn) Close(code ws.StatusCode, reason string)

func (r *Registry) CloseAll(code ws.StatusCode, reason string)

// StopAccepting refuses new connections with 503 from now on.
func (r *Registry) StopAccepting()

// Drain sends each connection its own form of serverShutdown and closes them
// evenly over the window. Without a notice it only closes them.
func (r *Registry) Drain(ctx context.Context, notice func(c *Conn, left time.Duration) *Frame, window time.Duration)

func (r *Registry) Metrics() []metrics.Metric

// ClientIP returns the address that the limits for each client count. REST uses
// it too.
func ClientIP(req *http.Request, trusted []netip.Prefix) netip.Addr
```

```go
package budget

// Bytes is the counter behind -request-memory. cmd/liquiflow creates one with New
// and gives it to fanout and spot. 0 and a nil *Bytes mean no limit.
func New(limit int64) *Bytes

// The caller calls release exactly once.
func (b *Bytes) Reserve(n int) (release func(), ok bool)
```

```go
package spot

// Options has the request weight per client and minute, the trusted proxies, the
// counter behind -request-memory and the registry of the WebSocket connections.
func New(m *market.State, s *stats.Stats, o Options) *API

// ServeHTTP answers /api/v3/*.
func (a *API) ServeHTTP(w http.ResponseWriter, r *http.Request)

// ServeWebSocket opens a connection at /ws-api/v3.
func (a *API) ServeWebSocket(w http.ResponseWriter, r *http.Request)

// A method checks the parameters of one kind of request and returns its weight
// and the function that answers it. REST and the WebSocket API use the same
// methods. A parameter is text, and a list is the text of a JSON array.
type method struct {
	params []string
	plan   func(*API, *params) (weight int, answer answer)
}

type answer func(context.Context) (Result, error)

// Error has the HTTP status and the code and msg of the body. It is a Result too.
// Now and RetryAt are only set for a 429 of the WebSocket API.
type Error struct {
	Status, Code int
	Msg          string
	Now, RetryAt int64
}

// Result is an answer. Both forms are made from the same integers.
type Result interface {
	AppendJSON(dst []byte, microseconds bool) []byte
	sbe.Message
}
```

The `stats` and `sbe` work items define the API of their packages. `internal/stats` lets its caller read the values and publish them in one step under the mutex of the symbol (gateway rule 6). The encoders of `internal/sbe` append to the caller's buffer and allocate only if it is too small. They return an error if a string or a group is longer than its length field allows. In an SBE session, the WebSocket API therefore refuses a request with an `id` of more than 254 bytes with -1135, and its error response has an empty `id`.

These conventions apply to all work items.

- Prices and quantities in JSON are strings with exactly 8 decimals. Values are computed as integers and never as floating point numbers.
- SBE uses the exponent -8 for prices and quantities, so its mantissas are the JSON digits without the point.
- `E` of trade and depth events is the engine's `ts` of the newest event included. Depth batches end at the same record on every gateway, so `U`, `u` and `E` are equal everywhere. The exception for SBE is in gateway rule 5. Partial depth streams use the same windows. The `eventTime` of an SBE event is the same value in microseconds. In `DepthSnapshotStreamEvent` it is the `ts` of the newest event of any kind that the gateway had when the window ended, so two snapshots in a quiet market can have the same one. `E` of timed streams is the feed time of the values, so all event times on a connection come from one clock.
- `T` of a trade is its `ts`. `T` of an aggregate trade is the `ts` of its first trade. A time range selects aggregates by this `T` and never cuts one. The buyer is the maker when `aggressor` is `sell`.
- Kline and ticker streams send at the same record on every gateway (gateway rule 11). Gateways that have the same history therefore send the same messages, also when one of them has just started. Only the first arrays after a restore can differ. The gateway has sent none during the restore, so they list every change since it began to serve.

## Work items

| Work item | Delivers | Needs |
|---|---|---|
| `engine` | events of section 1, ID file with its setup command and update, bridge rules, the check of the only Kafka broker with its cases b, c, e, i, k and l for the bridge, both topics with factor 1, one consumer with `-connect`, record headers `source`, `prev` and place, checkpoint with `run`, `max_id`, `max_ts`, the source, the place, the names and decimals of the symbols and `last_trade`, compose settings with the setup, `KAFKA_LOG_FLUSH_INTERVAL_MESSAGES`, `KAFKA_LOG_DIRS`, `KAFKA_RESTART` and a named volume for the ID file | this document |
| `fanout` | `internal/fanout`, metrics, micro-benchmarks | this document |
| `sbe` | `internal/sbe`, conformance script | this document |
| `market` | `internal/market`, the flag `-source`, the check of the only Kafka broker in the gateway with its cases a to m, refusal at once, `/readyz`, the cases of section 2 as tests | `engine` |
| `rest-1` | exchange information, depth, recent trades, price and book tickers, request weight | `market` |
| `stats` | `internal/stats`, ClickHouse schema with `prev` and `source`, chain check, migration, restore of trades and bars. Until it is merged, a gateway answers as without ClickHouse. | `market` |
| `streams-1` | control messages, trade, book ticker and depth streams, the flags of [section 6](#6-limits) for WebSocket connections, `-request-memory`, `-ws-flush-interval` and `-drain` | `market`, `fanout` |
| `rest-2` | historical and aggregate trades, klines, statistics | `rest-1`, `stats` |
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
| `GET /api/v3/trades` | supported | 25 | memory, 503 while trades are missing (gateway rule 10) |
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

Excluded paths answer HTTP 404 with a JSON error body and the code -1020. Another method than `GET` or `HEAD` on a supported path gets 405 with the same code.

The documentation leaves some points open. liquiflow decides them as follows.

| Point | Decision |
|---|---|
| Unknown parameter | -1104, or -1101 on a path without parameters |
| Parameter sent twice | -1101 |
| Empty parameter | -1105. A mandatory one that is missing gets -1102. |
| `symbols` that is no JSON array of strings, or a name with other characters than a symbol can have | -1100. A well-formed name that does not exist gets -1121. The documentation also has -1135 for bad JSON, but [a report about the live API](https://caso2.com/python-binance-jp-api/) shows -1100 for such a list. |
| `limit` of 0, with other characters than digits, or above 2^31 - 1 | -1130, -1100, -1018 |
| `fromId`, `startTime` or `endTime` with other characters than digits, also a minus sign, or above 2^63 - 1 | -1100, -1018 |
| Unit of `startTime` and `endTime` | Microseconds from 10^14 on, else milliseconds. As milliseconds, 10^14 is in the year 5138, as microseconds in 1973. |
| `startTime` after `endTime` | An empty list |
| `fromId` of `aggTrades` with `startTime` or `endTime` | -1128. The WebSocket API documentation forbids this combination, the REST documentation does not mention it. |
| Wrong `timeZone` or `windowSize` | -1130. A wrong `interval` or `type` has codes of its own, -1120 and -1139. |
| `ticker` or `ticker/tradingDay` without `symbol` and `symbols` | -1102. `ticker/24hr` then answers for all symbols, because the documentation has a weight for this request. |
| More than 100 names in `symbols` of a ticker with statistics | -1130 |
| `limit` above the maximum | The maximum counts. The documentation says so for `depth`, and the other paths do the same. |
| Order of several symbols | That of `exchangeInfo`, also if the request names them in another order |
| A symbol without a trade, or without one side of the book | Price and quantity `0.00000000` |
| A window without a trade | What its trades would show is `0.00000000`, `firstId` and `lastId` are -1 and `count` is 0. `prevClosePrice` and the best prices of `ticker/24hr` do not depend on it. |
| A kline without a trade | Its four prices are the last price before it, the rest is 0. Before the first trade of a symbol there is no kline. |
| `3d` klines | They count from 1970-01-01, in the time zone of the request |
| `uiKlines` | The documentation does not say how these klines are modified. They are equal to those of `klines`. |
| `msg` | Our own text. Programs must look at `code`. |
| `rateLimits` | Only `REQUEST_WEIGHT`, because no other documented limit exists here |
| `orderTypes` and the flags of a symbol | What the simulated engine matches: limit and market orders, and none of the optional features |
| `maxPrice` | 0, which means no maximum |
| `maxQty`, `maxNotional` | The engine has no maximum. These fields have no value for that, so they show the largest number that 64 bits hold with 8 decimals. |
| `ping` and `time` while the gateway [refuses](#rules-for-a-gateway) | 503 with -1001, like every other path |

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

The replies to control messages have the documented form. Binance shows the `id` only in the error for an unknown property, so the other documented errors do not have it. The documentation leaves the following cases open.

| Case | Behavior |
|---|---|
| `SUBSCRIBE` with a stream that does not exist or is not supported, also with a symbol in capitals | `{"code":2,"msg":"Invalid request: unknown stream …","id":…}`. No stream of the request is added. In a URL, HTTP 400 |
| `SUBSCRIBE` with more streams than `-ws-max-streams` allows | Error with code 2 and the `id`. No stream of the request is added. In a URL, HTTP 400 |
| `SUBSCRIBE` while the gateway cannot prove within 1 second that its data is current | Error with code -1001 and the `id`. If the gateway refuses at once ([rule 7](#rules-for-a-gateway)), the connection is closed instead |
| `UNSUBSCRIBE` with a stream that the connection does not have | `"result":null`, because the result is the one that the client wants |
| Several streams in `/ws/<stream>`, separated by slashes | The connection gets all of them, as after `SUBSCRIBE` |
| Start of the streams in a URL | A moment after the 101 response. Events in between are not sent. The reply to `SUBSCRIBE` comes after the start. |
| `id` with hyphens or underscores | Accepted, because a UUID with 36 characters has hyphens |
| `id` with JSON escapes, such as `"\u00411"` | The same as `"A1"`. The reply has the ID without escapes. |
| Other values of `timeUnit` | HTTP 400 |
| A plus sign in `/stream?streams=`, as in `@kline_1d@+08:00` | Accepted as it is and as `%2B` |
| End of a bar | One message with `x` = true in the first second after the bar. The first message of the next bar follows one period later. Each message of `@kline_1s` is therefore a closing message. |
| A bar without trades | It has the price of the trade before it, `n` = 0, and `f` and `L` = -1. Before the first trade of the symbol there are no messages. |
| `B` of a kline | `"0"`, because the field has no meaning |
| A ticker without trades in its window | All prices and quantities are 0, and `F` and `L` are -1 |
| `@avgPrice` while the price stays the same | One message per second |
| "Changed" in `!miniTicker@arr` and `!ticker_*@arr` | A field other than `E`, `O` and `C` differs from the last second in which the gateway knew the numbers of the symbol, or else from the moment in which it began to serve. A trade that leaves the window is a change too, but not for the mini ticker if an equal trade arrives in the same second. If no symbol has changed, there is no message. The gateway can calculate the numbers of an earlier moment for one minute. If a restore takes longer, the first `!miniTicker@arr` after it can lack a symbol whose only change is a trade that has left the 24 hours, and can have one whose trades have been replaced by equal ones. |
| `Origin` header | Ignored. The data is public, and there are no cookies. |

### SBE streams

The schema is 1:0. All of these streams are on `-sbe-addr`.

| Stream | Status | Speed | Message | Mode |
|---|---|---|---|---|
| `<symbol>@trade` | supported | real time | `TradesStreamEvent` | ordered |
| `<symbol>@bestBidAsk` | supported | real time | `BestBidAskStreamEvent` | latest |
| `<symbol>@depth` | supported | 10 ms | `DepthDiffStreamEvent` | ordered |
| `<symbol>@depth20` | supported | 50 ms | `DepthSnapshotStreamEvent` | latest |

The size of an event follows from the schema. Here n is the number of trades, or of levels on both sides together, and s is the length of the symbol (7 for BTCUSDT).

| Message | Bytes | Example |
|---|---|---|
| `TradesStreamEvent` | 33 + 25n + s | 65 for one trade |
| `BestBidAskStreamEvent` | 59 + s | 66 |
| `DepthDiffStreamEvent` | 43 + 16n + s | 146 for 6 levels |
| `DepthSnapshotStreamEvent` | 35 + 16n + s | 682 for 40 levels |

- One side of a depth event holds at most 65,534 levels. The encoder returns an error for more. The gateway then closes the SBE connections with this stream with 1012, because one update ID cannot be split over two events. It does the same if a price or quantity times 10^8 needs more than 64 bits.
- The trades of an action that have the same time in microseconds share one `TradesStreamEvent`, because the message has one `transactTime` for all its trades.
- The windows end as in section 2, rule 5. `@depth20` comes every 50 ms and a change in `@depth` after its window of 10 ms, also in a quiet market.
- Control messages, limits, close codes and drain are those of the JSON streams. Both listeners count against the same limits.
- Encoding one of these examples takes less than 1 µs and no allocation, so 700 encodings take less than 1 ms. The slowest of 13 short runs per example of `go test -run '^$' -bench StreamEvents ./internal/sbe` needed 0.75 µs, on an Apple M1 Max with other work on all cores.
- `scripts/sbe_conformance.sh` downloads the official schema files and compares every field of the messages that `internal/sbe` encodes.

The documentation leaves these points open, or describes them for the JSON streams only.

| Case | Behavior |
|---|---|
| Events on `/stream`, or with the property `combined` | The same binary frames as on `/ws`. An event names its symbol and its type itself. The property can be set and read, and changes nothing. |
| `serverShutdown` on `/stream` | Without the wrapper of a combined stream, because the SBE documentation shows only this form |
| `timeUnit` | Applies to `serverShutdown`, whose times are in milliseconds by default. Events always have microseconds. |
| An empty side in `BestBidAskStreamEvent` | Price and quantity 0, because these fields cannot be null |
| A JSON stream name such as `btcusdt@aggTrade` or `btcusdt@depth@100ms` | An unknown stream, as `btcusdt@bestBidAsk` is on `-addr` |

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

A connection handles one request at a time, on its reader goroutine, so the replies have the order of the requests. The documentation leaves these points open.

| Point | Decision |
|---|---|
| Unknown method | Status 400 with -1020. [errors.md](https://github.com/binance/binance-spot-api-docs/blob/master/errors.md) has no code of its own for it. |
| Message that is no JSON object, `method` that is no string, `params` that is no object | Status 400 with -1135 |
| `id` that is missing, a fraction, or an integer of more than 64 bits | Status 400 with -1135, and the `id` of the reply is `null` |
| Names in `params` | Those of the REST path, also in the errors. `apiKey` is ignored, as the header `X-MBX-APIKEY` is. |
| `ticker.tradingDay` without `symbol` and `symbols` | All symbols. Only the REST documentation says that one of the two must be sent. |
| `ticker` without `symbol` and `symbols` | With `symbolStatus`, all symbols that have this status, else -1102. The documentation wants one of the two parameters, but also says that `symbolStatus` filters all symbols. |
| Weight of these two methods for all symbols | 4 for each symbol of the gateway, at most 200, also for symbols that `symbolStatus` excludes |
| Type of a value in `params` | A number or boolean may also be sent as a string. `null` counts as an empty parameter. |
| Weight of a wrong request | That of the method. 1 if the method is unknown or the message cannot be read |
| Status 429 | `error.data` has `serverTime` and `retryAfter`, the start of the next minute. In REST, the header `Retry-After` says the same. |
| Reply for which `-request-memory` has no room | Status 503 with -1001. Close code 1013 if this error has no room either |
| `returnRateLimits` other than `true` and `false` | -1130 |
| Unknown parameter in the URL | Ignored |
| Refusals before the upgrade | JSON with `code` and `msg`, also in an SBE request. 429 has -1003 and 503 has -1001. A request that is no WebSocket handshake gets -1020. |
| State of the gateway that is not proven | An upgrade gets 503. Open connections are closed with 1012, as those of the streams are. A client behind a load balancer then finds another gateway and does not stay on one that answers every request with 503. |

### SBE for REST and the WebSocket API

The schema is 3:5 only. Binance released 3:6 on 2026-11-12 and marks 3:5 as deprecated. It supports a deprecated schema for at least 6 months, so 3:5 is valid until 2027-05-12 or later. In the messages this API sends, 3:6 differs in three optional flags of `ExchangeInfoResponse` and in the shutdown time of `ServerShutdownEvent`. `internal/sbe` keeps the version in one constant so that the later change stays small. Version 3:6 was rejected for now because the plan for this API fixes 3:5.

| Message | Used for |
|---|---|
| 50, 100 to 103 | WebSocket wrapper, error, ping, time, exchange information |
| 200 to 216 | depth, trades, aggregate trades, klines, average price, all tickers |
| 610 | `serverShutdown` in SBE sessions of the WebSocket API |
| 104, 105, 217 to 219 | not used, their endpoints are excluded |

Both forms of an answer come from the same integers. `TestSameValues` in `internal/spot` asks for each path as REST JSON, REST SBE, WebSocket JSON and WebSocket SBE. It reads the binary messages with a decoder that does not use `internal/sbe`, and compares all values.

| Point | Decision |
|---|---|
| Only `application/sbe` in `Accept`, and `X-MBX-SBE` is missing or is not `<ID>:<VERSION>` | HTTP 400 with -1152 in SBE |
| Only `application/sbe` in `Accept`, and another schema than 3:5 | HTTP 400 with -1153 in SBE |
| `application/json` in `Accept` as well, and `X-MBX-SBE` has one of these errors | The answer in JSON |
| `*/*` in `Accept` | It names neither form, so it has no effect. |
| A type with `q=0` in `Accept` | It counts as missing, because `q=0` means [not acceptable](https://www.rfc-editor.org/rfc/rfc9110.html#section-12.4.2). Other weights have no effect. A client that refuses both forms gets JSON. |
| `sbeSchemaId` or `sbeSchemaVersion` missing or no number, or another schema | HTTP 400 with -1152 or -1153, in JSON |
| `responseFormat=sbe` and `responseFormat=json` | HTTP 400 with -1101, because no parameter may be sent twice |
| HTTP 406, -1155, `X-MBX-SBE-DEPRECATED`, `sbeSchemaIdVersionDeprecated` | Never sent, except for the last one, which is always false. SBE is always on, and 3:5 is the newest schema of the gateway. |
| Value that a symbol does not have, for example the last price before the first trade | Null. JSON shows the default that the schema names for it, 0 or -1. |
| `closeTime` of `avgPrice` for a symbol that has never traded | 0 in both forms. Null would mean -1. |
| `priceChangePercent` | A 32-bit float, as the schema wants. Above 16,384 percent, its third decimal can differ from JSON. |
| Price or quantity that needs more than 64 bits with 8 decimals | HTTP or `status` 503 with -1001. JSON can show it. No symbol of the engine comes near this value, which is above 92 billion. |

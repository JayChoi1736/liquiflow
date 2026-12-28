# Recover the `/v1` feed

Use this runbook when `/healthz` returns 503 **or** live events stop arriving. With `-kafka`, the gateway reads Kafka, not the engine or `lfbridge` directly. A killed bridge can leave a gateway serving stale state with HTTP 200. Do not restart the gateway or clear the log before you know where the feed stopped.

**(code reading)** marks behavior inferred from the source that this runbook does not have runtime evidence for. The failure drill checks the full stack; the [existing tests](#code-and-test-references) exercise parts of these paths.

## Check the signals before acting

1. Read `/healthz`, `/readyz` and `/v1/cursor` on the affected gateway twice, a few seconds apart. Record HTTP statuses and the cursor, if any. Check whether `last_seq` and the cursor are moving, not just whether `/healthz` is 200.
2. Read `/metrics` on the gateway. With `-kafka`, also scrape the bridge's `/metrics` if `lfbridge` was started with `-metrics-addr`. A failed scrape is not a reported zero. See the [metric reference](../README.md#metrics).
3. Compare stderr from the gateway, bridge and engine around the same time. `feed=tcp`, `feed=unix` and `feed=process` identify direct engine feeds. `feed=kafka` records are from the gateway's event-log reader. See the [feed log fields](../README.md#feed-state-logs).

Run these on the gateway host, or set `gateway` to the gateway's address:

```sh
gateway=http://localhost:8080
for path in /healthz /readyz /v1/cursor; do
	curl -sS -w 'HTTP %{http_code}\n' "$gateway$path"
done
curl -sS "$gateway/metrics"
```

`/healthz` is the `/v1` readiness check: HTTP 200 with `engine_ready:true`, or HTTP 503 with `engine_ready:false`. It reports whether the gateway holds a `hello`, not how fresh that state is. `feed_disconnects` counts ready-to-unready transitions; `feed_reconnects` counts the return to ready after the first ready. Both reset on a gateway restart. Neither counts failed connection attempts or an epoch change that leaves the gateway ready. While unready, `/v1/cursor` returns 503 and a snapshot for a known symbol returns 503 with `{"error":"engine unavailable"}`.

`/readyz` is separate. Without `-source`, it returns HTTP 503 with `{"ready":false,"error":"the gateway was started without -source"}`, including when `/v1` is healthy. With `-source`, it returns 200 with `{"ready":true}` when the spot API can serve; otherwise it returns 503 with `ready:false` and an `error`. Use the reason as a clue, not as the `/v1` recovery gate. `liquiflow_market_ready` measures the spot market state; `/readyz` also checks history startup and draining, so the two can differ **(code reading)**.

No gateway metric reports `engine_ready` or the two feed transition counters. `liquiflow_subscribers` and `liquiflow_dropped_subscribers_total` describe live subscriptions and full-queue drops, not upstream continuity. `liquiflow_kafka_consumer_lag_records` is present only after a Kafka fetch reports a watermark. Lag can be zero even if nothing is being written or the gateway is reading without being in sync. On `lfbridge`, `lfbridge_recording` is 1 only after Kafka acknowledges the new connection's `hello` and while Kafka's log check is passing. At 0, events already sent can still reach Kafka. `lfbridge_kafka_produce_pending_records` counts engine events still awaiting an outcome, not checkpoints.

## Engine disconnected

| Signal | What to look for |
| --- | --- |
| `/healthz` | Direct feed: 503 once the previously ready connection or spawned process ends. With `-kafka`: 503 after the gateway consumes the bridge's disconnect marker. If Kafka cannot take the marker, do not assume an immediate 503 **(code reading)**. |
| `/readyz` | With `-source`, a direct disconnect makes the state incomplete; expect 503. In Kafka mode the spot reader reacts separately to the marker **(code reading)**. Without `-source`, 503 is unchanged. |
| `/metrics` | With Kafka, the running bridge reports `lfbridge_recording 0` when the engine disconnects. Consumer lag can stay at zero. A direct gateway has no bridge metric. |
| Logs | The direct gateway or `lfbridge` logs WARN `feed disconnected`, then `feed retrying`. Look at `err_kind` (for example `eof`, `exit` or `refused`) and `was_ready` on the disconnect. After a marker, a synced Kafka gateway logs INFO `feed unready` with `err_kind=disconnect_marker`. |

The engine process ended or its connection to the gateway or bridge broke. For `err_kind=auth`, use [Engine authentication refused](#engine-authentication-refused) instead.

1. Check that the engine runs and listens on the configured TCP address or Unix socket. Check the network path or socket permissions. If the gateway spawns the engine, check the child process errors; the gateway retries after the child exits.
2. Restart the engine with its existing `--id-file` if configured. Keep the file and its volume. A missing, unreadable or damaged ID file can prevent startup; do not substitute an old copy or create a fresh one as a normal restart step. Follow the [ID file loss rules](spot-api-architecture.md#rules-for-the-engine) if the original is lost. Recovering an ID source and getting a new `/v1` replay epoch are separate things.
3. Confirm a fresh `hello`, HTTP 200 on `/healthz`, a new `epoch` and continuing `seq` on `/v1/cursor`, and HTTP 200 on `/v1/snapshot/{symbol}` for a known symbol. With Kafka, also confirm `recording the engine` on the bridge and `lfbridge_recording 1` if scraped. Expect `feed_reconnects` to rise only if this gateway had already been ready and then went unready. An old-epoch cursor gets 409 after the gateway reads the new epoch.

## Bridge disconnected or stopped

Use this section if `lfbridge` itself stopped or lost its Kafka connection. If it is running and lost its engine socket, use [Engine disconnected](#engine-disconnected).

| Signal | What to look for |
| --- | --- |
| `/healthz` | If the gateway sees a disconnect marker, a synced gateway returns 503. A killed bridge cannot write its own marker. After any already-buffered events drain, the cursor and `last_seq` can stop advancing while `/healthz` remains 200 **(code reading)**. |
| `/readyz` | With `-source`, a marker can leave the spot state incomplete. Without a marker, look for `the data is too old` once the freshness limit is exceeded (`-max-data-age`, default `5s`; `0` disables the age limit). This is not an immediate bridge-down signal **(code reading)**. Without `-source`, 503 is unchanged. |
| `/metrics` | A stopped bridge cannot answer its scrape. A running one can report `lfbridge_recording 0` if it cannot prove the end of the Kafka log; watch pending writes alongside it. After an abrupt stop, consumer lag can stay at zero while the `-source` gauge `liquiflow_market_data_age_milliseconds` rises **(code reading)**. |
| Logs | A killed bridge need not log a final line, and the gateway need not log `feed unready` **(code reading)**. For Kafka problems on a running bridge, look for `no complete answer from Kafka; recording waits` or `kafka session ended; starting again`. The gateway can log WARN `feed retrying` with `reason="event log fetch failed"` on fetch errors; that by itself does not reset `/v1` state. |

1. Check the bridge process, its engine connection and Kafka access. If only Kafka is temporarily unavailable, restore it and let the bridge retry. A brief wait for a complete Kafka answer can resume the same epoch; do not discard a cursor solely because `lfbridge_recording` dipped to 0.
2. If the bridge stopped, start one bridge with the existing engine address, brokers and topics. Do not start a second writer or recreate topics to clear the outage.
3. Confirm `recording the engine`, a successful scrape with `lfbridge_recording 1` if enabled, and a moving `/v1/cursor` plus fresh snapshots on the gateway. After a kill and restart, expect a new epoch; if no marker was seen, the gateway can switch epochs without changing either health counter **(code reading)**. Use the [client recovery steps](#recover-a-client-cursor) for an old epoch. The new snapshot does not backfill trades or orders from the time the bridge was down.

## Gap in the Kafka log

The reader found a missing sequence or offset, or a record it could not apply to the current epoch. A failed Kafka write can leave missing events; retention can remove offsets the gateway still needs. Use the log fields to distinguish the two before changing anything.

| Signal | What to look for |
| --- | --- |
| `/healthz` | A synced `-kafka` gateway drops state and returns 503 on loss of continuity. `/v1/cursor` and snapshots also return 503 until it can sync again. In direct mode, a live `seq` gap rolls the journal to a new epoch without taking an already ready `/v1` feed down. |
| `/readyz` | With `-source`, the separate spot reader can refuse service if it cannot prove continuity or rebuild complete state. Read its `error`; it need not change at the same time as `/healthz` **(code reading)**. Without `-source`, 503 is unchanged. |
| `/metrics` | `liquiflow_kafka_consumer_lag_records` measures offsets, not continuity. `lfbridge_recording` can remain 1 if Kafka is acknowledging writes. If checkpoints are too large for the topic, `lfbridge_checkpoints_too_large_total` rises. |
| Logs | ERROR `feed unready`, `feed=kafka`, `err_kind=seq_gap` includes `offset`, `seq`, and `want`. Other integrity failures include `offset_gap` with `expected_offset`, `snapshot_seq`, `epoch_changed`, and `malformed`. A filter can legitimately skip sequence numbers in a client stream; that is not a gateway `seq_gap`. |

1. Save the gap offset and the bridge's recent errors. If the bridge logs `event lost from the log; reconnecting to the engine for a new epoch`, check the Kafka write failure and let the bridge rebuild and reconnect. Do not assume a disconnect marker survived a Kafka failure.
2. Wait for a new `hello` or a usable checkpoint. Same-epoch records alone do not resync the gateway. A checkpoint in `md.checkpoints` must contain a `hello`, leave a next offset within the retained `md.events` bounds, and while resyncing cover the offset where sync was lost. If a checkpoint names a different events topic ID, the gateway does not use it, even if the topic name and offsets look right. On startup it instead reads from the first retained offset. Older checkpoints with no topic ID are still checked for offset fit. The default `-checkpoint-interval` is `10s`; that is a write interval, not a recovery deadline.
3. If writes are healthy but the gateway cannot resync, check the configured topics, retention and checkpoint errors before acting. If no usable checkpoint or new `hello` arrives, restart just `lfbridge` to record a new epoch **(code reading)**. Restarting a gateway can land it before the same gap again **(code reading)**. Do not delete topics or run `docker compose down -v` to recover a gap.
4. Confirm INFO `feed ready` with `source=hello` or `source=checkpoint`, HTTP 200 on `/healthz`, a fresh snapshot and a moving cursor. A checkpoint can restore service in the same epoch; this does not fill the missing records. A replay spanning that gap can start successfully but fail before it reaches live delivery **(code reading)**. Start such clients from a fresh snapshot.

## Engine authentication refused

| Signal | What to look for |
| --- | --- |
| `/healthz` | A direct gateway waiting for its first accepted `hello` returns 503. Failed attempts do not increment `feed_disconnects` or `feed_reconnects`. With Kafka, the refusal is between the engine and bridge; the gateway sees the marker or lack of new records, not the auth error itself **(code reading)**. |
| `/readyz` | Without `-source`, 503 is unchanged. With `-source`, expect 503 without complete, current spot state. The `error` describes that state, not the engine's TCP handshake **(code reading)**. |
| `/metrics` | The bridge reports `lfbridge_recording 0` while it cannot authenticate **(code reading)**. There is no gateway auth-refusal counter. |
| Logs | The TCP client (`liquiflow -connect` or `lfbridge`) logs ERROR `feed retrying`, `err_kind=auth`, with `err="engine rejected the connection: authentication failed"` or `err="engine rejected the connection: authentication timeout"`. The engine gives the detailed reason, such as `authentication failed: invalid token` or `authentication failed: token file unusable`. A locally missing or unreadable file can fail before any handshake. `engine refused; nothing of it is recorded` is a separate bridge check after `hello`, not a TCP auth error. |

1. Check the engine's `--auth-token-file` and the TCP consumer's `-engine-token-file`, including mounts, file permissions and format. The consumer sends the first token; the engine accepts any valid entry. Fix the file via an atomic replacement, without exposing its contents in a command line or log. See [Engine port authentication](../README.md#engine-port-authentication) for the file format and rotation order.
2. Let the consumer retry. Consecutive TCP retries back off from 250 ms to 5 s. Both sides re-read their files for new connections. A Unix socket ignores the token file; troubleshoot file and directory permissions instead. Do not weaken authentication to get the feed back.
3. Confirm the consumer logs `feed connected` and `feed ready` after the new `hello`. With Kafka, also confirm the bridge logs `recording the engine` and `lfbridge_recording` becomes 1 if scraped. Verify `/healthz` 200 and a fresh cursor and snapshot. The first ready is not a reconnect; a TCP refusal itself never starts a bridge epoch.

## Recover a client cursor

A replay cursor is the `epoch` from `/v1/cursor` plus the `seq` of the last event the client fully processed. Keep the same subscription filters for replay. With `-kafka`, a valid cursor can move between gateways reading the same event log. Without Kafka, the journal is local to one gateway and does not survive its restart.

| Replay response before streaming | Client action |
| --- | --- |
| HTTP 200 (`/v1/replay`) or HTTP 101 (`/v1/ws` upgrade) | Process replayed events, then live events. Replay does not send an initial snapshot. |
| HTTP 400 | Fix the request. Replay needs `epoch` and a nonnegative `after`; a nonempty SSE `Last-Event-ID` takes precedence over `after`. Invalid filters also return 400. |
| HTTP 503, `event log replay unavailable; retry shortly` | Keep the cursor and retry with backoff. A Kafka gateway may be behind or unready, Kafka may be unavailable, or the 32 archive replay slots may be occupied. Check `liquiflow_archive_replay_slots_available` and `liquiflow_archive_replay_slot_rejections_total` for slot pressure. |
| HTTP 409, `replay unavailable` | Drop the cursor and start from a fresh snapshot. The epoch may have ended or the requested events may no longer be replayable. With Kafka, even an unready gateway can return 409 if the log no longer holds the cursor. Without Kafka an unready gateway rejects replay with 409 **(code reading)**. |

The agreed `/v1/ws` close contract below applies when the gateway build includes the planned-shutdown and replay-error changes. It does not describe the spot WebSocket API. On the source revision checked for this guide, `1013` `slow consumer` is implemented; the other new reasons and `4409` must not be assumed on older builds. Older builds use `1001` `replay epoch ended` for an archive catch-up error **(code reading)**, even if the error was temporary.

| `/v1/ws` close | Client action |
| --- | --- |
| `1001` `shutdown` | Planned gateway stop. Reconnect with the last cursor, to any gateway on the same log with `-kafka`. |
| `1013` `slow consumer` or `replay interrupted` | Wait briefly and retry with the same cursor. The close alone does not invalidate it; a later 409 or `4409` does. |
| `4409` `snapshot required` | Treat it as HTTP 409: drop the cursor. The epoch ended, a log gap prevented replay, or the log no longer keeps the needed events. |

If SSE replay ends without a reason, or an older WebSocket ends during catch-up, try the saved cursor once the feed is ready. If replay repeatedly stops at the same position across a known gap, use a fresh snapshot instead of looping **(code reading)**. If an open stream delivers a new `hello`, reset local state; on a replay client, resubscribe without the old cursor. Plain `/v1/stream` does not resume from `Last-Event-ID`.

To start over:

1. Discard local book state and the old cursor. Call `/v1/cursor` on the gateway you will subscribe to; wait for 200. Save its `epoch` to check for a race, not its latest `seq` as an acknowledgement.
2. Subscribe to `/v1/stream` or `/v1/ws` without `epoch` or `after`. Process `hello` and the matching depth/BBO state. Recheck `/v1/cursor`; if `epoch` changed, start again.
3. Save the checked epoch and advance your cursor only through fully processed events. Do not use cached snapshot event sequences to detect gaps. A fresh snapshot restores the current book, not trades or orders that were never recorded or are no longer in the log.

## Code and test references

Source checked against `origin/dev` at `1c14abe`. These tests are references, not a claim that the complete procedure was run for this guide.

| Path | Code and existing tests |
| --- | --- |
| Direct engine loss and TCP refusal | [Feed client](../internal/feed/auth.go), [hub state](../internal/hub/hub.go), `TestHealthCountsFeedReconnects`, `TestDirectGatewaySequenceBoundaryAcrossEngineRestart`, `TestHealthAuthRefusalIsNotAReconnect`, `TestRemoteLogsAuthRefusalWithoutToken` |
| Bridge, log continuity and topic-bound checkpoints | [Bridge runner](../internal/bridge/runner.go), [Kafka source](../internal/kafkalog/source.go), `TestRecordingShowsAnOutage`, `TestRecordingNeedsAnAcknowledgedWrite`, `TestKafkaFeedRecoversAfterBridgeDisconnect` (engine socket loss, not a bridge kill), `TestKafkaFeedUnreadyAfterSeqGap`, `TestSourceRestoresCheckpointWrittenWhileUnsynced`, `TestSourceRefusesACheckpointOfAnotherTopic` |
| Readiness, metrics and replay responses | [HTTP handlers](../internal/server/server.go), [archive and metrics](../internal/server/archive.go), `TestReadyFollowsTheMarketState`, `TestReadyWaitsForTheRestore`, `TestReplayHTTPConflictAndSSE`, `TestReplayWSConflict` |
| Engine startup with an ID file | [ID file implementation](../engine/src/id_file.cpp) and [engine ID file tests](../engine/tests/id_file_test.py) |

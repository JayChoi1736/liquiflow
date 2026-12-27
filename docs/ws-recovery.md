# Recover a browser WebSocket subscription

Browser JavaScript cannot read the HTTP status of a rejected WebSocket upgrade. Use a separate HTTP request to decide whether to keep the cursor or start with a new snapshot.

| Step | What to do |
| --- | --- |
| 1. Open a snapshot | Open `/v1/ws?symbols=BTC-USD&types=depth,trade` without `epoch` or `after`. Apply the `hello` and cached depth in order. Cached depth can tie or precede the `hello` sequence. |
| 2. Save the cursor | Keep the epoch and the highest sequence you have fully applied. Preserve the exact unsigned 64-bit sequence. Never use `/v1/cursor.seq` as your applied sequence. Reset local state on a new live epoch. |
| 3. Resume | Reconnect with `epoch=E&after=N` and the same `symbols` and `types`. Replay starts strictly after `N`, with no snapshot before live events. If you change filters, take a new snapshot. |
| 4. Check an opaque failure | After a delay, issue `GET /v1/cursor/check?epoch=E&after=N&symbols=BTC-USD&types=depth,trade` with the same cursor and filters. Use a simple GET without credentials or custom headers. |
| 5. Follow the result | Keep existing rows during retries. Increase the delay with jitter up to a cap. Reset the delay after stable progress, not just after an upgrade succeeds. |

| Signal | What to do |
| --- | --- |
| Probe HTTP `200` | Retry the WebSocket with the same cursor. The empty response is advisory, not a reservation. Retention, gateway readiness, or archive slots can change before the upgrade. |
| Probe HTTP `503` or network failure | Keep the cursor and retry the probe. The gateway may be behind, unable to reach the archive, out of archive slots, or shutting down. |
| WebSocket `1001` or `1013` | Reconnect with the same cursor after a delay. |
| Probe HTTP `409` or WebSocket `4409` | Discard the cursor and open a plain WebSocket for a fresh snapshot. A snapshot restores the current book, not missed trades or orders. |
| Probe HTTP `400` or `403` | Fix the cursor or filter, or use an allowed origin. Neither status confirms replay loss. A browser cannot read the `403` response if CORS blocks it. |

The public probe sends `Cache-Control: no-store` and `Vary: Origin`. It uses the WebSocket origin allowlist and echoes the allowed origin in `Access-Control-Allow-Origin`, including on `409` and `503` responses.

Kafka events carry their epoch. Verify it on `hello` and subsequent events. You can resume on a different gateway reading the same Kafka log. Check the target gateway when possible: each gateway has its own journal, archive slots, and position in the log.

Direct-engine events have no stamped epoch. Fetch `/v1/cursor` from the same gateway before opening the plain WebSocket. Recheck the epoch after the first `hello` or before using the snapshot's cursor. If the epoch changed, take another snapshot. Route the snapshot, cursor requests, and resume to the same gateway in direct mode.

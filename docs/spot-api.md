# Spot market data API

A gateway with `-source` answers the market data part of the [Binance Spot API](https://github.com/binance/binance-spot-api-docs), with the same paths, parameters, field names and error codes. It has the REST API, the WebSocket streams, the WebSocket API for requests, and SBE for all three. A program that reads market data from Binance needs only another address, within the [differences](#differences-from-binance) below.

All data is that of liquiflow's simulated engine and never comes from Binance. There are no orders and no accounts, and no API key is needed.

- [Quick start](#quick-start)
- [Official connectors](#official-connectors)
- [REST](#rest), [WebSocket streams](#websocket-streams), [WebSocket API](#websocket-api), [SBE for REST and the WebSocket API](#sbe-for-rest-and-the-websocket-api), [SBE streams](#sbe-streams)
- [Differences from Binance](#differences-from-binance)
- [Excluded functions](#excluded-functions)
- [Compatibility check](#compatibility-check)

The [design](spot-api-architecture.md) explains how the gateway proves its data and how it decides the points that the documentation of Binance leaves open. The flags are in the [README](../README.md#configuration), and the calculation for 10,000 clients is in [capacity-10k.md](capacity-10k.md).

## Quick start

```sh
docker compose up --build -d      # the first build takes some minutes
curl localhost:8080/readyz        # {"ready":true} as soon as the data is complete
```

Without Docker, after `make`, a gateway can start the engine itself. It then knows no trades from before its start:

```sh
bin/liquiflow -engine engine/build/liquiflow-engine -source any -sbe-addr :8090
```

Then:

```sh
curl 'localhost:8080/api/v3/depth?symbol=BTCUSDT&limit=5'
curl -g 'localhost:8080/api/v3/ticker/price?symbols=["BTCUSDT","ETHUSDT"]'
websocat 'ws://localhost:8080/ws/btcusdt@trade'
echo '{"id":1,"method":"ticker.price","params":{"symbol":"BTCUSDT"}}' | websocat -n1 ws://localhost:8080/ws-api/v3
```

| Instead of the base address for | Use |
|---|---|
| REST | `http://localhost:8080` |
| WebSocket streams | `ws://localhost:8080`, with `/ws`, `/ws/<stream>` or `/stream?streams=` |
| WebSocket API | `ws://localhost:8080/ws-api/v3` |
| SBE streams | `ws://localhost:8090`, with the same paths as the other streams |

The gateway itself has no TLS. For `https` and `wss`, put a proxy or load balancer in front of it and set `-trusted-proxies`. `docker compose --profile multi-gateway up` starts a second gateway on the ports 8081 and 8091. Containers in the network of this stack reach both gateways under the name `gateways`.

## Official connectors

The official connectors for [Python](https://github.com/binance/binance-connector-python) and [Go](https://github.com/binance/binance-connector-go) work after a change of the address. In Python, with `pip install binance-sdk-spot`:

```python
import asyncio

from binance_sdk_spot.spot import (
    ConfigurationRestAPI,
    ConfigurationWebSocketAPI,
    ConfigurationWebSocketStreams,
    Spot,
)

client = Spot(
    config_rest_api=ConfigurationRestAPI(base_path="http://localhost:8080"),
    config_ws_api=ConfigurationWebSocketAPI(stream_url="ws://localhost:8080/ws-api/v3"),
    config_ws_streams=ConfigurationWebSocketStreams(stream_url="ws://localhost:8080/stream"),
)


async def main():
    print(client.rest_api.ticker_price("BTCUSDT").data())
    streams = await client.websocket_streams.create_connection()
    trades = await streams.trade("BTCUSDT")
    trades.on("message", print)
    await asyncio.sleep(5)
    await streams.close_connection()


asyncio.run(main())
```

In Go, with `go get github.com/binance/binance-connector-go/clients/spot`:

```go
package main

import (
	"context"
	"fmt"
	"log"

	spot "github.com/binance/binance-connector-go/clients/spot"
	"github.com/binance/binance-connector-go/common/v2/common"
)

func main() {
	client := spot.NewBinanceSpotClient(
		spot.WithRestAPI(common.NewConfigurationRestAPI(common.WithBasePath("http://localhost:8080"))),
		spot.WithWebsocketAPI(common.NewConfigurationWebsocketApi(common.WithWsApiBasePath("ws://localhost:8080/ws-api/v3"))),
		spot.WithWebsocketStreams(common.NewConfigurationWebsocketStreams(common.WithWsStreamsBasePath("ws://localhost:8080/stream"))),
	)
	book, err := client.RestApi.MarketAPI.Depth(context.Background()).Symbol("BTCUSDT").Limit(5).Execute()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(book.Data.Bids, book.Data.Asks)
}
```

The connectors have these limits of their own, seen with version 1.21.0 for Go and 15.1.0 for Python. The answers of liquiflow have the documented form in each case.

- **A planned stop of a gateway.** The gateway sends `serverShutdown` and then closes the connection with code 1001. Neither connector opens a new connection for its streams, and the Go connector does not for the WebSocket API either. A program must notice the closed connection and connect again.
- **`exchangeInfo` in the WebSocket API.** The types of both connectors lack the `id`, `status` and `result` around the answer. The content is in the additional properties, under `result`.
- **`ping` in the WebSocket API.** The type of the Go connector expects a list as `result`, but the documentation has an object. The answer arrives in `Raw` instead of `Typed`.
- **Streams in the address.** The Python connector cannot use `/stream?streams=`. It connects to `/stream` and then sends `SUBSCRIBE`. The events are the same. In Go, pass the names of the streams to `WebsocketStreams.Connect`.
- **`time_unit` of the Python REST client** must be the text `"MICROSECOND"`. The WebSocket clients take `TimeUnit.MICROSECOND`.
- **SBE, `/ws`, `SET_PROPERTY` and `GET_PROPERTY`** do not exist in the connectors. Use a plain client, such as [`examples/sbe-decoder`](../examples/sbe-decoder/main.go).

## REST

The contract is [rest-api.md](https://github.com/binance/binance-spot-api-docs/blob/master/rest-api.md).

| Path under `/api/v3/` | Parameters | Weight |
|---|---|---|
| `ping`, `time` | none | 1 |
| `exchangeInfo` | `symbol` or `symbols`, or `permissions` and `symbolStatus`; `showPermissionSets` | 20 |
| `depth` | `symbol`, `limit` (100, at most 7500), `symbolStatus` | 5 up to 100 levels, 25 up to 500, 50 up to 1000, 250 up to 5000, else 500 |
| `trades` | `symbol`, `limit` (500, at most 1000) | 25 |
| `historicalTrades` | `symbol`, `limit` (500, at most 1000), `fromId` | 25 |
| `aggTrades` | `symbol`, `limit` (500, at most 1000), and `fromId`, or `startTime`, `endTime` or both | 4 |
| `klines`, `uiKlines` | `symbol`, `interval` (`1s` to `1M`), `startTime`, `endTime`, `timeZone` (`0`), `limit` (500, at most 1000) | 2 |
| `avgPrice` | `symbol` | 2 |
| `ticker/24hr` | `symbol` or `symbols`, `type` (`FULL` or `MINI`), `symbolStatus` | 2 up to 20 symbols, 40 up to 100, 80 for all |
| `ticker/tradingDay` | `symbol` or `symbols`, one of them required, `timeZone` (`0`), `type`, `symbolStatus` | 4 for each symbol, at most 200 |
| `ticker` | `symbol` or `symbols`, one of them required, `windowSize` (`1d`; `1m` to `59m`, `1h` to `23h`, `1d` to `7d`), `type`, `symbolStatus` | 4 for each symbol, at most 200 |
| `ticker/price`, `ticker/bookTicker` | `symbol` or `symbols`, `symbolStatus` | 2 with `symbol`, else 4 |

- **Symbols** are `BTCUSDT`, `ETHUSDT` and `SOLUSDT`. `/v1` keeps `BTC-USD`, `ETH-USD` and `SOL-USD`.
- **Times** in replies are in milliseconds, or in microseconds with the header `X-MBX-TIME-UNIT: MICROSECOND`. `startTime` and `endTime` can be in either unit. Both are included in the range.
- **Pages.** To read all trades, send `fromId=0`, then the last ID plus 1, until the list is empty. This works for `historicalTrades` with `id` and for `aggTrades` with `a`. IDs can have gaps, but no trade is skipped. A gateway without `-kafka` and `-clickhouse` answers 503 to `fromId=0`. There, begin with the first ID that `trades` shows.
- **Time zones** with a plus sign need `%2B` in a URL: `timeZone=%2B08:00`, or `timeZone=8`.
- **Errors** have the body `{"code":…,"msg":"…"}`. Look at `code`, because the text can change.
- **Limits.** A client IP may use a weight of 6,000 per minute (`-rest-weight-limit`). Each reply shows the used weight in `X-MBX-USED-WEIGHT-1M`. Above the limit, requests get 429 until the seconds in `Retry-After` have passed. Behind a load balancer, set `-trusted-proxies`. Otherwise all clients count as one.
- **503 with code -1001** means that the gateway cannot prove that its data is complete and current. Repeat the request. A gateway that has started gets the older trades [from ClickHouse](../README.md#spot-api-history). Without them, `trades`, and `historicalTrades` and `aggTrades` without `fromId`, also get a 503 while the gateway has received fewer trades since its start than `limit` asks for, and `ticker/price` until each requested symbol has traded.

## WebSocket streams

The contract is [web-socket-streams.md](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md).

```sh
websocat 'ws://localhost:8080/ws/btcusdt@trade'
websocat 'ws://localhost:8080/stream?streams=btcusdt@depth@100ms/ethusdt@bookTicker&timeUnit=MICROSECOND'
```

| Stream | Sent |
|---|---|
| `<symbol>@trade`, `<symbol>@aggTrade` | for each trade, and for all trades of one taker order at one price |
| `<symbol>@bookTicker` | when the best bid or ask changes |
| `<symbol>@depth`, `<symbol>@depth@100ms` | the changes of the book, once per second or every 100 ms, if there are any |
| `<symbol>@depth5`, `@depth10`, `@depth20`, each also with `@100ms` | the best levels, once per second or every 100 ms |
| `<symbol>@kline_<interval>`, also with `@+08:00` at the end | the present bar, every second for `1s` and every 2 seconds for `1m` to `1M`. When a bar has ended, one message with `x` = true takes its place |
| `<symbol>@miniTicker`, `<symbol>@ticker` | the statistics of the last 24 hours, once per second |
| `<symbol>@ticker_1h`, `@ticker_4h`, `@ticker_1d` | the statistics of a rolling window, once per second |
| `<symbol>@avgPrice` | the average price of the last 5 minutes, once per second |
| `!miniTicker@arr`, `!ticker_1h@arr`, `!ticker_4h@arr`, `!ticker_1d@arr` | the same tickers of all symbols whose numbers have changed, once per second, if there are any |

`SUBSCRIBE`, `UNSUBSCRIBE`, `LIST_SUBSCRIPTIONS`, `SET_PROPERTY` and `GET_PROPERTY` work as documented there. The following points are not in that documentation:

- **A stream that does not exist** is an error. The gateway answers `SUBSCRIBE` with `{"code":2,"msg":"Invalid request: unknown stream …","id":…}` and adds none of the streams of the request. In a URL, it answers with HTTP 400.
- **Close code 1012** means that the gateway cannot prove any more that its data is current, for example after a restart of the engine with `-connect`. New connections get HTTP 503 until it can. The [design](spot-api-architecture.md#7-several-gateways) lists all close codes.
- **A new connection or a new subscription** to a depth stream needs a new snapshot of the book.
- **The streams in a URL** can start a moment after the connection is open. A `SUBSCRIBE` has taken effect when its reply arrives.
- **Klines, tickers and average prices** need the trades of their whole window. While a gateway [gets the older trades](../README.md#spot-api-history), these streams send nothing. Afterwards, a kline stream first sends the bars that have ended meanwhile. Without `-kafka` or `-clickhouse`, the values count from the start of the gateway on, and nothing is sent before the first trade of the symbol.

[`examples/local-book`](../examples/local-book/main.go) keeps a local order book from `GET /api/v3/depth` and the depth stream by the documented procedure: `go run ./examples/local-book -symbol BTCUSDT`. After a lost connection it starts again with a new snapshot.

## WebSocket API

`/ws-api/v3` answers the requests of the REST API over a WebSocket connection. The contract is [web-socket-api.md](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-api.md). Each method has the parameters, the weight and the result of its REST path. `ticker.tradingDay`, and `ticker` with `symbolStatus`, also answer without `symbol` and `symbols`. The request is then about all symbols and costs 4 for each.

| Method | REST path |
|---|---|
| `ping`, `time`, `exchangeInfo`, `depth`, `klines`, `uiKlines`, `avgPrice`, `ticker` | the same name |
| `trades.recent`, `trades.historical`, `trades.aggregate` | `trades`, `historicalTrades`, `aggTrades` |
| `ticker.24hr`, `ticker.tradingDay`, `ticker.price`, `ticker.book` | `ticker/24hr`, `ticker/tradingDay`, `ticker/price`, `ticker/bookTicker` |

- **Other methods**, such as those for orders, accounts, sessions and user data, get status 400 with code -1020.
- **Limits.** REST and the WebSocket API share the weight of a client IP. A new connection costs 2. Above the limit, a request gets status 429, and `error.data.retryAfter` says when to try again. `-ws-max-messages` does not apply.
- **URL parameters** are `timeUnit`, `returnRateLimits`, and those for SBE below.
- **Close code 1012** has the same meaning as for the streams. The client connects again and repeats the requests that have no reply.

## SBE for REST and the WebSocket API

Both APIs also answer in Simple Binary Encoding with [schema 3:5](https://github.com/binance/binance-spot-api-docs/blob/master/sbe/schemas/spot_3_5.xml) and no other version. The [SBE FAQ](https://github.com/binance/binance-spot-api-docs/blob/master/faqs/sbe_faq.md) has the rules.

```sh
curl -H 'Accept: application/sbe' -H 'X-MBX-SBE: 3:5' 'localhost:8080/api/v3/depth?symbol=BTCUSDT' -o depth.sbe
```

The address for the WebSocket API is `ws://localhost:8080/ws-api/v3?responseFormat=sbe&sbeSchemaId=3&sbeSchemaVersion=5`. Requests stay JSON in text frames, and all replies are binary frames.

- **Values** are those of the JSON answers. Prices and quantities have the exponent -8, and times are always in microseconds.
- **Errors.** With a wrong `X-MBX-SBE` header, a client gets the answer in JSON if its `Accept` header also has `application/json`, else HTTP 400 in SBE. A type with `q=0` counts as missing. A wrong parameter in the WebSocket address gets HTTP 400 in JSON.

## SBE streams

With `-sbe-addr`, the gateway serves the [SBE market data streams](https://github.com/binance/binance-spot-api-docs/blob/master/sbe-market-data-streams.md) on an address of their own, because they have the same paths as the JSON streams. The compose file publishes them on `127.0.0.1:8090`.

```sh
go run ./examples/sbe-decoder -url ws://localhost:8090 -streams btcusdt@trade/btcusdt@depth
```

| Stream | Sent | Message |
|---|---|---|
| `<symbol>@trade` | for the trades of an order | `TradesStreamEvent` |
| `<symbol>@bestBidAsk` | when the best bid or ask changes. A client that is behind gets only the newest prices. | `BestBidAskStreamEvent` |
| `<symbol>@depth` | the changes of the book every 10 ms, if there are any | `DepthDiffStreamEvent` |
| `<symbol>@depth20` | the best 20 levels every 50 ms, also without a change | `DepthSnapshotStreamEvent` |

- **Market data** comes in binary frames with [schema 1:0](https://github.com/binance/binance-spot-api-docs/blob/master/sbe/schemas/stream_1_0.xml). Times are in microseconds. All IDs, times, prices and quantities are those of the JSON streams.
- **Requests and replies**, such as `SUBSCRIBE`, and the `serverShutdown` event are JSON in text frames. The `-ws` limits count the connections of both addresses together.
- **The `eventTime` of `@depth20`** is the time of the engine's newest event. In a quiet market, two messages can have the same one.

[`examples/sbe-decoder`](../examples/sbe-decoder/main.go) prints the events. Its [`decode.go`](../examples/sbe-decoder/decode.go) shows how to read them without generated code. To check the frames of a running gateway against the official schema, record some and give the file to the conformance script. The script downloads the schema files:

```sh
go run ./examples/sbe-decoder -for 10s -record frames.jsonl
scripts/sbe_conformance.sh frames.jsonl
```

## Differences from Binance

| Point | liquiflow |
|---|---|
| Data | Simulated trades and books of three symbols. Prices, volumes and IDs have no relation to those of Binance. |
| API key | Not needed. The header `X-MBX-APIKEY` and the parameter `apiKey` of the WebSocket API are ignored. |
| Addresses | One address for REST, the JSON streams and the WebSocket API, and one for the SBE streams |
| `exchangeInfo` | `rateLimits` has only `REQUEST_WEIGHT`. The filters are those of the simulated engine. `maxPrice` is 0, which means no maximum. `maxQty` and `maxNotional` are the largest number that fits, because the engine has no maximum. |
| Text of errors | `msg` is our own text. The codes are the documented ones. |
| Too many requests | HTTP 429. There are no bans with HTTP 418. |
| Limits of a gateway | Each gateway counts alone. It has further limits for all its clients together: open connections, new connections per second, and memory for replies. It answers 503 above them. |
| Data that is not proven | HTTP 503 with -1001, or close code 1012 |
| A client that is behind | `@bookTicker`, `@depth5` to `@depth20`, `@miniTicker`, `@ticker`, `@ticker_1h` to `@ticker_1d` and `@avgPrice` skip outdated values. Binance documents this only for the SBE stream `@bestBidAsk`. A connection that has taken no message for 5 seconds is closed with code 1013. |
| `uiKlines` | Equal to `klines`, because Binance does not document how it modifies them. |
| `3d` klines | They count from 1970-01-01, in the time zone of the request. |
| SBE | Schema 3:5 for requests and 1:0 for streams. The gateway refuses the newer 3:6. |

The [design](spot-api-architecture.md#endpoints-and-streams) has the remaining points, such as the code for each wrong parameter.

## Excluded functions

| Function | Reason |
|---|---|
| Orders, order lists, smart order routing | liquiflow has market data only. |
| Accounts, sessions, user data streams, FIX | There are no accounts. |
| `executionRules` | The engine has no price range rules. |
| `referencePrice`, `referencePrice/calculation` and the stream `@referencePrice` | The engine has no reference price. |
| `historicalBlockTrades` and the stream `@blockTrade` | The engine has no block trades. |

An excluded REST path gets HTTP 404 with code -1020, and an excluded method of the WebSocket API gets status 400 with code -1020. An excluded stream is an unknown stream.

## Compatibility check

```sh
scripts/compat_check.sh
```

The script starts the engine, the bridge, Kafka, ClickHouse and two gateways in Docker, under a project name and on ports of its own. It calls every function that the [design](spot-api-architecture.md#endpoints-and-streams) marks as supported. The callers are the official connectors for Go and Python, and a plain client where a connector has a limit. The script prints one line for each function with `pass`, `fail` or `limit`. With `limit`, the connector cannot make the call or present the reply, and the plain client must have passed. A function that nobody has called counts as failed. An answer passes if the connector accepts it, and if it has every field that the connector knows and no other one.

The script also stops the first gateway while [`examples/local-book`](../examples/local-book/main.go) follows it. The example must continue on the second gateway, and each of its books must equal that of the engine. At the end, `scripts/sbe_conformance.sh` compares recorded frames with the official schema.

The connectors go to a temporary directory. The downloads come from the Go module proxy, PyPI and GitHub. The clients cannot look up a name, so they reach no host of Binance. `KEEP=1 scripts/compat_check.sh` leaves the stack running and prints its addresses, to repeat a request by hand.

This is a check of the functions. It opens fewer than 50 connections and says nothing about speed or capacity.

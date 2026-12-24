"""Calls the spot API with the official Python connector, binance-sdk-spot.

usage: connector.py HOST:PORT

The connector gets another address and is otherwise used as its documentation
says. A call passes if the connector accepts the answer, and if the answer has
every field that the connector knows, no other field, and the right symbols.
"""

import asyncio
import inspect
import logging
import sys

from binance_common.constants import TimeUnit
from binance_sdk_spot.rest_api.models import ExchangeInfoResponse
from binance_sdk_spot.spot import (
    ConfigurationRestAPI,
    ConfigurationWebSocketAPI,
    ConfigurationWebSocketStreams,
    Spot,
)
from pydantic import BaseModel

from common import report, stay_local

SYMBOL, SYMBOLS = "BTCUSDT", ["BTCUSDT", "ETHUSDT", "SOLUSDT"]
INTERVALS = "1s 1m 3m 5m 15m 30m 1h 2h 4h 6h 8h 12h 1d 3d 1w 1M".split()

# The connector has these fields, but an answer about this market has none of
# them: smart order routing, the count that only a WebSocket reply has in its rate
# limits, and two fields of SBE filters.
OPTIONAL = {"sors", "count", "priceExponent", "qtyExponent"}
MINI = {"priceChange", "priceChangePercent", "weightedAvgPrice"}
MINI_24HR = MINI | {"prevClosePrice", "lastQty", "bidPrice", "bidQty", "askPrice", "askQty"}


def faults(value, lacks=frozenset(), path=""):
    """Yields what is wrong with an answer that the connector has parsed."""
    if isinstance(value, BaseModel):
        if "actual_instance" in type(value).model_fields:  # one of several types
            yield from faults(value.actual_instance, lacks, path)
            return
        for name in value.additional_properties:
            yield f"{path}.{name} is unknown to the connector"
        for name, field in type(value).model_fields.items():
            if name == "additional_properties":
                continue
            name, item = field.alias or name, getattr(value, name)
            if item is not None:
                yield from faults(item, lacks, f"{path}.{name}")
            elif name not in OPTIONAL | lacks:
                yield f"{path}.{name} is missing"
    elif isinstance(value, list):
        for item in value:
            yield from faults(item, lacks, path + "[]")
    elif value is None:
        yield f"{path} is null"


def items(answer):
    """Returns the list in an answer, or the answer as a list of one."""
    answer = getattr(answer, "actual_instance", None) or answer
    if hasattr(answer, "result"):
        return items(answer.result)
    return answer if isinstance(answer, list) else [answer]


async def call(method, args, lacks=frozenset(), want=None):
    """Yields what is wrong with one request. want has fields of the first item."""
    try:
        answer = method(**args)
        if inspect.isawaitable(answer):
            answer = await answer
        answer = answer.data()
        if isinstance(answer, dict) and answer:
            yield f"{args}: {answer}"
            return
        if (extra := getattr(answer, "additional_properties", None)) and "result" in extra:
            # A limit of the connector: the content of exchangeInfo in the
            # WebSocket API is in a field that it does not know.
            answer = ExchangeInfoResponse.from_dict(extra["result"])
    except Exception as e:
        yield f"{args}: {type(e).__name__} {e}"
        return
    for fault in faults(answer, lacks):
        yield f"{args}: {fault}"
    if not items(answer):
        yield f"{args}: the list is empty"
        return
    if "limit" in args and isinstance(items(answer)[0], list) and len(items(answer)) > args["limit"]:
        yield f"{args}: {len(items(answer))} items"
    first = items(answer)[0]
    for name, value in (want or {}).items():
        if getattr(first, name) != value:
            yield f"{args}: {name} is {getattr(first, name)}, want {value}"
    if hasattr(first, "symbol"):
        asked = args.get("symbols") or ([args["symbol"]] if "symbol" in args else SYMBOLS)
        if [item.symbol for item in items(answer)] != asked:
            yield f"{args}: the symbols are {[item.symbol for item in items(answer)]}"


async def requests(rest, api):
    one, many = {"symbol": SYMBOL}, {"symbols": SYMBOLS}
    trade = rest.get_trades(SYMBOL, limit=100).data()[0]
    aggregate = rest.agg_trades(SYMBOL, limit=100).data()[0]
    since = {"start_time": aggregate.T // 60_000 * 60_000, "end_time": aggregate.T}
    bars = [({**one, "interval": i, "limit": 5},) for i in INTERVALS]
    bars += [({**one, "interval": "1d", "time_zone": "+08:00"},), ({**one, "interval": "1m", **since},)]
    # REST path, method of the connector, method of the WebSocket API, method of
    # the connector, and the requests: arguments, missing fields, expected values.
    table = [
        ("ping", "ping", "ping", "ping", [({},)]),
        ("time", "time", "time", "time", [({},)]),
        ("exchangeInfo", "exchange_info", "exchangeInfo", "exchange_info",
         [({},), (one,), (many,), ({"permissions": ["SPOT"]},), ({"symbol_status": "TRADING"},)]),
        ("depth", "depth", "depth", "depth", [(one,), ({**one, "limit": 5000},), ({**one, "symbol_status": "TRADING"},)]),
        ("trades", "get_trades", "trades.recent", "trades_recent", [(one,), ({**one, "limit": 1000},)]),
        ("historicalTrades", "historical_trades", "trades.historical", "trades_historical",
         [(one,), ({**one, "from_id": trade.id, "limit": 5}, frozenset(), {"id": trade.id, "price": trade.price})]),
        ("aggTrades", "agg_trades", "trades.aggregate", "trades_aggregate",
         [(one,), ({**one, **since},), ({**one, "from_id": aggregate.a, "limit": 5}, frozenset(), {"a": aggregate.a, "f": aggregate.f})]),
        ("klines", "klines", "klines", "klines", bars),
        ("uiKlines", "ui_klines", "uiKlines", "ui_klines", bars),
        ("avgPrice", "avg_price", "avgPrice", "avg_price", [(one,)]),
        ("ticker/24hr", "ticker24hr", "ticker.24hr", "ticker24hr",
         [({},), (one,), (many,), ({**one, "type": "MINI"}, MINI_24HR)]),
        ("ticker/tradingDay", "ticker_trading_day", "ticker.tradingDay", "ticker_trading_day",
         [(one,), (many,), ({**one, "time_zone": "-1:00"},), ({**many, "type": "MINI"}, MINI)]),
        ("ticker/price", "ticker_price", "ticker.price", "ticker_price", [({},), (one,), (many,)]),
        ("ticker/bookTicker", "ticker_book_ticker", "ticker.book", "ticker_book", [({},), (one,), (many,)]),
        ("ticker", "ticker", "ticker", "ticker",
         [(one,), ({**many, "window_size": "7d"},), ({**one, "window_size": "1m", "type": "MINI"}, MINI)]),
    ]
    for path, rest_method, name, api_method, wanted in table:
        for kind, name, method in (("REST", f"GET /api/v3/{path}", getattr(rest, rest_method)),
                                   ("WebSocket API", name, getattr(api, api_method))):
            limit = "its type for this reply lacks the frame (id, status, result)" if name == "exchangeInfo" else ""
            report("python", kind, name, [p for w in wanted async for p in call(method, *w)], limit)


async def errors(rest, api):
    """An unknown symbol must reach the program as the error that it knows."""
    try:
        rest.depth("NOPE")
        report("python", "Other", "error -1121 in REST", ["no error"])
    except Exception as e:
        name, code = type(e).__name__, str(e)
        report("python", "Other", "error -1121 in REST",
               [] if name == "BadRequestError" and "-1121" in code else [f"{name} {code}"])
    answer = (await api.depth("NOPE")).data()
    report("python", "Other", "error -1121 in the WebSocket API",
           [] if isinstance(answer, dict) and answer.get("error", {}).get("code") == -1121 else [answer])


async def streams(s):
    """Subscribes to every JSON stream, one request each, on one connection."""
    table = [("aggTrade", s.agg_trade, {}), ("trade", s.trade, {}), ("bookTicker", s.book_ticker, {}),
             ("depth", s.diff_book_depth, {}), ("depth@100ms", s.diff_book_depth, {"update_speed": "100ms"}),
             ("miniTicker", s.mini_ticker, {}), ("ticker", s.ticker, {}), ("avgPrice", s.avg_price, {})]
    for levels in ("5", "10", "20"):
        table += [(f"depth{levels}", s.partial_book_depth, {"levels": levels}),
                  (f"depth{levels}@100ms", s.partial_book_depth, {"levels": levels, "update_speed": "100ms"})]
    for interval in INTERVALS:
        table += [(f"kline_{interval}", s.kline, {"interval": interval}),
                  (f"kline_{interval}@+08:00", s.kline_offset, {"interval": interval})]
    table += [(f"ticker_{size}", s.rolling_window_ticker, {"window_size": size}) for size in ("1h", "4h", "1d")]
    table = [(f"{SYMBOL.lower()}@{name}", method, {"symbol": SYMBOL, **args}) for name, method, args in table]
    table += [("!miniTicker@arr", s.all_mini_ticker, {})]
    table += [(f"!ticker_{size}@arr", s.all_market_rolling_window_ticker, {"window_size": size}) for size in ("1h", "4h", "1d")]

    found, broken = {}, []
    s.on_connection("error", broken.append)
    s.on_connection("close", lambda: broken.append("the connection was closed"))

    def listen(handle, name):
        handle.on("message", lambda event: found.setdefault(name, sorted(set(faults(event)))))

    for name, method, args in table:
        listen(await method(**args), name)
    names = [name for name, _, _ in table]
    listed = (await s.list_subscribe()).get("result")
    for _ in range(100):
        if len(found) == len(table):
            break
        await asyncio.sleep(0.1)
    for name in names:
        missing = broken or ["no message within 10 s"]
        report("python", "Stream", name.replace(SYMBOL.lower(), "<symbol>"), found.get(name, missing))
    same = sorted(listed or []) == sorted(names)
    report("python", "Connection", "/stream?streams=",
           limit="it cannot name streams in the address, it sends SUBSCRIBE after it has connected")
    report("python", "Connection", "SUBSCRIBE", broken + ([] if same else ["the list lacks a stream"]))
    report("python", "Connection", "LIST_SUBSCRIPTIONS", [] if same else [listed])

    await s.unsubscribe(names[1:])
    left = (await s.list_subscribe()).get("result")
    report("python", "Connection", "UNSUBSCRIBE", [] if left == names[:1] else [left])


async def microseconds(address):
    c = client(address, TimeUnit.MICROSECOND)
    problems = []
    if (t := c.rest_api.get_trades(SYMBOL, limit=1).data()[0].time) < 10**15:
        problems.append(f"REST: {t}")
    api = await c.websocket_api.create_connection()
    if (t := (await api.time()).data().result.server_time) < 10**15:
        problems.append(f"WebSocket API: {t}")
    await api.close_connection()
    s = await c.websocket_streams.create_connection()
    event = asyncio.get_running_loop().create_future()
    (await s.trade(SYMBOL)).on("message", lambda e: event.done() or event.set_result(e))
    if (t := (await asyncio.wait_for(event, 10)).T) < 10**15:
        problems.append(f"stream: {t}")
    await s.close_connection()
    report("python", "Connection", "timeUnit=MICROSECOND", problems)


def client(address, unit=None):
    return Spot(
        # Its REST client takes the unit as text only, its WebSocket clients as TimeUnit.
        config_rest_api=ConfigurationRestAPI(api_key="ignored", base_path=f"http://{address}", time_unit=unit and unit.value, retries=0),
        config_ws_api=ConfigurationWebSocketAPI(api_key="ignored", stream_url=f"ws://{address}/ws-api/v3", time_unit=unit),
        config_ws_streams=ConfigurationWebSocketStreams(stream_url=f"ws://{address}/stream", time_unit=unit),
    )


async def main(address):
    logging.basicConfig(level=logging.WARNING)
    stay_local()
    c = client(address)
    api = await c.websocket_api.create_connection()
    await requests(c.rest_api, api)
    await errors(c.rest_api, api)
    await api.close_connection()
    s = await c.websocket_streams.create_connection()
    await streams(s)
    await s.close_connection()
    await microseconds(address)
    try:
        await asyncio.get_running_loop().getaddrinfo("example.com", 443)
        report("python", "Other", "no other host is reachable", ["the name was looked up"])
    except PermissionError:
        report("python", "Other", "no other host is reachable")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    asyncio.run(main(sys.argv[1]))

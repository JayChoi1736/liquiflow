"""Calls what the official connectors do not support, with a plain client.

usage: plain.py calls HOST:PORT SBE_HOST:PORT SCHEMAS
       plain.py shutdown HOST:PORT SBE_HOST:PORT SCHEMAS

Neither connector has SBE, /ws and the properties of a connection, and the Python
connector cannot name streams in the address. SCHEMAS is a directory with the
official schema files. They decode every binary message, with the decoder of
scripts/sbe_check.py.

"shutdown" opens connections of each kind and waits until the gateway is stopped.
"""

import asyncio
import json
import sys
from pathlib import Path

import aiohttp

from common import report, stay_local

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from sbe_check import Mismatch, Schema  # noqa: E402

ONE = {"symbol": "BTCUSDT"}
# REST path, method of the WebSocket API, parameters, message in the schema.
CALLS = [
    ("ping", "ping", {}, "PingResponse"),
    ("time", "time", {}, "ServerTimeResponse"),
    ("exchangeInfo", "exchangeInfo", {}, "ExchangeInfoResponse"),
    ("depth", "depth", ONE, "DepthResponse"),
    ("trades", "trades.recent", ONE, "TradesResponse"),
    ("historicalTrades", "trades.historical", ONE, "TradesResponse"),
    ("aggTrades", "trades.aggregate", ONE, "AggTradesResponse"),
    ("klines", "klines", {**ONE, "interval": "1m"}, "KlinesResponse"),
    ("uiKlines", "uiKlines", {**ONE, "interval": "1m"}, "KlinesResponse"),
    ("avgPrice", "avgPrice", ONE, "AveragePriceResponse"),
    ("ticker/24hr", "ticker.24hr", ONE, "Ticker24hSymbolFullResponse"),
    ("ticker/tradingDay", "ticker.tradingDay", ONE, "TickerSymbolFullResponse"),
    ("ticker/price", "ticker.price", ONE, "PriceTickerSymbolResponse"),
    ("ticker/bookTicker", "ticker.book", ONE, "BookTickerSymbolResponse"),
    ("ticker", "ticker", ONE, "TickerSymbolFullResponse"),
]
SBE_STREAMS = {
    "TradesStreamEvent": "<symbol>@trade",
    "BestBidAskStreamEvent": "<symbol>@bestBidAsk",
    "DepthDiffStreamEvent": "<symbol>@depth",
    "DepthSnapshotStreamEvent": "<symbol>@depth20",
}
SBE_SESSION = "responseFormat=sbe&sbeSchemaId=3&sbeSchemaVersion=5"


def decoded(schema, data, want):
    """Yields what is wrong with a binary message."""
    try:
        got = schema.message(data)
    except Mismatch as e:
        yield e
        return
    if want != "WebSocketResponse" and got["message"] == "WebSocketResponse":
        if got["fields"]["status"] != 200:
            yield f"status {got['fields']['status']}"
        got = got["fields"]["result"]
    if got["message"] != want:
        yield f"{got}, want {want}"


async def ask(ws, request):
    await ws.send_json(request)
    return await ws.receive_json(timeout=10)


async def sbe_calls(http, address, schema):
    headers = {"Accept": "application/sbe", "X-MBX-SBE": "3:5"}
    for path, _, params, want in CALLS:
        async with http.get(f"http://{address}/api/v3/{path}", params=params, headers=headers) as r:
            problems = list(decoded(schema, await r.read(), want))
            if (r.status, r.content_type) != (200, "application/sbe"):
                problems.insert(0, f"HTTP {r.status} {r.content_type}")
        report("plain", "REST in SBE", f"GET /api/v3/{path}", problems)
    async with http.ws_connect(f"ws://{address}/ws-api/v3?{SBE_SESSION}") as ws:
        for _, method, params, want in CALLS:
            await ws.send_json({"id": method, "method": method, "params": params})
            report("plain", "WebSocket API in SBE", method, decoded(schema, await ws.receive_bytes(timeout=10), want))


async def api_calls(http, address):
    """The replies that a connector cannot present as its documentation says."""
    async with http.ws_connect(f"ws://{address}/ws-api/v3") as ws:
        reply = await ask(ws, {"id": 1, "method": "ping"})
        good = reply["id"] == 1 and reply["status"] == 200 and reply["result"] == {}
        report("plain", "WebSocket API", "ping", [] if good else [reply])
        reply = await ask(ws, {"id": 2, "method": "exchangeInfo"})
        async with http.get(f"http://{address}/api/v3/exchangeInfo") as r:
            want = await r.json()
        want["serverTime"] = reply["result"].get("serverTime")
        report("plain", "WebSocket API", "exchangeInfo", [] if reply["result"] == want else ["differs from REST"])


async def raw_streams(http, address):
    async with http.ws_connect(f"ws://{address}/ws/btcusdt@trade") as ws:
        event = await ws.receive_json(timeout=10)
        report("plain", "Connection", "/ws/<stream>", [] if event.get("e") == "trade" else [event])
    want, got = {"btcusdt@trade": "BTCUSDT", "ethusdt@bookTicker": "ETHUSDT"}, {}
    async with http.ws_connect(f"ws://{address}/stream?streams={'/'.join(want)}") as ws:  # and sends nothing
        try:
            async with asyncio.timeout(10):
                while got.keys() != want.keys():
                    event = await ws.receive_json()
                    got.setdefault(event.get("stream"), event.get("data", {}).get("s"))
        except TimeoutError:
            pass
        report("plain", "Connection", "/stream?streams=", [] if got == want else [f"the symbols by stream are {got}"])
    async with http.ws_connect(f"ws://{address}/ws", headers={"X-MBX-APIKEY": "ignored"}) as ws:
        reply = await ask(ws, {"method": "SET_PROPERTY", "params": ["combined", True], "id": 1})
        await ws.send_json({"method": "SUBSCRIBE", "params": ["btcusdt@trade"], "id": 2})
        subscribed = await ws.receive_json(timeout=10)
        event = await ws.receive_json(timeout=10)
        report("plain", "Connection", "/ws", [] if subscribed == {"result": None, "id": 2} else [subscribed])
        combined = reply == {"result": None, "id": 1} and event.get("stream") == "btcusdt@trade"
        report("plain", "Connection", "SET_PROPERTY", [] if combined else [reply, event])
        await ws.send_json({"method": "GET_PROPERTY", "params": ["combined"], "id": 3})
        async with asyncio.timeout(10):
            while (reply := await ws.receive_json()).get("id") != 3:
                pass
        report("plain", "Connection", "GET_PROPERTY", [] if reply["result"] is True else [reply])


async def sbe_streams(http, address, schema):
    found = {}
    names = "/".join(name.replace("<symbol>", "btcusdt") for name in SBE_STREAMS.values())
    async with http.ws_connect(f"ws://{address}/stream?streams={names}") as ws:
        try:
            async with asyncio.timeout(10):
                while not SBE_STREAMS.keys() <= found.keys():
                    data = await ws.receive_bytes()
                    found.setdefault(schema.message(data)["message"], [])
        except (Mismatch, TimeoutError) as e:
            missing = [f"{type(e).__name__} {e}"]
        else:
            missing = []
    for message, name in SBE_STREAMS.items():
        report("plain", "SBE stream", name, found.get(message, missing))


async def shutdown(http, address, sbe_address, spot):
    """Waits for the notice and the end of one connection of each kind."""

    def notice(event):
        return event.get("e") == "serverShutdown" and event["E"] < event["T"]

    kinds = [  # kind, name, URL, test of the notice
        ("Connection", "raw", f"ws://{address}/ws/btcusdt@avgPrice", lambda m: notice(m.json())),
        ("Connection", "combined", f"ws://{address}/stream?streams=btcusdt@avgPrice",
         lambda m: m.json().get("stream") == "!serverShutdown" and notice(m.json()["data"])),
        ("Connection", "SBE", f"ws://{sbe_address}/ws", lambda m: notice(m.json())),
        ("WebSocket API", "JSON", f"ws://{address}/ws-api/v3", lambda m: notice(m.json()["event"])),
        ("WebSocket API in SBE", "SBE", f"ws://{address}/ws-api/v3?{SBE_SESSION}",
         lambda m: spot.message(m.data)["message"] == "ServerShutdownEvent"),
    ]

    async def wait(name, url, test):
        seen = False
        async with http.ws_connect(url) as ws:
            print(f"{name}: open", file=sys.stderr, flush=True)
            async with asyncio.timeout(120):
                async for message in ws:
                    seen = seen or test(message)
            if not seen:
                yield f"{name}: no notice"
            if ws.close_code != 1001:
                yield f"{name}: close code {ws.close_code}"

    async def collect(name, url, test):
        try:
            return [p async for p in wait(name, url, test)]
        except (TimeoutError, aiohttp.ClientError, KeyError, ValueError, Mismatch) as e:
            return [f"{name}: {type(e).__name__} {e}"]

    problems = await asyncio.gather(*(collect(*k[1:]) for k in kinds))
    for kind in dict.fromkeys(k[0] for k in kinds):
        report("plain", kind, "serverShutdown", [p for k, found in zip(kinds, problems) if k[0] == kind for p in found])


async def main(mode, address, sbe_address, schemas):
    stay_local()
    spot, stream = Schema(f"{schemas}/spot_3_5.xml"), Schema(f"{schemas}/stream_1_0.xml")
    async with aiohttp.ClientSession(json_serialize=json.dumps) as http:
        if mode == "shutdown":
            await shutdown(http, address, sbe_address, spot)
            return
        await api_calls(http, address)
        await raw_streams(http, address)
        await sbe_calls(http, address, spot)
        await sbe_streams(http, sbe_address, stream)


if __name__ == "__main__":
    if len(sys.argv) != 5 or sys.argv[1] not in ("calls", "shutdown"):
        raise SystemExit(__doc__)
    asyncio.run(main(*sys.argv[1:]))

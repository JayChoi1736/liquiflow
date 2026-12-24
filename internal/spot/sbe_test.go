package spot

import (
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/JayChoi1736/liquiflow/internal/fanout"
	"github.com/JayChoi1736/liquiflow/internal/sbe"
)

const sbeStreamNames = "btcusdt@trade/btcusdt@bestBidAsk/btcusdt@depth/btcusdt@depth20"

// sbeSecond is second in the unit of the SBE streams.
const sbeSecond = sbe.Micros(second / 1000)

// wantSBE reads one binary frame for each message.
func (c *client) wantSBE(messages ...sbe.Message) {
	c.Helper()
	for _, m := range messages {
		want, err := m.AppendSBE(nil)
		if err != nil {
			c.Fatal(err)
		}
		typ, got, err := c.next()
		if err != nil {
			c.Fatal(err)
		}
		if typ != websocket.MessageBinary || string(got) != string(want) {
			c.Fatalf("frame of type %v, want %T\n got %x\nwant %x", typ, m, got, want)
		}
	}
}

func TestSBEPayloads(t *testing.T) {
	g := servingWithoutTimer(t, nil)
	clients := []*client{
		g.dialSBE("/stream?streams=" + sbeStreamNames),
		g.dialSBE("/ws/" + strings.ReplaceAll(sbeStreamNames, "@", "%40") + "?timeUnit=MILLISECOND"),
		subscribed(g.dialSBE("/ws"), sbeStreamNames),
		subscribed(g.dialSBE("/stream/?timeUnit=MICROSECOND"), sbeStreamNames),
	}
	trade := func(after time.Duration, px, qty, tid int) {
		g.event(after, "trade", fmt.Sprintf(`,"sym":"BTC-USD","px":%d,"qty":%d,"aggressor":"sell","tid":%d,"aid":%d`, px, qty, tid, tid-100))
	}
	const at = 40 * time.Millisecond
	trade(at+100, 6500000, 10, 301)
	trade(at+900, 6500000, 20, 302) // in the same microsecond
	trade(at+1000, 6499900, 10, 303)
	g.event(at+3000, "level", `,"sym":"BTC-USD","u":501,"bids":[[6499900,0],[6500000,0]],"asks":[[6499900,50]]`)
	g.event(at+5000, "level", `,"sym":"BTC-USD","u":502,"bids":[],"asks":[[6500100,0],[6499900,70]]`)
	g.event(50*time.Millisecond, "heartbeat", "")

	const action = sbeSecond + 40_000
	for _, c := range clients {
		c.wantSBE(
			sbe.TradesStreamEvent{EventTime: action + 3, TransactTime: action, Exponents: sbe.Exponents{PriceExponent: -8, QtyExponent: -8}, Symbol: "BTCUSDT", Trades: []sbe.StreamTrade{
				{ID: 301, Price: 65000_00000000, Qty: 10000, IsBuyerMaker: true},
				{ID: 302, Price: 65000_00000000, Qty: 20000, IsBuyerMaker: true},
			}},
			sbe.TradesStreamEvent{EventTime: action + 3, TransactTime: action + 1, Exponents: sbe.Exponents{PriceExponent: -8, QtyExponent: -8}, Symbol: "BTCUSDT", Trades: []sbe.StreamTrade{
				{ID: 303, Price: 64999_00000000, Qty: 10000, IsBuyerMaker: true},
			}},
			sbe.BestBidAskStreamEvent{EventTime: action + 3, BookUpdateID: 501, Exponents: sbe.Exponents{PriceExponent: -8, QtyExponent: -8}, Symbol: "BTCUSDT",
				AskPrice: 64999_00000000, AskQty: 50000},
			sbe.BestBidAskStreamEvent{EventTime: action + 5, BookUpdateID: 502, Exponents: sbe.Exponents{PriceExponent: -8, QtyExponent: -8}, Symbol: "BTCUSDT",
				AskPrice: 64999_00000000, AskQty: 70000},
			sbe.DepthDiffStreamEvent{EventTime: action + 5, FirstBookUpdateID: 501, LastBookUpdateID: 502, Exponents: sbe.Exponents{PriceExponent: -8, QtyExponent: -8}, Symbol: "BTCUSDT",
				Bids: []sbe.Level{{Price: 65000_00000000}, {Price: 64999_00000000}},
				Asks: []sbe.Level{{Price: 64999_00000000, Qty: 70000}, {Price: 65001_00000000}}},
			sbe.DepthSnapshotStreamEvent{EventTime: action + 5, BookUpdateID: 502, Exponents: sbe.Exponents{PriceExponent: -8, QtyExponent: -8}, Symbol: "BTCUSDT",
				Asks: []sbe.Level{{Price: 64999_00000000, Qty: 70000}}},
		)
		c.ask(`{"method":"UNSUBSCRIBE","params":["btcusdt@trade"],"id":null}`, `{"result":null,"id":null}`) // nothing else was sent
	}
}

// Changes are sent every 10 ms. The best levels are sent every 50 ms, also
// without a change, with the time up to which they are right.
func TestSBESpeed(t *testing.T) {
	g := servingWithoutTimer(t, nil)
	c := g.dialSBE("/ws/btcusdt@depth/btcusdt@depth20")
	exp := sbe.Exponents{PriceExponent: -8, QtyExponent: -8}
	book := func(ms, u, ask int64) sbe.Message {
		return sbe.DepthSnapshotStreamEvent{EventTime: sbeSecond + sbe.Micros(ms*1000), BookUpdateID: u, Exponents: exp, Symbol: "BTCUSDT",
			Bids: []sbe.Level{{Price: 65000_00000000, Qty: 30000}, {Price: 64999_00000000, Qty: 10000}},
			Asks: []sbe.Level{{Price: 65001_00000000, Qty: ask}}}
	}
	diff := func(ms, first, last, ask int64) sbe.Message {
		return sbe.DepthDiffStreamEvent{EventTime: sbeSecond + sbe.Micros(ms*1000), FirstBookUpdateID: first, LastBookUpdateID: last, Exponents: exp, Symbol: "BTCUSDT",
			Asks: []sbe.Level{{Price: 65001_00000000, Qty: ask}}}
	}
	change := func(ms time.Duration, u, ask int) {
		g.event(ms*time.Millisecond, "level", fmt.Sprintf(`,"sym":"BTC-USD","u":%d,"bids":[],"asks":[[6500100,%d]]`, u, ask))
	}
	quiet := func(ms time.Duration) { g.event(ms*time.Millisecond, "heartbeat", "") }

	quiet(49)
	quiet(50)
	c.wantSBE(book(49, 500, 20000))
	change(51, 501, 40)
	change(59, 502, 50)
	change(60, 503, 60) // the next window
	c.wantSBE(diff(59, 501, 502, 50000))
	quiet(69)
	quiet(70)
	c.wantSBE(diff(60, 503, 503, 60000))
	quiet(200) // the engine was silent for longer than a window
	c.wantSBE(book(70, 503, 60000))
	quiet(250)
	c.wantSBE(book(200, 503, 60000))
}

// The engine sends nothing for up to 100 ms. The changes and the best levels do
// not wait for its next event.
func TestSBEQuietMarket(t *testing.T) {
	g := serving(t, nil)
	exp := sbe.Exponents{PriceExponent: -8, QtyExponent: -8}
	partial, diff := g.dialSBE("/ws/btcusdt@depth20"), g.dialSBE("/ws/btcusdt@depth")
	for range 3 {
		partial.wantSBE(sbe.DepthSnapshotStreamEvent{EventTime: sbeSecond, BookUpdateID: 500, Exponents: exp, Symbol: "BTCUSDT",
			Bids: []sbe.Level{{Price: 65000_00000000, Qty: 30000}, {Price: 64999_00000000, Qty: 10000}},
			Asks: []sbe.Level{{Price: 65001_00000000, Qty: 20000}}})
	}
	g.event(time.Millisecond, "level", `,"sym":"BTC-USD","u":501,"bids":[],"asks":[[6500100,40]]`)
	diff.wantSBE(sbe.DepthDiffStreamEvent{EventTime: sbeSecond + 1000, FirstBookUpdateID: 501, LastBookUpdateID: 501, Exponents: exp, Symbol: "BTCUSDT",
		Asks: []sbe.Level{{Price: 65001_00000000, Qty: 40000}}})
}

func TestSBEControl(t *testing.T) {
	g := serving(t, nil)
	g.streams.MaxMessages = 0
	unknown := func(name string) [2]string {
		return [2]string{`{"method":"SUBSCRIBE","params":["btcusdt@trade","` + name + `"],"id":7}`,
			`{"code":2,"msg":"Invalid request: unknown stream \"` + name + `\"","id":7}`}
	}
	c := g.dialSBE("/ws")
	for _, tt := range [][2]string{
		unknown("btcusdt@aggTrade"),
		unknown("btcusdt@bookTicker"),
		unknown("btcusdt@depth@100ms"),
		unknown("btcusdt@depth5"),
		unknown("btcusdt@kline_1m"),
		unknown("!miniTicker@arr"),
		unknown("BTCUSDT@trade"),
		unknown("sbe:btcusdt@trade"),
		{`{"method":"LIST_SUBSCRIPTIONS","id":1}`, `{"result":[],"id":1}`},
		{`{"method":"SUBSCRIBE","params":["ethusdt@bestBidAsk","btcusdt@trade"],"id":2}`, `{"result":null,"id":2}`},
		{`{"method":"UNSUBSCRIBE","params":["btcusdt@trade","sbe:ethusdt@bestBidAsk"],"id":3}`, `{"result":null,"id":3}`},
		{`{"method":"LIST_SUBSCRIPTIONS","id":4}`, `{"result":["ethusdt@bestBidAsk"],"id":4}`},
		{`{"method":"SET_PROPERTY","params":["combined",true],"id":5}`, `{"result":null,"id":5}`},
		{`{"method":"GET_PROPERTY","params":["combined"],"id":6}`, `{"result":true,"id":6}`},
		{`[]`, `{"code":2,"msg":"Invalid request: expected an object at line 1 column 1"}`},
	} {
		c.ask(tt[0], tt[1])
	}
	// The property does not change the data.
	g.event(0, "level", `,"sym":"ETH-USD","u":401,"bids":[],"asks":[[350000,20]]`)
	c.wantSBE(sbe.BestBidAskStreamEvent{EventTime: sbeSecond, BookUpdateID: 401, Exponents: sbe.Exponents{PriceExponent: -8, QtyExponent: -8},
		AskPrice: 3500_00000000, AskQty: 200000, Symbol: "ETHUSDT"})

	json := g.dial("/ws")
	for _, name := range []string{"btcusdt@bestBidAsk", "sbe:btcusdt@trade"} {
		json.ask(unknown(name)[0], unknown(name)[1])
	}
}

func TestSBERefusedRequests(t *testing.T) {
	g := serving(t, func(o *fanout.Options) { o.MaxStreams = 2 })
	starting := newGateway(t, false, nil)
	for _, tt := range []struct {
		g      *gateway
		path   string
		status int
		body   string
	}{
		{g, "/ws/btcusdt@aggTrade", 400, `{"code":2,"msg":"Invalid request: unknown stream \"btcusdt@aggTrade\""}`},
		{g, "/stream?streams=btcusdt@trade/btcusdt@depth/btcusdt@depth20", 400, `{"code":2,"msg":"Invalid request: too many streams, the limit is 2 for each connection"}`},
		{g, "/ws?timeUnit=second", 400, `{"code":2,"msg":"Invalid request: unknown timeUnit \"second\""}`},
		{g, "/api/v3/ping", 404, "404 page not found"},
		{g, "/v1/ws", 404, "404 page not found"},
		{starting, "/ws/btcusdt@trade", 503, `{"code":-1001,"msg":"The market data is not available right now. Try again."}`},
	} {
		_, resp, err := websocket.Dial(t.Context(), tt.g.sbeURL+tt.path, nil)
		if err == nil || resp == nil || resp.StatusCode != tt.status {
			t.Fatalf("%s: %v, want status %d", tt.path, err, tt.status)
		}
		if body, _ := io.ReadAll(resp.Body); strings.TrimSpace(string(body)) != tt.body {
			t.Errorf("%s\n got %s\nwant %s", tt.path, body, tt.body)
		}
	}
}

// The limits count the connections of both addresses together.
func TestSBESharesLimits(t *testing.T) {
	g := serving(t, func(o *fanout.Options) { o.ConnectLimit = 2 })
	g.dial("/ws")
	g.dialSBE("/ws")
	for _, url := range []string{g.url, g.sbeURL} {
		if _, resp, err := websocket.Dial(t.Context(), url+"/ws", nil); err == nil || resp.StatusCode != http.StatusTooManyRequests {
			t.Errorf("the third connection: %v", err)
		}
	}
}

// A client that is behind misses best prices, but gets the newest ones.
func TestSBEBestPricesOfSlowClient(t *testing.T) {
	g := serving(t, nil)
	c := g.dialSBE("/ws/btcusdt@bestBidAsk")
	replaced := func() int64 {
		for _, m := range g.streams.Registry.Metrics() {
			if m.Name == "liquiflow_ws_replaced_messages_total" {
				return m.Value
			}
		}
		return 0
	}
	newest := int64(500)
	for ; replaced() < 10; newest++ {
		if newest == 200_000 {
			t.Fatal("a client that does not read was never behind")
		}
		g.event(0, "level", fmt.Sprintf(`,"sym":"BTC-USD","u":%d,"bids":[],"asks":[[6500100,%d]]`, newest+1, newest+1))
	}
	received := int64(0)
	for last := int64(500); last < newest; received++ {
		_, msg, err := c.next()
		if err != nil {
			t.Fatal(err)
		}
		u := int64(binary.LittleEndian.Uint64(msg[16:])) // after the header and eventTime
		if u <= last {
			t.Fatalf("update %d is followed by %d", last, u)
		}
		last = u
	}
	if sent := newest - 500; received >= sent {
		t.Errorf("the client has got %d of %d messages", received, sent)
	}
}

// A number that SBE cannot hold ends the SBE streams that need it and no other.
func TestSBENumberTooLarge(t *testing.T) {
	g := serving(t, nil)
	best, trades, json := g.dialSBE("/ws/btcusdt@bestBidAsk"), g.dialSBE("/ws/btcusdt@trade"), g.dial("/ws/btcusdt@bookTicker")
	g.event(0, "level", `,"sym":"BTC-USD","u":501,"bids":[],"asks":[[6500100,9300000000000000]]`)
	best.wantClose(websocket.StatusServiceRestart)
	json.want(`{"u":501,"s":"BTCUSDT","b":"65000.00000000","B":"0.00030000","a":"65001.00000000","A":"93000000000.00000000"}`)
	trades.ask(`{"method":"LIST_SUBSCRIPTIONS","id":1}`, `{"result":["btcusdt@trade"],"id":1}`)
}

func TestSBERestart(t *testing.T) {
	g := newGateway(t, true, nil)
	g.begin(-time.Millisecond, instruments, btcBook, ethBook)
	g.event(0, "heartbeat", "")
	btc, eth := g.dialSBE("/ws/btcusdt@trade"), g.dialSBE("/ws/ethusdt@bestBidAsk")
	g.epoch = "2"
	only, _, _ := strings.Cut(instruments, `,{"sym":"ETH`)
	g.begin(time.Millisecond, only+"]", btcBook)
	eth.wantClose(websocket.StatusServiceRestart) // the engine has dropped the symbol
	btc.ask(`{"method":"LIST_SUBSCRIPTIONS","id":1}`, `{"result":["btcusdt@trade"],"id":1}`)
	g.streams.State.Disconnected()
	btc.wantClose(websocket.StatusServiceRestart)
}

// The notice is JSON in the documented form, never wrapped as in a combined
// JSON stream.
func TestSBEDrain(t *testing.T) {
	g := serving(t, nil)
	c := g.dialSBE("/stream?streams=btcusdt@trade")
	go g.streams.Drain(t.Context(), 0, 0)
	var e, end int64
	got := c.read()
	const format = `{"e":"serverShutdown","E":%d,"T":%d}`
	if _, _ = fmt.Sscanf(got, format, &e, &end); got != fmt.Sprintf(format, e, end) || e < second/1_000_000 || e > 9_999_999_999_999 {
		t.Errorf("got %s", got)
	}
	c.wantClose(websocket.StatusGoingAway)
}

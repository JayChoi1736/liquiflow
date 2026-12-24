package spot

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/JayChoi1736/liquiflow/internal/fanout"
)

// action applies an order action that trades twice at one price and once at
// the next one, and changes both sides of the book of BTC-USD.
func (g *gateway) action(after time.Duration) {
	g.Helper()
	trade := func(after time.Duration, px, qty, tid, aid int) {
		g.event(after, "trade", fmt.Sprintf(`,"sym":"BTC-USD","px":%d,"qty":%d,"aggressor":"sell","tid":%d,"aid":%d`, px, qty, tid, aid))
	}
	trade(after, 6500000, 10, 301, 201)
	trade(after+1000, 6500000, 20, 302, 201)
	trade(after+2000, 6499900, 10, 303, 202)
	g.event(after+3000, "level", `,"sym":"BTC-USD","u":501,"bids":[[6499900,0],[6500000,0]],"asks":[[6499900,50]]`)
}

const btcStreams = "btcusdt@trade/btcusdt@aggTrade/btcusdt@bookTicker/btcusdt@depth@100ms/btcusdt@depth5@100ms/btcusdt@depth/btcusdt@depth20"

func TestPayloads(t *testing.T) {
	payloads := func(micros bool) []string {
		at := func(after int) string { // microseconds after the action began
			if !micros {
				return "1798074011040"
			}
			return fmt.Sprint(1_798_074_011_040_000 + after)
		}
		return []string{
			`{"e":"trade","E":` + at(3) + `,"s":"BTCUSDT","t":301,"p":"65000.00000000","q":"0.00010000","T":` + at(0) + `,"m":true,"M":true}`,
			`{"e":"trade","E":` + at(3) + `,"s":"BTCUSDT","t":302,"p":"65000.00000000","q":"0.00020000","T":` + at(1) + `,"m":true,"M":true}`,
			`{"e":"trade","E":` + at(3) + `,"s":"BTCUSDT","t":303,"p":"64999.00000000","q":"0.00010000","T":` + at(2) + `,"m":true,"M":true}`,
			`{"e":"aggTrade","E":` + at(3) + `,"s":"BTCUSDT","a":201,"p":"65000.00000000","q":"0.00030000","f":301,"l":302,"T":` + at(0) + `,"m":true,"M":true}`,
			`{"e":"aggTrade","E":` + at(3) + `,"s":"BTCUSDT","a":202,"p":"64999.00000000","q":"0.00010000","f":303,"l":303,"T":` + at(2) + `,"m":true,"M":true}`,
			`{"u":501,"s":"BTCUSDT","b":"0.00000000","B":"0.00000000","a":"64999.00000000","A":"0.00050000"}`,
			// The heartbeat ends the windows of 100 ms and of 1 s.
			`{"e":"depthUpdate","E":` + at(3) + `,"s":"BTCUSDT","U":501,"u":501,"b":[["65000.00000000","0.00000000"],["64999.00000000","0.00000000"]],"a":[["64999.00000000","0.00050000"]]}`,
			`{"lastUpdateId":501,"bids":[],"asks":[["64999.00000000","0.00050000"],["65001.00000000","0.00020000"]]}`,
			`{"e":"depthUpdate","E":` + at(3) + `,"s":"BTCUSDT","U":501,"u":501,"b":[["65000.00000000","0.00000000"],["64999.00000000","0.00000000"]],"a":[["64999.00000000","0.00050000"]]}`,
			`{"lastUpdateId":501,"bids":[],"asks":[["64999.00000000","0.00050000"],["65001.00000000","0.00020000"]]}`,
		}
	}
	names := []string{
		"btcusdt@trade", "btcusdt@trade", "btcusdt@trade", "btcusdt@aggTrade", "btcusdt@aggTrade", "btcusdt@bookTicker",
		"btcusdt@depth@100ms", "btcusdt@depth5@100ms", "btcusdt@depth", "btcusdt@depth20",
	}
	wrapped := func(payloads []string) (out []string) {
		for i, p := range payloads {
			out = append(out, `{"stream":"`+names[i]+`","data":`+p+`}`)
		}
		return out
	}

	g := serving(t, nil)
	clients := map[*client][]string{
		g.dial("/stream?streams=" + btcStreams):                                                                          wrapped(payloads(false)),
		g.dial("/stream?streams=" + strings.NewReplacer("@", "%40", "/", "%2F").Replace(btcStreams)):                     wrapped(payloads(false)),
		g.dial("/stream?timeUnit=millisecond&streams=" + btcStreams):                                                     wrapped(payloads(false)),
		g.dial("/stream?streams=" + btcStreams + "&timeUnit=MICROSECOND"):                                                wrapped(payloads(true)),
		g.dial("/ws/btcusdt@trade"):                                                                                      payloads(false)[:3],
		g.dial("/ws/btcusdt%40trade?timeUnit=microsecond"):                                                               payloads(true)[:3],
		subscribed(g.dial("/ws"), btcStreams):                                                                            payloads(false),
		subscribed(g.dial("/ws/?timeUnit=MICROSECOND"), btcStreams):                                                      payloads(true),
		subscribed(g.dial("/stream"), btcStreams):                                                                        wrapped(payloads(false)),
		subscribed(g.dial("/stream/"), "btcusdt@bookTicker"):                                                             wrapped(payloads(false))[5:6],
		subscribed(g.dial("/stream?streams=btcusdt@trade/btcusdt@trade"), "btcusdt@trade"):                               wrapped(payloads(false))[:3],
		subscribed(g.dial("/ws/btcusdt@depth"), "ethusdt@trade/ethusdt@aggTrade/ethusdt@depth@100ms/ethusdt@bookTicker"): payloads(false)[8:9],
	}
	g.action(40 * time.Millisecond)
	g.event(time.Second, "heartbeat", "")
	for c, want := range clients {
		c.want(want...)
		c.ask(`{"method":"UNSUBSCRIBE","params":["btcusdt@trade"],"id":null}`, `{"result":null,"id":null}`) // nothing else was sent
	}
}

func subscribed(c *client, streams string) *client {
	c.Helper()
	c.ask(`{"method":"SUBSCRIBE","params":`+list(strings.Split(streams, "/"))+`,"id":1}`, `{"result":null,"id":1}`)
	return c
}

// The best levels are sent in every window, all other streams only after a
// change.
func TestQuietMarket(t *testing.T) {
	g := serving(t, nil)
	c := g.dial("/ws/btcusdt@depth@100ms/btcusdt@depth5@100ms/btcusdt@depth10/btcusdt@bookTicker/btcusdt@trade")
	book := `{"lastUpdateId":500,"bids":[["65000.00000000","0.00030000"],["64999.00000000","0.00010000"]],"asks":[["65001.00000000","0.00020000"]]}`
	g.event(100*time.Millisecond, "heartbeat", "")
	c.want(book)
	g.event(150*time.Millisecond, "heartbeat", "") // in the same window
	g.event(200*time.Millisecond, "heartbeat", "")
	c.want(book)
	g.event(time.Second, "heartbeat", "")
	c.want(book, book)
	// A level event can leave the levels as they are. The batch still has its ID.
	g.event(time.Second+1, "level", `,"sym":"BTC-USD","u":501,"bids":[],"asks":[]`)
	g.event(1100*time.Millisecond, "heartbeat", "")
	c.want(`{"e":"depthUpdate","E":1798074012000,"s":"BTCUSDT","U":501,"u":501,"b":[],"a":[]}`, strings.Replace(book, "500", "501", 1))
}

// Each partial depth stream has its number of levels, the best ones first.
func TestPartialDepth(t *testing.T) {
	g := serving(t, nil)
	var bids, asks []string
	for i := range 25 {
		bids = append(bids, fmt.Sprintf("[%d,%d]", 6499800-i, 10+i))
		asks = append(asks, fmt.Sprintf("[%d,%d]", 6500200+i, 10+i))
	}
	g.event(0, "level", `,"sym":"BTC-USD","u":501,"bids":[`+strings.Join(bids, ",")+`],"asks":[`+strings.Join(asks, ",")+`]`)
	c := g.dial("/stream?streams=btcusdt@depth5@100ms/btcusdt@depth10@100ms/btcusdt@depth20@100ms/btcusdt@depth5/btcusdt@depth10/btcusdt@depth20")
	g.event(time.Second, "heartbeat", "")
	// Two bids and one ask of the first book are better than all of these.
	for _, tt := range []struct{ stream, lastBid, lastAsk string }{
		{"btcusdt@depth5@100ms", `["64997.98000000","0.00012000"]`, `["65002.03000000","0.00013000"]`},
		{"btcusdt@depth10@100ms", `["64997.93000000","0.00017000"]`, `["65002.08000000","0.00018000"]`},
		{"btcusdt@depth20@100ms", `["64997.83000000","0.00027000"]`, `["65002.18000000","0.00028000"]`},
		{"btcusdt@depth5", `["64997.98000000","0.00012000"]`, `["65002.03000000","0.00013000"]`},
		{"btcusdt@depth10", `["64997.93000000","0.00017000"]`, `["65002.08000000","0.00018000"]`},
		{"btcusdt@depth20", `["64997.83000000","0.00027000"]`, `["65002.18000000","0.00028000"]`},
	} {
		got := c.read()
		begin := `{"stream":"` + tt.stream + `","data":{"lastUpdateId":501,"bids":[["65000.00000000","0.00030000"],["64999.00000000","0.00010000"],["64998.00000000","0.00010000"],`
		middle := tt.lastBid + `],"asks":[["65001.00000000","0.00020000"],["65002.00000000","0.00010000"],`
		if !strings.HasPrefix(got, begin) || !strings.Contains(got, middle) || !strings.HasSuffix(got, tt.lastAsk+`]}}`) {
			t.Errorf("%s: got %s", tt.stream, got)
		}
	}
}

func TestControlReplies(t *testing.T) {
	g := serving(t, func(o *fanout.Options) { o.MaxStreams = 3 })
	g.streams.MaxMessages = 0
	const variants = "expected one of `SUBSCRIBE`, `UNSUBSCRIBE`, `LIST_SUBSCRIPTIONS`, `SET_PROPERTY`, `GET_PROPERTY`"
	long := strings.Repeat("a", 36)
	for _, path := range []string{"/ws", "/stream"} {
		c := g.dial(path)
		for _, tt := range [][2]string{
			{`{"method":"LIST_SUBSCRIPTIONS","id":40}`, `{"result":[],"id":40}`},
			{`{"method":"SUBSCRIBE","params":["ethusdt@aggTrade","btcusdt@depth"],"id":-9223372036854775808}`, `{"result":null,"id":-9223372036854775808}`},
			{`{"method":"SUBSCRIBE","params":["btcusdt@depth"],"id":"` + long + `"}`, `{"result":null,"id":"` + long + `"}`},
			{`{"method":"SUBSCRIBE","params":[],"id":null}`, `{"result":null,"id":null}`},
			{`{"id":9223372036854775807,"params":["ethusdt@trade","btcusdt@depth"],"method":"UNSUBSCRIBE"}`, `{"result":null,"id":9223372036854775807}`},
			{`{"method":"UNSUBSCRIBE","params":["nothing"],"id":"0f0d3c52-2bb9-4e0b-8c43-27a3c3ee1a0b"}`, `{"result":null,"id":"0f0d3c52-2bb9-4e0b-8c43-27a3c3ee1a0b"}`},
			{`{"method":"LIST_SUBSCRIPTIONS","params":[],"id":41}`, `{"result":["ethusdt@aggTrade"],"id":41}`},

			// Escapes in a string do not change its value. The limit is on the value.
			{`{"method":"GET_PROPERTY","params":["combined"],"id":"\u00411"}`, fmt.Sprintf(`{"result":%t,"id":"A1"}`, path == "/stream")},
			{`{"method":"GET_PROPERTY","params":["Combined"],"id":"\u0078\u002D1"}`, `{"code":0,"msg":"Unknown property","id":"x-1"}`},
			{`{"method":"LIST_SUBSCRIPTIONS","id":"` + strings.Repeat(`\u0061`, 36) + `"}`, `{"result":["ethusdt@aggTrade"],"id":"` + long + `"}`},
			{`{"method":"LIST_SUBSCRIPTIONS","id":"` + strings.Repeat(`\u0061`, 37) + `"}`, `{"code":2,"msg":"Invalid request: request ID must be an unsigned integer"}`},
			{`{"method":"LIST_SUBSCRIPTIONS","id":"a\u0020b"}`, `{"code":2,"msg":"Invalid request: request ID must be an unsigned integer"}`},
			{`{"method":"LIST_SUBSCRIPTIONS","id":"a\n"}`, `{"code":2,"msg":"Invalid request: request ID must be an unsigned integer"}`},
			{`{"method":"LIST_SUBSCRIPTIONS","id":"\ud800"}`, `{"code":2,"msg":"Invalid request: request ID must be an unsigned integer"}`},
			{`{"method":"LIST_SUBSCRIPTIONS","id":""}`, `{"code":2,"msg":"Invalid request: request ID must be an unsigned integer"}`},

			// The rows of the documented table of errors, in its order.
			{`{"method":"SET_PROPERTY","params":["combine",true],"id":5}`, `{"code":0,"msg":"Unknown property","id":5}`},
			{`{"method":"GET_PROPERTY","params":["Combined"],"id":"x"}`, `{"code":0,"msg":"Unknown property","id":"x"}`},
			{`{"method":"SET_PROPERTY","params":["combined","true"],"id":5}`, `{"code":1,"msg":"Invalid value type: expected Boolean"}`},
			{`{"method":"SET_PROPERTY","params":["combined"],"id":5}`, `{"code":1,"msg":"Invalid value type: expected Boolean"}`},
			{`{"method":"SET_PROPERTY","params":["combined",null],"id":5}`, `{"code":1,"msg":"Invalid value type: expected Boolean"}`},
			{`{"method":"SET_PROPERTY","params":[true,"combined"],"id":5}`, `{"code":2,"msg":"Invalid request: property name must be a string"}`},
			{`{"method":"LIST_SUBSCRIPTIONS"}`, `{"code":2,"msg":"Invalid request: request ID must be an unsigned integer"}`},
			{`{"method":"LIST_SUBSCRIPTIONS","id":1.5}`, `{"code":2,"msg":"Invalid request: request ID must be an unsigned integer"}`},
			{`{"method":"LIST_SUBSCRIPTIONS","id":9223372036854775808}`, `{"code":2,"msg":"Invalid request: request ID must be an unsigned integer"}`},
			{`{"method":"LIST_SUBSCRIPTIONS","id":{}}`, `{"code":2,"msg":"Invalid request: request ID must be an unsigned integer"}`},
			{`{"method":"LIST_SUBSCRIPTIONS","id":"` + long + `a"}`, `{"code":2,"msg":"Invalid request: request ID must be an unsigned integer"}`},
			{`{"method":"LIST_SUBSCRIPTIONS","id":"a b"}`, `{"code":2,"msg":"Invalid request: request ID must be an unsigned integer"}`},
			{`{ "method":"SUBSCRIBED","id":1}`, "{\"code\":2,\"msg\":\"Invalid request: unknown variant `SUBSCRIBED`, " + variants + ` at line 1 column 23"}`},
			{"{\"id\":1,\n\"method\":5}", "{\"code\":2,\"msg\":\"Invalid request: unknown variant `5`, " + variants + ` at line 2 column 10"}`},
			{`{"method":"SET_PROPERTY","params":["combined",true,1],"id":5}`, `{"code":2,"msg":"Invalid request: too many parameters"}`},
			{`{"method":"GET_PROPERTY","params":["combined",true],"id":5}`, `{"code":2,"msg":"Invalid request: too many parameters"}`},
			{`{"method":"LIST_SUBSCRIPTIONS","params":["btcusdt@trade"],"id":5}`, `{"code":2,"msg":"Invalid request: too many parameters"}`},
			{`{"method":"GET_PROPERTY","id":5}`, `{"code":2,"msg":"Invalid request: property name must be a string"}`},
			{`{"method":"SET_PROPERTY","params":[],"id":5}`, `{"code":2,"msg":"Invalid request: property name must be a string"}`},
			{`{"params":["btcusdt@trade"],"id":1}`, "{\"code\":2,\"msg\":\"Invalid request: missing field `method` at line 1 column 35\"}"},
			{`subscribe`, `{"code":3,"msg":"Invalid JSON: expected value at line 1 column 1"}`},
			{"{\n\"method\":\"SUBSCRIBE\",\n\"id\":}", `{"code":3,"msg":"Invalid JSON: expected value at line 3 column 6"}`},
			{`{"method":"SUBSCRIBE"`, `{"code":3,"msg":"Invalid JSON: expected value at line 1 column 21"}`},
			{``, `{"code":3,"msg":"Invalid JSON: expected value at line 1 column 0"}`},

			// Errors that the documentation does not list.
			{`["SUBSCRIBE"]`, `{"code":2,"msg":"Invalid request: expected an object at line 1 column 1"}`},
			{`{"method":"SUBSCRIBE","params":"btcusdt@trade","id":7}`, `{"code":2,"msg":"Invalid request: params must be an array","id":7}`},
			{`{"method":"SUBSCRIBE","params":["btcusdt@trade",1],"id":7}`, `{"code":2,"msg":"Invalid request: params must be an array of stream names","id":7}`},
			{`{"method":"SUBSCRIBE","id":7}`, `{"code":2,"msg":"Invalid request: params must be an array of stream names","id":7}`},
			{`{"method":"SUBSCRIBE","params":["btcusdt@trade","BTCUSDT@trade"],"id":7}`, `{"code":2,"msg":"Invalid request: unknown stream \"BTCUSDT@trade\"","id":7}`},
			{`{"method":"SUBSCRIBE","params":["btcusdt@depth7"],"id":7}`, `{"code":2,"msg":"Invalid request: unknown stream \"btcusdt@depth7\"","id":7}`},
			{`{"method":"SUBSCRIBE","params":["xrpusdt@trade"],"id":7}`, `{"code":2,"msg":"Invalid request: unknown stream \"xrpusdt@trade\"","id":7}`},
			{`{"method":"SUBSCRIBE","params":["btcusdt@trade","btcusdt@depth","ethusdt@depth"],"id":7}`, `{"code":2,"msg":"Invalid request: too many streams, the limit is 3 for each connection","id":7}`},

			// No error has changed anything.
			{`{"method":"LIST_SUBSCRIPTIONS","id":8}`, `{"result":["ethusdt@aggTrade"],"id":8}`},
			{`{"method":"GET_PROPERTY","params":["combined"],"id":42}`, fmt.Sprintf(`{"result":%t,"id":42}`, path == "/stream")},
		} {
			c.ask(tt[0], tt[1])
		}
	}
}

// SET_PROPERTY changes the form of all streams of the connection, UNSUBSCRIBE
// ends one of them.
func TestCombinedProperty(t *testing.T) {
	g := serving(t, nil)
	c := g.dial("/ws/btcusdt@bookTicker")
	other := g.dial("/ws/btcusdt@bookTicker")
	c.ask(`{"method":"SUBSCRIBE","params":["ethusdt@bookTicker"],"id":1}`, `{"result":null,"id":1}`)
	quotes := func(u, qty int) (btc, eth string) {
		g.event(0, "level", fmt.Sprintf(`,"sym":"BTC-USD","u":%d,"bids":[],"asks":[[6500100,%d]]`, 500+u, qty))
		g.event(0, "level", fmt.Sprintf(`,"sym":"ETH-USD","u":%d,"bids":[],"asks":[[350000,%d]]`, 400+u, qty))
		return fmt.Sprintf(`{"u":%d,"s":"BTCUSDT","b":"65000.00000000","B":"0.00030000","a":"65001.00000000","A":"0.000%d000"}`, 500+u, qty),
			fmt.Sprintf(`{"u":%d,"s":"ETHUSDT","b":"0.00000000","B":"0.00000000","a":"3500.00000000","A":"0.00%d0000"}`, 400+u, qty)
	}
	btc, eth := quotes(1, 40)
	c.want(btc, eth)
	other.want(btc)

	c.ask(`{"method":"SET_PROPERTY","params":["combined",true],"id":2}`, `{"result":null,"id":2}`)
	c.ask(`{"method":"GET_PROPERTY","params":["combined"],"id":3}`, `{"result":true,"id":3}`)
	c.ask(`{"method":"UNSUBSCRIBE","params":["btcusdt@bookTicker"],"id":4}`, `{"result":null,"id":4}`)
	btc, eth = quotes(2, 50)
	c.want(`{"stream":"ethusdt@bookTicker","data":` + eth + `}`)
	other.want(btc)

	c.ask(`{"method":"SET_PROPERTY","params":["combined",false],"id":5}`, `{"result":null,"id":5}`)
	_, eth = quotes(3, 60)
	c.want(eth)
}

func TestRefusedRequests(t *testing.T) {
	limited := func(o *fanout.Options) { o.MaxStreams = 2 }
	g := serving(t, limited)
	starting := newGateway(t, false, nil)
	for _, tt := range []struct {
		g      *gateway
		path   string
		status int
		body   string
	}{
		{g, "/ws/btcusdt@nothing", 400, `{"code":2,"msg":"Invalid request: unknown stream \"btcusdt@nothing\""}`},
		{g, "/ws/BTCUSDT@trade", 400, `{"code":2,"msg":"Invalid request: unknown stream \"BTCUSDT@trade\""}`},
		{g, "/stream?streams=btcusdt@trade//btcusdt@depth", 400, `{"code":2,"msg":"Invalid request: unknown stream \"\""}`},
		{g, "/stream?streams=btcusdt@trade/btcusdt@depth/btcusdt@depth5", 400, `{"code":2,"msg":"Invalid request: too many streams, the limit is 2 for each connection"}`},
		{g, "/ws?timeUnit=second", 400, `{"code":2,"msg":"Invalid request: unknown timeUnit \"second\""}`},
		{starting, "/ws/btcusdt@trade", 503, `{"code":-1001,"msg":"The market data is not available right now. Try again."}`},
		{starting, "/stream", 503, `{"code":-1001,"msg":"The market data is not available right now. Try again."}`},
	} {
		_, resp, err := websocket.Dial(t.Context(), tt.g.url+tt.path, nil)
		if err == nil || resp == nil || resp.StatusCode != tt.status {
			t.Fatalf("%s: %v, want status %d", tt.path, err, tt.status)
		}
		if body, _ := io.ReadAll(resp.Body); strings.TrimSpace(string(body)) != tt.body {
			t.Errorf("%s\n got %s\nwant %s", tt.path, body, tt.body)
		}
	}
	if resp, err := http.Get(g.url + "/ws"); err != nil || resp.StatusCode < 400 {
		t.Errorf("a request without an upgrade: %v %v", resp, err)
	}
}

func TestTooManyMessages(t *testing.T) {
	g := serving(t, nil)
	c := g.dial("/ws")
	for i := range 5 {
		c.ask(fmt.Sprintf(`{"method":"LIST_SUBSCRIPTIONS","id":%d}`, i), fmt.Sprintf(`{"result":[],"id":%d}`, i))
	}
	for range 6 { // in less than a second, also if the ones above took longer
		_ = c.conn.Write(c.Context(), websocket.MessageText, []byte(`{"method":"LIST_SUBSCRIPTIONS","id":5}`))
	}
	c.wantClose(websocket.StatusPolicyViolation)
}

// When the connection to the engine ends, the streams are closed and nobody
// can subscribe until the state is complete again.
func TestRestart(t *testing.T) {
	g := serving(t, nil)
	c, idle := g.dial("/ws/btcusdt@trade"), g.dial("/ws")
	g.streams.State.Disconnected()
	c.wantClose(websocket.StatusServiceRestart)
	idle.wantClose(websocket.StatusServiceRestart)
	if _, resp, err := websocket.Dial(t.Context(), g.url+"/ws", nil); err == nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("a connection without a state: %v", err)
	}
	g.begin(time.Second, instruments, strings.Replace(btcBook, "500", "600", 1), ethBook)
	g.event(2*time.Second, "heartbeat", "")
	c = g.dial("/ws/btcusdt@depth5@100ms/btcusdt@depth")
	g.event(2*time.Second+1, "level", `,"sym":"BTC-USD","u":601,"bids":[],"asks":[[6500100,0]]`)
	g.event(3*time.Second, "heartbeat", "")
	c.want(
		`{"lastUpdateId":601,"bids":[["65000.00000000","0.00030000"],["64999.00000000","0.00010000"]],"asks":[]}`,
		`{"e":"depthUpdate","E":1798074013000,"s":"BTCUSDT","U":601,"u":601,"b":[],"a":[["65001.00000000","0.00000000"]]}`,
	)
}

// With the log, a new run of the engine keeps the streams open, but not those
// of a symbol that it does not have any more.
func TestRemovedSymbol(t *testing.T) {
	g := newGateway(t, true, nil)
	g.begin(-time.Millisecond, instruments, btcBook, ethBook)
	g.event(0, "heartbeat", "")
	btc, both := g.dial("/ws/btcusdt@depth@100ms"), g.dial("/ws/btcusdt@depth/ethusdt@trade")
	g.epoch = "2"
	only, _, _ := strings.Cut(instruments, `,{"sym":"ETH`)
	g.begin(time.Millisecond, only+"]", strings.Replace(btcBook, `"u":500`, `"u":520`, 1))
	btc.want(`{"e":"depthUpdate","E":1798074011001,"s":"BTCUSDT","U":501,"u":520,"b":[],"a":[]}`)
	both.wantClose(websocket.StatusServiceRestart)
	btc.ask(`{"method":"SUBSCRIBE","params":["ethusdt@trade"],"id":1}`, `{"code":2,"msg":"Invalid request: unknown stream \"ethusdt@trade\"","id":1}`)
}

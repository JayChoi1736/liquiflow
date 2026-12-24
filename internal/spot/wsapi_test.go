package spot

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"

	"github.com/JayChoi1736/liquiflow/internal/budget"
	"github.com/JayChoi1736/liquiflow/internal/fanout"
	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/stats"
)

// The tests in this file run in synctest bubbles, whose clock begins at
// 2000-01-01, 946684800 in Unix time. The connections are pipes.

// instant returns a registry that writes each message at once and sends no
// pings, so that nothing but a test moves the clock.
func instant(memory *budget.Bytes) *fanout.Registry {
	o := fanout.DefaultOptions()
	o.FlushInterval, o.PingInterval, o.RequestMemory = 0, 0, memory
	return fanout.New(o)
}

// sameClient has the address of httptest.NewRequest, so that requests of get
// come from the same client.
type sameClient struct{ net.Conn }

func (sameClient) RemoteAddr() net.Addr { return &net.TCPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 1234} }

// apiGateway is a server with the WebSocket API.
type apiGateway struct {
	*testing.T
	http http.Client
}

func serveAPI(t *testing.T, a *API) *apiGateway {
	mux := http.NewServeMux()
	a.Handle(mux)
	server, listener := &http.Server{Handler: mux}, make(pipes)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		a.opts.Registry.CloseAll(1001, "")
		close(listener)
		server.Close()
	})
	return &apiGateway{t, http.Client{Transport: &http.Transport{
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			conn, other := net.Pipe()
			listener <- sameClient{other}
			return conn, nil
		},
	}}}
}

func (g *apiGateway) dial(query string) *client {
	g.Helper()
	conn, _, err := websocket.Dial(g.Context(), "ws://gateway"+WebSocketPath+query, &websocket.DialOptions{HTTPClient: &g.http})
	if err != nil {
		g.Fatal(err)
	}
	conn.SetReadLimit(1 << 20)
	g.Cleanup(func() { _ = conn.CloseNow() })
	return &client{g.T, conn}
}

// knock sends a handshake that must be refused, and returns the answer.
func knock(a *API, query string, header ...string) *httptest.ResponseRecorder {
	return get(http.HandlerFunc(a.ServeWebSocket), WebSocketPath+query, append([]string{
		"Connection", "keep-alive, Upgrade", "Upgrade", "websocket", "Sec-WebSocket-Version", "13", "Sec-WebSocket-Key", "bGlxdWlmbG93LXRlc3QtMQ==",
	}, header...)...)
}

func checkRefusal(t *testing.T, what string, w *httptest.ResponseRecorder, status int, body string) {
	t.Helper()
	if w.Code != status || w.Body.String() != body || w.Header().Get("Content-Type") != "application/json;charset=UTF-8" {
		t.Errorf("%s: %d %v\n got %s\nwant %d %s", what, w.Code, w.Header(), w.Body, status, body)
	}
}

const (
	sbeSession = "?responseFormat=sbe&sbeSchemaId=3&sbeSchemaVersion=5"
	notProven  = `{"code":-1001,"msg":"The market data is not available right now. Try again."}`
)

// rest returns the answer of the REST API to the same question.
func rest(t *testing.T, a *API, target, unit string) (status int, body string) {
	t.Helper()
	w := get(a, Prefix+strings.NewReplacer(`"`, "%22", "+", "%2B").Replace(target), "X-MBX-TIME-UNIT", unit)
	return w.Code, w.Body.String()
}

func TestAPIRequests(t *testing.T) {
	const (
		notJSON      = `{"id":null,"status":400,"error":{"code":-1135,"msg":"A request must be a JSON object."}}`
		badID        = `{"id":null,"status":400,"error":{"code":-1135,"msg":"The id must be an integer of 64 bits, a string or null."}}`
		badMethod    = `{"id":7,"status":400,"error":{"code":-1135,"msg":"The method must be a string."}}`
		badParams    = `{"id":7,"status":400,"error":{"code":-1135,"msg":"The params must be an object."}}`
		noSuchMethod = `{"id":7,"status":400,"error":{"code":-1020,"msg":"This method is not supported."}}`
	)
	synctest.Test(t, func(t *testing.T) {
		c := serveAPI(t, newAPI(t, Options{Registry: instant(nil)}, twoSymbols...)).dial("?returnRateLimits=false")
		for _, tt := range [][2]string{
			{`{"id":1,"method":"ping"}`, `{"id":1,"status":200,"result":{}}`},
			{`{"id":-9223372036854775808,"method":"ping"}`, `{"id":-9223372036854775808,"status":200,"result":{}}`},
			{`{"id":9223372036854775807,"method":"ping"}`, `{"id":9223372036854775807,"status":200,"result":{}}`},
			{`{"method":"ping","id":"b2f0a7de-7f0e-4b58-9d0e-5f3c8f1f7a10"}`, `{"id":"b2f0a7de-7f0e-4b58-9d0e-5f3c8f1f7a10","status":200,"result":{}}`},
			{`{"id":"","method":"ping"}`, `{"id":"","status":200,"result":{}}`},
			{` { "id" : "\u0041 \"\\\n 가" , "method" : "\u0070ing" } `, `{"id":"\u0041 \"\\\n 가","status":200,"result":{}}`},
			{`{"id":"` + strings.Repeat("x", 300) + `","method":"ping"}`, `{"id":"` + strings.Repeat("x", 300) + `","status":200,"result":{}}`},
			{`{"id":null,"method":"ping"}`, `{"id":null,"status":200,"result":{}}`},
			{`{"id":1,"method":"time"}`, `{"id":1,"status":200,"result":{"serverTime":946684800000}}`},
			{`{"id":1,"method":"v3/ping","params":{}}`, `{"id":1,"status":200,"result":{}}`},
			{`{"id":1,"method":"v3/ticker.price","params":{"symbol":"BTCUSDT"}}`, `{"id":1,"status":200,"result":` + btcPrice + `}`},
			{`{"id":1,"method":"ping","params":null,"unknown":[]}`, `{"id":1,"status":200,"result":{}}`},
			{`{"id":1,"method":"ping","params":{"apiKey":"ignored"}}`, `{"id":1,"status":200,"result":{}}`},

			{`{"method":"ping"}`, badID},
			{`{"ID":1,"method":"ping"}`, badID},
			{`{"id":1.5,"method":"ping"}`, badID},
			{`{"id":1e3,"method":"ping"}`, badID},
			{`{"id":9223372036854775808,"method":"ping"}`, badID},
			{`{"id":-9223372036854775809,"method":"ping"}`, badID},
			{`{"id":{},"method":"ping"}`, badID},
			{`{"id":[1],"method":"ping"}`, badID},
			{`{"id":true,"method":"ping"}`, badID},

			{``, notJSON},
			{`ping`, notJSON},
			{`"ping"`, notJSON},
			{`null`, notJSON},
			{`[{"id":7,"method":"ping"}]`, notJSON},
			{`{"id":7,"method":"ping"`, notJSON},
			{`{"id":7,"method":"ping"}{}`, notJSON},
			{`{"id":7,"method":'ping'}`, notJSON},

			{`{"id":7}`, badMethod},
			{`{"id":7,"Method":"ping"}`, badMethod},
			{`{"id":7,"method":null}`, badMethod},
			{`{"id":7,"method":["ping"]}`, badMethod},
			{`{"id":7,"method":"ping","params":[]}`, badParams},
			{`{"id":7,"method":"ping","params":""}`, badParams},
			{`{"id":7,"method":"ping","params":0}`, badParams},
			{`{"id":7,"method":"ping","params":false}`, badParams},

			{`{"id":7,"method":""}`, noSuchMethod},
			{`{"id":7,"method":"Ping"}`, noSuchMethod},
			{`{"id":7,"method":"v1/ping"}`, noSuchMethod},
			{`{"id":7,"method":"v3/v3/ping"}`, noSuchMethod},
			{`{"id":7,"method":"trades"}`, noSuchMethod}, // the name in the REST API
			{`{"id":7,"method":"ticker/24hr"}`, noSuchMethod},
			{`{"id":7,"method":"SUBSCRIBE","params":{}}`, noSuchMethod},
		} {
			c.ask(tt[0], tt[1])
		}
		for _, name := range []string{
			"executionRules", "referencePrice", "referencePrice.calculation", "blockTrades.historical",
			"session.logon", "session.status", "session.logout", "session.subscriptions",
			"order.place", "order.test", "order.status", "order.cancel", "order.cancelReplace", "order.amend.keepPriority", "order.amendments",
			"openOrders.status", "openOrders.cancelAll", "openOrderLists.status", "allOrders", "allOrderLists",
			"orderList.place", "orderList.place.oco", "orderList.place.oto", "orderList.place.otoco", "orderList.place.opo", "orderList.place.opoco",
			"orderList.status", "orderList.cancel", "sor.order.place", "sor.order.test",
			"account.status", "account.commission", "account.rateLimits.orders", "myTrades", "myAllocations", "myFilters", "myPreventedMatches",
			"userDataStream.subscribe", "userDataStream.subscribe.signature", "userDataStream.unsubscribe",
		} {
			c.ask(`{"id":7,"method":"`+name+`","params":{"symbol":"BTCUSDT"}}`, noSuchMethod)
			c.ask(`{"id":7,"method":"v3/`+name+`"}`, noSuchMethod)
		}
	})
}

// Every method has the result of its REST path. The tests of that API have the
// values.
func TestAPIMethods(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newLogAPI(t, nil, midnight...)
		a.opts.Registry = instant(nil)
		g := serveAPI(t, a)
		inMillis, inMicros := g.dial("?returnRateLimits=false"), g.dial("?returnRateLimits=false&timeUnit=MICROSECOND")
		tested := map[string]bool{}
		for _, tt := range []struct{ method, params, target string }{
			{"ping", `{}`, "ping"},
			{"time", `{}`, "time"},
			{"exchangeInfo", `{}`, "exchangeInfo"},
			{"exchangeInfo", `{"symbols":["ETHUSDT", "BTCUSDT"],"showPermissionSets":false}`, `exchangeInfo?symbols=["ETHUSDT","BTCUSDT"]&showPermissionSets=false`},
			{"exchangeInfo", `{"permissions":["MARGIN","SPOT"]}`, `exchangeInfo?permissions=["MARGIN","SPOT"]`},
			{"exchangeInfo", `{"permissions":"MARGIN"}`, `exchangeInfo?permissions=MARGIN`},
			{"depth", `{"symbol":"BTCUSDT","limit":1}`, "depth?symbol=BTCUSDT&limit=1"},
			{"trades.recent", `{"symbol":"BTCUSDT","limit":2}`, "trades?symbol=BTCUSDT&limit=2"},
			{"trades.historical", `{"symbol":"BTCUSDT","fromId":2,"limit":2}`, "historicalTrades?symbol=BTCUSDT&fromId=2&limit=2"},
			{"trades.aggregate", `{"symbol":"BTCUSDT","startTime":1798156799999,"endTime":1798156800000}`, "aggTrades?symbol=BTCUSDT&startTime=1798156799999&endTime=1798156800000"},
			{"klines", `{"symbol":"BTCUSDT","interval":"1d","timeZone":"+08:00"}`, "klines?symbol=BTCUSDT&interval=1d&timeZone=+08:00"},
			{"uiKlines", `{"symbol":"BTCUSDT","interval":"1m","limit":"3","timeZone":8}`, "uiKlines?symbol=BTCUSDT&interval=1m&limit=3&timeZone=8"},
			{"avgPrice", `{"symbol":"BTCUSDT"}`, "avgPrice?symbol=BTCUSDT"},
			{"ticker.24hr", `{"symbols":["ETHUSDT","BTCUSDT"],"type":"MINI"}`, `ticker/24hr?symbols=["ETHUSDT","BTCUSDT"]&type=MINI`},
			{"ticker.tradingDay", `{"symbol":"BTCUSDT","timeZone":0}`, "ticker/tradingDay?symbol=BTCUSDT&timeZone=0"},
			{"ticker", `{"symbol":"BTCUSDT","windowSize":"3m"}`, "ticker?symbol=BTCUSDT&windowSize=3m"},
			{"ticker.price", `{"symbols":["BTCUSDT"]}`, `ticker/price?symbols=["BTCUSDT"]`},
			{"ticker.book", `{"symbolStatus":"TRADING"}`, "ticker/bookTicker?symbolStatus=TRADING"},
		} {
			tested[tt.method] = true
			for unit, c := range map[string]*client{"MILLISECOND": inMillis, "MICROSECOND": inMicros} {
				status, result := rest(t, a, tt.target, unit)
				if status != http.StatusOK {
					t.Fatalf("%s: %d %s", tt.target, status, result)
				}
				c.ask(`{"id":1,"method":"`+tt.method+`","params":`+tt.params+`}`, `{"id":1,"status":200,"result":`+result+`}`)
			}
		}
		if len(tested) != 15 || len(apiMethods) != 15 {
			t.Errorf("%d of %d methods tested, want 15", len(tested), len(apiMethods))
		}
		inMicros.ask(`{"id":2,"method":"trades.recent","params":{"symbol":"BTCUSDT","limit":1}}`,
			`{"id":2,"status":200,"result":[{"id":5,"price":"64800.00000000","qty":"0.00050000","quoteQty":"32.40000000","time":1798156930250400,"isBuyerMaker":true,"isBestMatch":true}]}`)

		for _, tt := range []struct {
			method, params, target string
			code                   int
		}{
			{"ping", `{"symbol":"BTCUSDT"}`, "ping?symbol=BTCUSDT", -1101},
			{"depth", `{}`, "depth", -1102},
			{"klines", `{"symbol":"BTCUSDT"}`, "klines?symbol=BTCUSDT", -1102},
			{"depth", `{"symbol":""}`, "depth?symbol=", -1105},
			{"depth", `{"symbol":null}`, "depth?symbol=", -1105},
			{"ticker.price", `{"symbols":[]}`, "ticker/price?symbols=[]", -1105},
			{"depth", `{"symbol":"BTCUSDT","fromId":1}`, "depth?symbol=BTCUSDT&fromId=1", -1104},
			{"depth", `{"Symbol":"BTCUSDT"}`, "depth?Symbol=BTCUSDT", -1104},
			{"depth", `{"symbol":"btcusdt"}`, "depth?symbol=btcusdt", -1100},
			{"depth", `{"symbol":["BTCUSDT"]}`, `depth?symbol=["BTCUSDT"]`, -1100},
			{"depth", `{"symbol":"BTCUSDT","limit":-1}`, "depth?symbol=BTCUSDT&limit=-1", -1100},
			{"depth", `{"symbol":"BTCUSDT","limit":5.0}`, "depth?symbol=BTCUSDT&limit=5.0", -1100},
			{"depth", `{"symbol":"BTCUSDT","limit":true}`, "depth?symbol=BTCUSDT&limit=true", -1100},
			{"ticker.price", `{"symbols":[1]}`, "ticker/price?symbols=[1]", -1100},
			{"ticker.price", `{"symbols":"BTCUSDT"}`, "ticker/price?symbols=BTCUSDT", -1100},
			{"trades.recent", `{"symbol":"BTCUSDT","limit":2147483648}`, "trades?symbol=BTCUSDT&limit=2147483648", -1018},
			{"trades.recent", `{"symbol":"BTCUSDT","limit":0}`, "trades?symbol=BTCUSDT&limit=0", -1130},
			{"exchangeInfo", `{"showPermissionSets":1}`, "exchangeInfo?showPermissionSets=1", -1130},
			{"ticker", `{"symbol":"BTCUSDT","windowSize":"8d"}`, "ticker?symbol=BTCUSDT&windowSize=8d", -1130},
			{"klines", `{"symbol":"BTCUSDT","interval":"2m"}`, "klines?symbol=BTCUSDT&interval=2m", -1120},
			{"avgPrice", `{"symbol":"BNBUSDT"}`, "avgPrice?symbol=BNBUSDT", -1121},
			{"exchangeInfo", `{"symbolStatus":"OPEN"}`, "exchangeInfo?symbolStatus=OPEN", -1122},
			{"trades.aggregate", `{"symbol":"BTCUSDT","fromId":1,"endTime":1}`, "aggTrades?symbol=BTCUSDT&fromId=1&endTime=1", -1128},
			{"ticker.24hr", `{"type":"mini"}`, "ticker/24hr?type=mini", -1139},
			{"ticker.book", `{"symbols":["BTCUSDT","BTCUSDT"]}`, `ticker/bookTicker?symbols=["BTCUSDT","BTCUSDT"]`, -1151},
			{"ticker.tradingDay", `{"symbol":"BTCUSDT","symbolStatus":"HALT"}`, "ticker/tradingDay?symbol=BTCUSDT&symbolStatus=HALT", -1220},
		} {
			status, body := rest(t, a, tt.target, "")
			if status != http.StatusBadRequest || !strings.HasPrefix(body, fmt.Sprintf(`{"code":%d,`, tt.code)) {
				t.Errorf("%s: %d %s, want code %d", tt.target, status, body, tt.code)
			}
			inMillis.ask(`{"id":"x","method":"`+tt.method+`","params":`+tt.params+`}`, `{"id":"x","status":400,"error":`+body+`}`)
		}
	})
}

// The client reads nothing until it has sent everything.
func TestAPIOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := serveAPI(t, newAPI(t, Options{Registry: instant(nil)}, twoSymbols...)).dial("?returnRateLimits=false")
		var want []string
		for i := range 200 {
			if i%3 == 0 {
				c.send(fmt.Sprintf(`{"id":%d,"method":"ticker.book"}`, i))
				want = append(want, fmt.Sprintf(`{"id":%d,"status":200,"result":[%s,%s]}`, i, btcBest, ethBest))
			} else {
				c.send(fmt.Sprintf(`{"id":%d,"method":"ping"}`, i))
				want = append(want, fmt.Sprintf(`{"id":%d,"status":200,"result":{}}`, i))
			}
		}
		c.want(want...)
	})
}

// usage is the field rateLimits with the default limit.
func usage(count int) string {
	return fmt.Sprintf(`"rateLimits":[{"rateLimitType":"REQUEST_WEIGHT","interval":"MINUTE","intervalNum":1,"limit":6000,"count":%d}]`, count)
}

func TestReturnRateLimits(t *testing.T) {
	const wrong = `"status":400,"error":{"code":-1130,"msg":"The parameter returnRateLimits must be true or false."}`
	synctest.Test(t, func(t *testing.T) {
		g := serveAPI(t, newAPI(t, Options{WeightLimit: DefaultWeightLimit, Registry: instant(nil)}, twoSymbols...))
		c := g.dial("") // costs 2
		for _, tt := range [][2]string{
			{`{"id":1,"method":"ping"}`, `{"id":1,"status":200,"result":{},` + usage(3) + `}`},
			{`{"id":2,"method":"ping","params":{"returnRateLimits":false}}`, `{"id":2,"status":200,"result":{}}`},
			{`{"id":3,"method":"ticker.price","params":{"symbol":"BTCUSDT","returnRateLimits":true}}`, `{"id":3,"status":200,"result":` + btcPrice + `,` + usage(6) + `}`},
			// Wrong requests cost what the method costs, or 1.
			{`{"id":4,"method":"depth","params":{"symbol":"BTCUSDT","returnRateLimits":"no"}}`, `{"id":4,` + wrong + `,` + usage(11) + `}`},
			{`{"id":5,"method":"ping","params":{"returnRateLimits":null}}`, `{"id":5,` + wrong + `,` + usage(12) + `}`},
			{`{"id":6,"method":"trades.recent"}`, `{"id":6,"status":400,"error":{"code":-1102,"msg":"This path needs the parameter symbol."},` + usage(37) + `}`},
			{`{"id":7,"method":"order.place","params":{"returnRateLimits":false}}`, `{"id":7,"status":400,"error":{"code":-1020,"msg":"This method is not supported."}}`},
			{`{`, `{"id":null,"status":400,"error":{"code":-1135,"msg":"A request must be a JSON object."},` + usage(39) + `}`},
		} {
			c.ask(tt[0], tt[1])
		}
		c = g.dial("?returnRateLimits=false")
		c.ask(`{"id":8,"method":"ping"}`, `{"id":8,"status":200,"result":{}}`)
		c.ask(`{"id":9,"method":"ping","params":{"returnRateLimits":true}}`, `{"id":9,"status":200,"result":{},`+usage(43)+`}`)
		c.ask(`{"id":10,"method":"ping","params":{"returnRateLimits":0}}`, `{"id":10,`+wrong+`}`)
		c = g.dial("?returnRateLimits=true")
		c.ask(`{"id":11,"method":"ping"}`, `{"id":11,"status":200,"result":{},`+usage(47)+`}`)
		// Statistics cost 4 for each of the two symbols, also if the status excludes them.
		c.ask(`{"id":12,"method":"ticker.tradingDay","params":{"symbolStatus":"HALT"}}`, `{"id":12,"status":200,"result":[],`+usage(55)+`}`)
		c.ask(`{"id":13,"method":"ticker","params":{"symbolStatus":"HALT"}}`, `{"id":13,"status":200,"result":[],`+usage(63)+`}`)
		c.ask(`{"id":14,"method":"ticker","params":{"windowSize":"1h"}}`,
			`{"id":14,"status":400,"error":{"code":-1102,"msg":"This path needs the parameter symbol or symbols or symbolStatus."},`+usage(67)+`}`)

		unlimited := serveAPI(t, newAPI(t, Options{Registry: instant(nil)}, twoSymbols...)).dial("")
		unlimited.ask(`{"id":1,"method":"ping"}`, `{"id":1,"status":200,"result":{},"rateLimits":[]}`)
	})
}

// REST and all connections of a client share its weight.
func TestAPIWeight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newAPI(t, Options{WeightLimit: 30, Registry: instant(nil)}, twoSymbols...)
		g := serveAPI(t, a)
		used := func(n int) string {
			return fmt.Sprintf(`"rateLimits":[{"rateLimitType":"REQUEST_WEIGHT","interval":"MINUTE","intervalNum":1,"limit":30,"count":%d}]`, n)
		}
		const over = `"code":-1003,"msg":"This IP has used its weight of 30 for this minute. Try again in the next minute."`
		time.Sleep(12500 * time.Millisecond)
		c := g.dial("")
		if w := get(a, Prefix+"trades?symbol=BTCUSDT"); w.Header().Get("X-MBX-USED-WEIGHT-1M") != "27" {
			t.Errorf("weight %s after REST", w.Header().Get("X-MBX-USED-WEIGHT-1M"))
		}
		c.ask(`{"id":1,"method":"ping"}`, `{"id":1,"status":200,"result":{},`+used(28)+`}`)
		other := g.dial("?timeUnit=MICROSECOND")
		other.ask(`{"id":2,"method":"ping"}`, `{"id":2,"status":429,"error":{`+over+`,"data":{"serverTime":946684812500000,"retryAfter":946684860000000}},`+used(30)+`}`)
		c.ask(`{"id":3,"method":"nothing"}`, `{"id":3,"status":429,"error":{`+over+`,"data":{"serverTime":946684812500,"retryAfter":946684860000}},`+used(30)+`}`)
		if status, body := rest(t, a, "ping", ""); status != http.StatusTooManyRequests || body != `{`+over+`}` {
			t.Errorf("REST answers %d %s", status, body)
		}
		w := knock(a, "?timeUnit=wrong")
		checkRefusal(t, "a connection", w, http.StatusTooManyRequests, `{`+over+`}`)
		if w.Header().Get("Retry-After") != "48" {
			t.Errorf("Retry-After %q", w.Header().Get("Retry-After"))
		}
		time.Sleep(47500 * time.Millisecond)
		c.ask(`{"id":4,"method":"ping"}`, `{"id":4,"status":200,"result":{},`+used(1)+`}`)
	})
}

func TestAPIAddress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newAPI(t, Options{Registry: instant(nil)}, twoSymbols...)
		const (
			badFormat = `{"code":-1130,"msg":"The parameter responseFormat must be sbe or json."}`
			badHeader = `{"code":-1152,"msg":"The parameters sbeSchemaId and sbeSchemaVersion must be numbers."}`
			badSchema = `{"code":-1153,"msg":"The only SBE schema of this gateway is 3:5."}`
			badUnit   = `{"code":-1194,"msg":"The parameter timeUnit must be MILLISECOND or MICROSECOND."}`
			badLimits = `{"code":-1130,"msg":"The parameter returnRateLimits must be true or false."}`
			twice     = `{"code":-1101,"msg":"A parameter was sent more than once."}`
		)
		for _, tt := range [][2]string{
			{"?responseFormat=xml", badFormat},
			{"?responseFormat=SBE&sbeSchemaId=3&sbeSchemaVersion=5", badFormat},
			{"?responseFormat=", badFormat},
			{"?responseFormat=sbe&responseFormat=json", twice},
			{"?responseFormat=sbe", badHeader},
			{"?responseFormat=sbe&sbeSchemaId=3", badHeader},
			{"?responseFormat=sbe&sbeSchemaVersion=5", badHeader},
			{"?responseFormat=sbe&sbeSchemaId=three&sbeSchemaVersion=5", badHeader},
			{"?responseFormat=sbe&sbeSchemaId=3&sbeSchemaVersion=-5", badHeader},
			{"?responseFormat=sbe&sbeSchemaId=3:5", badHeader},
			{"?responseFormat=sbe&sbeSchemaId=3&sbeSchemaVersion=6", badSchema},
			{"?responseFormat=sbe&sbeSchemaId=1&sbeSchemaVersion=0", badSchema},
			{"?timeUnit=second", badUnit},
			{"?timeUnit=Microsecond", badUnit},
			{sbeSession + "&timeUnit=second", badUnit},
			{"?returnRateLimits=yes", badLimits},
			{"?returnRateLimits=", badLimits},
			{sbeSession + "&returnRateLimits=False", badLimits},
			{"?returnRateLimits=true&returnRateLimits=true", twice},
			{"?timeUnit=%zz", `{"code":-1100,"msg":"The query string is not well-formed."}`},
		} {
			checkRefusal(t, tt[0], knock(a, tt[0]), http.StatusBadRequest, tt[1])
		}

		g := serveAPI(t, a)
		for query, serverTime := range map[string]string{
			"":                      "946684800000",
			"?timeUnit=MILLISECOND": "946684800000",
			"?timeUnit=millisecond": "946684800000",
			"?timeUnit=MICROSECOND": "946684800000000",
			"?timeUnit=microsecond": "946684800000000",
			"?responseFormat=json&sbeSchemaId=x&sbeSchemaVersion=9&other=1": "946684800000",
		} {
			g.dial(query).ask(`{"id":1,"method":"time"}`, `{"id":1,"status":200,"result":{"serverTime":`+serverTime+`},"rateLimits":[]}`)
		}
	})
}

// What the registry refuses is JSON too, also for a client that wants SBE.
func TestAPIRefusals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := fanout.DefaultOptions()
		o.PingInterval, o.ConnectLimit, o.MaxConnections = 0, 3, 1
		a := newAPI(t, Options{Registry: fanout.New(o)}, twoSymbols...)
		g := serveAPI(t, a)

		checkRefusal(t, "no handshake", get(http.HandlerFunc(a.ServeWebSocket), WebSocketPath), http.StatusBadRequest,
			`{"code":-1020,"msg":"the request is not a WebSocket handshake"}`)
		w := knock(a, sbeSession, "Sec-WebSocket-Version", "12")
		checkRefusal(t, "version 12", w, http.StatusUpgradeRequired, `{"code":-1020,"msg":"handshake error: bad \"Sec-WebSocket-Version\" header"}`)
		if w.Header().Get("Sec-WebSocket-Version") != "13" {
			t.Errorf("Sec-WebSocket-Version %q", w.Header().Get("Sec-WebSocket-Version"))
		}
		g.dial(sbeSession)
		w = knock(a, sbeSession)
		checkRefusal(t, "attempt 4", w, http.StatusTooManyRequests, `{"code":-1003,"msg":"too many connection attempts"}`)
		if w.Header().Get("Retry-After") != "300" {
			t.Errorf("Retry-After %q", w.Header().Get("Retry-After"))
		}
		time.Sleep(5 * time.Minute)
		checkRefusal(t, "connection 2", knock(a, sbeSession), http.StatusServiceUnavailable, `{"code":-1001,"msg":"too many connections"}`)
		a.opts.Registry.StopAccepting()
		checkRefusal(t, "shutdown", knock(a, sbeSession), http.StatusServiceUnavailable, `{"code":-1001,"msg":"the gateway is shutting down"}`)
	})
}

// While the market data is not proven, nobody can connect, and open
// connections get errors.
func TestAPIUnavailable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		starting := newAPI(t, Options{Registry: instant(nil)})
		checkRefusal(t, "before the first event", knock(starting, ""), http.StatusServiceUnavailable, notProven)
		checkRefusal(t, "before the first event, in SBE", knock(starting, sbeSession), http.StatusServiceUnavailable, notProven)
		checkRefusal(t, "a wrong URL", knock(starting, "?timeUnit=x"), http.StatusBadRequest, `{"code":-1194,"msg":"The parameter timeUnit must be MILLISECOND or MICROSECOND."}`)

		a := newAPI(t, Options{Registry: instant(nil)}, twoSymbols...)
		c := serveAPI(t, a).dial("?returnRateLimits=false")
		a.market.Disconnected()
		c.ask(`{"id":1,"method":"ping"}`, `{"id":1,"status":503,"error":`+notProven+`}`)
		c.ask(`{"id":2,"method":"depth","params":{"symbol":"BTCUSDT"}}`, `{"id":2,"status":503,"error":`+notProven+`}`)
		c.ask(`{"id":3,"method":"depth"}`, `{"id":3,"status":400,"error":{"code":-1102,"msg":"This path needs the parameter symbol."}}`)
	})
}

// A reply that does not fit into the memory becomes an error. If that does not
// fit either, the connection ends, because the client would wait forever.
func TestAPIMemory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		memory := budget.New(200)
		c := serveAPI(t, newAPI(t, Options{Registry: instant(memory)}, twoSymbols...)).dial("?returnRateLimits=false")
		c.ask(`{"id":1,"method":"exchangeInfo"}`, `{"id":1,"status":503,"error":`+notProven+`}`)
		c.ask(`{"id":2,"method":"ping"}`, `{"id":2,"status":200,"result":{}}`)
		synctest.Wait()
		release, ok := memory.Reserve(190)
		if !ok {
			t.Fatalf("%d bytes are still taken", memory.Used())
		}
		defer release()
		c.send(`{"id":3,"method":"ping"}`)
		c.wantClose(websocket.StatusTryAgainLater)
	})
}

// spotMessage returns a message of schema 3:5 in hexadecimal digits.
func spotMessage(t *testing.T, template, blockLength uint16, fields ...any) string {
	t.Helper()
	var b bytes.Buffer
	for _, v := range append([]any{blockLength, template, uint16(3), uint16(5)}, fields...) {
		if err := binary.Write(&b, binary.LittleEndian, v); err != nil {
			t.Fatal(err)
		}
	}
	return fmt.Sprintf("%x", b.Bytes())
}

// sbeError returns an ErrorResponse. A time of 0 is null.
func sbeError(t *testing.T, code int16, msg string, serverTime, retryAfter int64) string {
	t.Helper()
	if serverTime == 0 {
		serverTime, retryAfter = math.MinInt64, math.MinInt64
	}
	return spotMessage(t, 100, 18, code, serverTime, retryAfter, uint16(len(msg)), []byte(msg), uint32(0))
}

// askSBE compares the parts of a WebSocketResponse. Each rate limit has its
// type, interval, number of intervals, limit and count.
func (c *client) askSBE(msg string, status uint16, id string, limits [][5]int64, result string) {
	c.Helper()
	c.send(msg)
	typ, b, err := c.next()
	if err != nil || typ != websocket.MessageBinary {
		c.Fatalf("%.100s: got type %v, %v", msg, typ, err)
	}
	take := func(n int) []byte {
		if n > len(b) {
			c.Fatalf("%.100s: the reply ends %d bytes too early", msg, n-len(b))
		}
		part := b[:n]
		b = b[n:]
		return part
	}
	u16 := func() uint16 { return binary.LittleEndian.Uint16(take(2)) }
	if head := fmt.Sprintf("%x", take(8)); head != spotMessage(c.T, 50, 3) {
		c.Fatalf("%.100s: header %s", msg, head)
	}
	if deprecated := take(1)[0]; deprecated != 0 {
		c.Errorf("%.100s: deprecated %d", msg, deprecated)
	}
	gotStatus := u16()
	if block := u16(); block != 19 {
		c.Fatalf("%.100s: rateLimits has blocks of %d bytes", msg, block)
	}
	var gotLimits [][5]int64
	for range u16() {
		l := take(19)
		gotLimits = append(gotLimits, [5]int64{int64(l[0]), int64(l[1]), int64(l[2]), int64(binary.LittleEndian.Uint64(l[3:])), int64(binary.LittleEndian.Uint64(l[11:]))})
	}
	gotID := string(take(int(take(1)[0])))
	gotResult := fmt.Sprintf("%x", take(int(binary.LittleEndian.Uint32(take(4)))))
	if gotStatus != status || gotID != id || fmt.Sprint(gotLimits) != fmt.Sprint(limits) || gotResult != result || len(b) != 0 {
		c.Errorf("%.100s\n got %d %q %v %s and %d bytes\nwant %d %q %v %s", msg, gotStatus, gotID, gotLimits, gotResult, len(b), status, id, limits, result)
	}
}

func TestSBESession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := serveAPI(t, newAPI(t, Options{WeightLimit: DefaultWeightLimit, Registry: instant(nil)}, twoSymbols...))
		pong := spotMessage(t, 101, 0)
		now := spotMessage(t, 102, 8, int64(946684800000000))
		c := g.dial(sbeSession)
		used := func(n int64) [][5]int64 { return [][5]int64{{2, 1, 1, 6000, n}} } // REQUEST_WEIGHT, MINUTE
		c.askSBE(`{"id":1,"method":"ping"}`, 200, "1", used(3), pong)
		c.askSBE(`{"id":-5,"method":"time"}`, 200, "-5", used(4), now)
		c.askSBE(`{"id":null,"method":"ping","params":{"returnRateLimits":false}}`, 200, "", nil, pong)
		c.askSBE(`{"id":"\u0041-1","method":"depth"}`, 400, "A-1", used(10), sbeError(t, -1102, "This path needs the parameter symbol.", 0, 0))

		c = g.dial(sbeSession + "&returnRateLimits=false&timeUnit=MILLISECOND") // the times stay in microseconds
		c.askSBE(`{"id":"t","method":"time"}`, 200, "t", nil, now)
		c.askSBE(`{"id":"o","method":"order.place"}`, 400, "o", nil, sbeError(t, -1020, "This method is not supported.", 0, 0))
		c.askSBE(`[]`, 400, "", nil, sbeError(t, -1135, "A request must be a JSON object.", 0, 0))
		const tooLong = "In an SBE session, the id must not be longer than 254 bytes."
		long := strings.Repeat("x", 254)
		c.askSBE(`{"id":"`+long+`","method":"ping"}`, 200, long, nil, pong)
		c.askSBE(`{"id":"`+long+`x","method":"ping"}`, 400, "", nil, sbeError(t, -1135, tooLong, 0, 0))
		c.askSBE(`{"id":"`+strings.Repeat(`\u00e9`, 127)+`","method":"ping"}`, 200, strings.Repeat("é", 127), nil, pong)
		c.askSBE(`{"id":"`+strings.Repeat(`\u00e9`, 128)+`","method":"ping"}`, 400, "", nil, sbeError(t, -1135, tooLong, 0, 0))

		c = serveAPI(t, newAPI(t, Options{WeightLimit: 2, Registry: instant(nil)}, twoSymbols...)).dial(sbeSession)
		c.askSBE(`{"id":2,"method":"ping"}`, 429, "2", [][5]int64{{2, 1, 1, 2, 2}},
			sbeError(t, -1003, "This IP has used its weight of 2 for this minute. Try again in the next minute.", 946684800000000, 946684860000000))
	})
}

// unencodable is a result with a number that is too large for SBE.
type unencodable struct{ pong }

func (unencodable) AppendSBE(dst []byte) ([]byte, error) { return dst, errors.New("too large") }

func TestSBEAnswerThatDoesNotFit(t *testing.T) {
	apiMethods["test"] = method{nil, func(*API, *params) (int, answer) {
		return 1, func(context.Context) (Result, error) { return unencodable{}, nil }
	}}
	defer delete(apiMethods, "test")
	synctest.Test(t, func(t *testing.T) {
		c := serveAPI(t, newAPI(t, Options{Registry: instant(nil)}, twoSymbols...)).dial(sbeSession)
		c.askSBE(`{"id":1,"method":"test"}`, 503, "1", nil, sbeError(t, -1001, "The market data is not available right now. Try again.", 0, 0))
		c.askSBE(`{"id":2,"method":"ping"}`, 200, "2", nil, spotMessage(t, 101, 0))
	})
}

// The connections end with those of the streams.
func TestAPIShutdown(t *testing.T) {
	start := func(t *testing.T) (*Streams, *apiGateway) {
		s := &Streams{Registry: instant(nil)}
		values, state := stats.New(s, market.Config{Source: market.SourceAny}, nil)
		s.State = state
		apply(t, state, twoSymbols...)
		return s, serveAPI(t, New(state, values, Options{Registry: s.Registry}))
	}
	// The notice is sent after 50 ms, and the only connection ends 2 s later.
	for query, want := range map[string]string{
		"":                      fmt.Sprintf("%x", `{"event":{"e":"serverShutdown","E":946684800050,"T":946684802050}}`),
		"?timeUnit=MICROSECOND": fmt.Sprintf("%x", `{"event":{"e":"serverShutdown","E":946684800050000,"T":946684802050000}}`),
		sbeSession:              spotMessage(t, 610, 8, int64(946684800050000)),
	} {
		synctest.Test(t, func(t *testing.T) {
			s, g := start(t)
			c := g.dial(query)
			synctest.Wait() // the client can be faster than the registry, which then knows no connection yet
			go s.Drain(t.Context(), 50*time.Millisecond, 2*time.Second)
			typ, msg, err := c.next()
			if err != nil || fmt.Sprintf("%x", msg) != want || (typ == websocket.MessageBinary) != (query == sbeSession) {
				t.Errorf("%q: got type %v, %q, %v", query, typ, msg, err)
			}
			begin := time.Now()
			c.wantClose(websocket.StatusGoingAway)
			if left := time.Since(begin); left != 2*time.Second {
				t.Errorf("%q: the connection ends after %v", query, left)
			}
		})
	}
	synctest.Test(t, func(t *testing.T) {
		s, g := start(t)
		c := g.dial("")
		synctest.Wait()
		s.State.Disconnected()
		c.wantClose(websocket.StatusServiceRestart)
	})
}

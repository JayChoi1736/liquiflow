package spot

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// form is a way to ask the API. ask returns the decoded answer to a request that
// must succeed, with times in microseconds.
type form struct {
	name string
	ask  func(t *testing.T, path string, params map[string]string) any
}

// forms returns the ways to ask a. The first one is the model for the others.
// Other tests compare it with literals.
func forms(t *testing.T, a *API) []form {
	a.opts.Registry = instant(nil)
	g := serveAPI(t, a)
	rest := func(t *testing.T, path string, params map[string]string, header ...string) any {
		t.Helper()
		w := get(a, urlOf(path, params), header...)
		if w.Code != http.StatusOK {
			t.Fatalf("%d %q", w.Code, w.Body)
		}
		return decoded(t, w)
	}
	return []form{
		{"REST JSON", func(t *testing.T, path string, params map[string]string) any {
			t.Helper()
			return rest(t, path, params, "X-MBX-TIME-UNIT", "MICROSECOND")
		}},
		{"REST SBE", func(t *testing.T, path string, params map[string]string) any {
			t.Helper()
			return rest(t, path, params, "Accept", typeSBE, "X-MBX-SBE", "3:5")
		}},
		{"WebSocket JSON", overWebSocket(g.dial("?timeUnit=MICROSECOND"), parsed)},
		{"WebSocket SBE", overWebSocket(g.dial(sbeSession), func(t *testing.T, msg string) any { return decodeSBE(t, []byte(msg)) })},
	}
}

// overWebSocket asks on the connection of c.
func overWebSocket(c *client, decode func(t *testing.T, msg string) any) func(*testing.T, string, map[string]string) any {
	return func(t *testing.T, path string, params map[string]string) any {
		t.Helper()
		method, renamed := map[string]string{
			"trades": "trades.recent", "historicalTrades": "trades.historical", "aggTrades": "trades.aggregate", "ticker/bookTicker": "ticker.book",
		}[path]
		if !renamed {
			method = strings.ReplaceAll(path, "/", ".")
		}
		typed := map[string]any{} // numbers, booleans and lists are not strings here
		for name, value := range params {
			typed[name] = value
			if json.Valid([]byte(value)) {
				typed[name] = json.RawMessage(value)
			}
		}
		msg, err := json.Marshal(map[string]any{"id": "same", "method": method, "params": typed})
		if err != nil {
			t.Fatal(err)
		}
		c := &client{t, c.conn}
		c.send(string(msg))
		_, answer, err := c.next()
		if err != nil {
			t.Fatal(err)
		}
		reply, _ := decode(t, string(answer)).(map[string]any)
		if reply["id"] != "same" || reply["status"] != 200.0 {
			t.Fatalf("%s: got %v", msg, reply)
		}
		return reply["result"]
	}
}

func urlOf(path string, params map[string]string) string {
	q := url.Values{}
	for name, value := range params {
		q.Set(name, value)
	}
	return Prefix + path + "?" + q.Encode()
}

// decoded reads the body in the form that the Content-Type names.
func decoded(t *testing.T, w *httptest.ResponseRecorder) (v any) {
	t.Helper()
	switch typ := w.Header().Get("Content-Type"); typ {
	case "application/sbe":
		return decodeSBE(t, w.Body.Bytes())
	case "application/json;charset=UTF-8":
		return parsed(t, w.Body.String())
	default:
		t.Fatalf("the Content-Type is %q", typ)
		return nil
	}
}

func parsed(t *testing.T, body string) (v any) {
	t.Helper()
	if err := json.Unmarshal([]byte(body), &v); err != nil {
		t.Fatalf("%v in %s", err, body)
	}
	return v
}

type args = map[string]string

const bothSymbols = `["ETHUSDT","BTCUSDT"]`

type request struct {
	path     string
	params   args
	template uint16 // the ID of the SBE message
}

// requests has every path.
var requests = []request{
	{"ping", nil, 101},
	{"time", nil, 102},

	{"exchangeInfo", nil, 103},
	{"exchangeInfo", args{"symbol": "ETHUSDT"}, 103},
	{"exchangeInfo", args{"symbols": bothSymbols}, 103},
	{"exchangeInfo", args{"showPermissionSets": "false"}, 103},
	{"exchangeInfo", args{"permissions": "MARGIN"}, 103},

	{"depth", args{"symbol": "BTCUSDT"}, 200},
	{"depth", args{"symbol": "BTCUSDT", "limit": "1"}, 200},
	{"depth", args{"symbol": "ETHUSDT"}, 200},
	{"trades", args{"symbol": "BTCUSDT"}, 201},
	{"trades", args{"symbol": "ETHUSDT"}, 201},
	{"historicalTrades", args{"symbol": "BTCUSDT", "fromId": "2"}, 201},
	{"historicalTrades", args{"symbol": "ETHUSDT"}, 201},
	{"aggTrades", args{"symbol": "BTCUSDT"}, 202},
	{"aggTrades", args{"symbol": "ETHUSDT"}, 202},
	{"klines", args{"symbol": "BTCUSDT", "interval": "1m"}, 203},
	{"klines", args{"symbol": "BTCUSDT", "interval": "1d", "timeZone": "8"}, 203},
	{"klines", args{"symbol": "ETHUSDT", "interval": "1m"}, 203},
	{"uiKlines", args{"symbol": "BTCUSDT", "interval": "1h"}, 203},
	{"uiKlines", args{"symbol": "ETHUSDT", "interval": "1h"}, 203},
	{"avgPrice", args{"symbol": "BTCUSDT"}, 204},
	{"avgPrice", args{"symbol": "ETHUSDT"}, 204},

	{"ticker/24hr", args{"symbol": "BTCUSDT"}, 205},
	{"ticker/24hr", args{"symbol": "ETHUSDT", "type": "FULL"}, 205},
	{"ticker/24hr", nil, 206},
	{"ticker/24hr", args{"symbols": bothSymbols, "type": "FULL"}, 206},
	{"ticker/24hr", args{"symbolStatus": "HALT"}, 206},
	{"ticker/24hr", args{"symbol": "BTCUSDT", "type": "MINI"}, 207},
	{"ticker/24hr", args{"symbol": "ETHUSDT", "type": "MINI"}, 207},
	{"ticker/24hr", args{"type": "MINI"}, 208},
	{"ticker/24hr", args{"symbols": `["BTCUSDT"]`, "type": "MINI"}, 208},
	{"ticker/24hr", args{"symbolStatus": "HALT", "type": "MINI"}, 208},

	{"ticker/price", args{"symbol": "BTCUSDT"}, 209},
	{"ticker/price", args{"symbol": "ETHUSDT"}, 209},
	{"ticker/price", nil, 210},
	{"ticker/price", args{"symbols": `["ETHUSDT"]`}, 210},
	{"ticker/price", args{"symbolStatus": "BREAK"}, 210},
	{"ticker/bookTicker", args{"symbol": "BTCUSDT"}, 211},
	{"ticker/bookTicker", args{"symbol": "ETHUSDT"}, 211},
	{"ticker/bookTicker", nil, 212},
	{"ticker/bookTicker", args{"symbols": bothSymbols}, 212},
	{"ticker/bookTicker", args{"symbolStatus": "BREAK"}, 212},

	{"ticker/tradingDay", args{"symbol": "BTCUSDT"}, 213},
	{"ticker/tradingDay", args{"symbol": "ETHUSDT", "type": "FULL"}, 213},
	{"ticker/tradingDay", args{"symbols": bothSymbols}, 214},
	{"ticker/tradingDay", args{"symbols": bothSymbols, "symbolStatus": "HALT"}, 214},
	{"ticker/tradingDay", args{"symbol": "BTCUSDT", "type": "MINI", "timeZone": "8"}, 215},
	{"ticker/tradingDay", args{"symbol": "ETHUSDT", "type": "MINI"}, 215},
	{"ticker/tradingDay", args{"symbols": bothSymbols, "type": "MINI"}, 216},
	{"ticker/tradingDay", args{"symbols": bothSymbols, "type": "MINI", "symbolStatus": "HALT"}, 216},
	{"ticker", args{"symbol": "BTCUSDT"}, 213},
	{"ticker", args{"symbol": "BTCUSDT", "windowSize": "1m"}, 213},
	{"ticker", args{"symbol": "ETHUSDT", "type": "FULL"}, 213},
	{"ticker", args{"symbols": bothSymbols, "windowSize": "3m"}, 214},
	{"ticker", args{"symbols": bothSymbols, "symbolStatus": "HALT"}, 214},
	{"ticker", args{"symbol": "BTCUSDT", "type": "MINI"}, 215},
	{"ticker", args{"symbol": "ETHUSDT", "type": "MINI"}, 215},
	{"ticker", args{"symbols": bothSymbols, "type": "MINI"}, 216},
	{"ticker", args{"symbols": bothSymbols, "type": "MINI", "symbolStatus": "HALT"}, 216},
}

// onlyJSON names what the messages of the schema have no field for. * stands for
// every item of a list, and a number for a position in it.
var onlyJSON = map[string][]string{
	"exchangeInfo": {
		"timezone", "serverTime", "symbols.*.quotePrecision", "symbols.*.opoAllowed", "symbols.*.permissions",
		"symbols.*.marketQuoteNotionalLimitAllowed", "symbols.*.limitQuoteNotionalLimitAllowed",
	},
	"klines":   {"*.11"},
	"uiKlines": {"*.11"},
}

// without returns v without the value at path.
func without(v any, path string) any {
	name, rest, inner := strings.Cut(path, ".")
	switch v := v.(type) {
	case map[string]any:
		if inner {
			v[name] = without(v[name], rest)
		} else {
			delete(v, name)
		}
	case []any:
		if name == "*" {
			for i := range v {
				v[i] = without(v[i], rest)
			}
		} else if i, _ := strconv.Atoi(name); i < len(v) {
			return slices.Delete(v, i, i+1)
		}
	}
	return v
}

func TestSameValues(t *testing.T) {
	// After a day without a trade, the previous close is the only price of the
	// statistics.
	quietDay := append(slices.Clone(midnight), `{"seq":12,"ts":1798243500000000000,"type":"heartbeat"}`)
	// A price × quantity has 16 decimals, of which the API shows 8.
	small := slices.Clone(midnight)
	small[0] = strings.ReplaceAll(small[0], `"px_dec":2,"qty_dec":5`, `"px_dec":8,"qty_dec":8`)
	for name, a := range map[string]*API{
		"midnight": newLogAPI(t, nil, midnight...), "a quiet day": newLogAPI(t, nil, quietDay...), "small": newLogAPI(t, nil, small...),
		"two symbols": newAPI(t, Options{WeightLimit: math.MaxInt32}, twoSymbols...),
	} {
		forms := forms(t, a)
		for _, r := range requests {
			t.Run(fmt.Sprintf("%s/%s %v", name, r.path, r.params), func(t *testing.T) {
				want := forms[0].ask(t, r.path, r.params)
				for _, path := range onlyJSON[r.path] {
					want = without(want, path)
				}
				for _, f := range forms[1:] {
					got := f.ask(t, r.path, r.params)
					for _, path := range onlyJSON[r.path] {
						got = without(got, path)
					}
					if r.path == "time" {
						sameClock(t, got, want)
					} else if !reflect.DeepEqual(got, want) {
						t.Errorf("%s\n got %v\nwant %v", f.name, got, want)
					}
				}
			})
		}
	}
	for path := range paths {
		if !slices.ContainsFunc(requests, func(r request) bool { return r.path == path }) {
			t.Errorf("no request asks for %s", path)
		}
	}
}

// REST wants the names of the symbols for these statistics, the WebSocket API
// does not.
func TestTickersOfAllSymbols(t *testing.T) {
	forms := forms(t, newLogAPI(t, nil, midnight...))
	for _, tt := range []struct {
		path    string
		params  args
		symbols int
	}{
		{"ticker/tradingDay", args{}, 2},
		{"ticker/tradingDay", args{"symbolStatus": "TRADING", "timeZone": "8"}, 2},
		{"ticker/tradingDay", args{"symbolStatus": "HALT"}, 0},
		{"ticker/tradingDay", args{"symbolStatus": "HALT", "type": "MINI"}, 0},
		{"ticker", args{"symbolStatus": "TRADING", "windowSize": "3m"}, 2},
		{"ticker", args{"symbolStatus": "TRADING", "type": "MINI"}, 2},
		{"ticker", args{"symbolStatus": "BREAK"}, 0},
	} {
		named := args{"symbols": bothSymbols}
		maps.Copy(named, tt.params)
		want := forms[0].ask(t, tt.path, named)
		if items, _ := want.([]any); len(items) != tt.symbols {
			t.Fatalf("%s %v: %v, want %d symbols", tt.path, named, want, tt.symbols)
		}
		for _, f := range forms[2:] {
			if got := f.ask(t, tt.path, tt.params); !reflect.DeepEqual(got, want) {
				t.Errorf("%s: %s %v\n got %v\nwant %v", f.name, tt.path, tt.params, got, want)
			}
		}
	}
}

// sameClock requires a time that is at most a minute after that of an earlier
// answer.
func sameClock(t *testing.T, got, earlier any) {
	t.Helper()
	g, e := got.(map[string]any), earlier.(map[string]any)
	now, _ := g["serverTime"].(float64)
	before, _ := e["serverTime"].(float64)
	if len(g) != 1 || before == 0 || now < before || now > before+float64(time.Minute/time.Microsecond) {
		t.Errorf("got %v after %v", got, earlier)
	}
}

// Messages that look the same have different IDs.
func TestTemplates(t *testing.T) {
	a := newLogAPI(t, nil, midnight...)
	for _, r := range requests {
		w := get(a, urlOf(r.path, r.params), "Accept", typeSBE, "X-MBX-SBE", "3:5")
		if b := w.Body.Bytes(); w.Code != http.StatusOK || binary.LittleEndian.Uint16(b[2:]) != r.template {
			t.Errorf("%s %v: %d %q, want message %d", r.path, r.params, w.Code, b, r.template)
		}
	}
}

func TestSBEHeaders(t *testing.T) {
	const onlySBE = "application/sbe"
	a := newAPI(t, Options{}, twoSymbols...)
	price, target := parsed(t, btcPrice), Prefix+"ticker/price?symbol=BTCUSDT"
	// check sends each value in a header of its own. code is 0 for the price.
	check := func(accept, schema []string, inSBE bool, code float64) {
		t.Helper()
		r := httptest.NewRequest(http.MethodGet, target, nil)
		r.Header = http.Header{"Accept": accept, "X-Mbx-Sbe": schema, "X-Mbx-Apikey": {"ignored"}}
		w := httptest.NewRecorder()
		a.ServeHTTP(w, r)
		got := decoded(t, w)
		if typ := w.Header().Get("Content-Type"); (typ == onlySBE) != inSBE {
			t.Errorf("Accept %q with X-MBX-SBE %q: Content-Type %s", accept, schema, typ)
		}
		if code == 0 {
			if w.Code != http.StatusOK || !reflect.DeepEqual(got, price) {
				t.Errorf("Accept %q with X-MBX-SBE %q: %d %v", accept, schema, w.Code, got)
			}
			return
		}
		body, _ := got.(map[string]any)
		if w.Code != http.StatusBadRequest || body["code"] != code || body["msg"] == "" || len(body) != 2 {
			t.Errorf("Accept %q with X-MBX-SBE %q: %d %v, want 400 with code %v", accept, schema, w.Code, got, code)
		}
	}

	for _, tt := range []struct {
		schema []string
		code   float64
	}{
		{nil, -1152},
		{[]string{""}, -1152},
		{[]string{"3"}, -1152},
		{[]string{"abc"}, -1152},
		{[]string{"3:5:1"}, -1152},
		{[]string{"-3:5"}, -1152},
		{[]string{"3:4"}, -1153},
		{[]string{"3:6"}, -1153},
		{[]string{"2:5"}, -1153},
		{[]string{"1:0"}, -1153},
	} {
		check([]string{onlySBE}, tt.schema, true, tt.code)
		check([]string{"application/sbe, application/json"}, tt.schema, false, 0)
		check([]string{"application/sbe", "application/json"}, tt.schema, false, 0)
		check([]string{"application/sbe, application/json;q=0"}, tt.schema, true, tt.code)
		check([]string{"application/json;q=0.001, application/sbe"}, tt.schema, false, 0)
		check([]string{"application/json, application/sbe;q=0"}, tt.schema, false, 0)
	}

	for _, tt := range []struct {
		accept []string
		inSBE  bool
	}{
		{nil, false},
		{[]string{"*/*"}, false},
		{[]string{"application/json"}, false},
		{[]string{onlySBE}, true},
		{[]string{"application/sbe, application/json"}, true},
		{[]string{"application/json, application/sbe"}, true},
		{[]string{"application/json", "application/sbe"}, true},
		{[]string{"APPLICATION/SBE"}, true},
		{[]string{"application/sbe;q=0.9"}, true},
		{[]string{"application/json;q=0.5, Application/Sbe; q=1.0"}, true},
		{[]string{"application/sbe;q=0.001"}, true},
		{[]string{"application/sbe, application/json;q=0"}, true},
		// A weight of 0 refuses the form.
		{[]string{"application/json, application/sbe;q=0"}, false},
		{[]string{"application/json", "application/sbe; Q=0.000"}, false},
		{[]string{"application/sbe;q=0"}, false},
		{[]string{"application/sbe;q=0, application/json;q=0"}, false},
	} {
		check(tt.accept, []string{"3:5"}, tt.inSBE, 0)
	}
}

// A wrong request gets the same error in both forms.
func TestErrorsInSBE(t *testing.T) {
	for _, tt := range []struct {
		target       string
		limit        int // of the weight
		status, code int
	}{
		{"depth?symbol=BNBUSDT", 0, http.StatusBadRequest, -1121},
		{"klines2", 0, http.StatusNotFound, -1020},
		{"trades?symbol=BTCUSDT", 1, http.StatusTooManyRequests, -1003},
	} {
		a := newAPI(t, Options{WeightLimit: tt.limit}, twoSymbols...)
		inJSON := get(a, Prefix+tt.target)
		checkError(t, tt.target, inJSON, tt.status, tt.code)
		w := get(a, Prefix+tt.target, "Accept", typeSBE, "X-MBX-SBE", "3:5")
		if got, want := decoded(t, w), decoded(t, inJSON); w.Code != tt.status || !reflect.DeepEqual(got, want) {
			t.Errorf("%s: %d %v, want %d %v", tt.target, w.Code, got, tt.status, want)
		}
		if typ := w.Header().Get("Content-Type"); typ != "application/sbe" {
			t.Errorf("%s: Content-Type %s", tt.target, typ)
		}
	}

	// Only the WebSocket API has errors with times.
	e := &Error{Code: codeTooManyRequests, Msg: "wait", Now: second, RetryAt: second + 1500}
	body, err := e.AppendSBE(nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := decodeSBE(t, body), parsed(t, string(e.AppendJSON(nil, true))); !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

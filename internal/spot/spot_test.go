package spot

import (
	"bufio"
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/budget"
	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/feed/feedtest"
	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/stats"
)

func TestMain(m *testing.M) {
	slog.SetDefault(slog.New(slog.DiscardHandler))
	os.Exit(m.Run())
}

func apply(t *testing.T, s *market.State, lines ...string) {
	t.Helper()
	for _, line := range lines {
		ev, err := feed.Parse([]byte(line))
		if err != nil {
			t.Fatalf("%v: %s", err, line)
		}
		s.Apply(ev)
	}
}

// twoSymbols is an engine with two trades of BTCUSDT and none of ETHUSDT, which
// has no asks either.
var twoSymbols = []string{
	`{"seq":1,"ts":1798074011000000000,"type":"hello","snapshot":true,"run":"a","id_base":0,"last_id":0,"instruments":[` +
		`{"sym":"BTC-USD","base":"BTC","quote":"USDT","px_dec":2,"qty_dec":5,"min_px":1,"px_step":1,"min_qty":10,"qty_step":10},` +
		`{"sym":"ETH-USD","base":"ETH","quote":"USDT","px_dec":2,"qty_dec":4,"min_px":1,"px_step":1,"min_qty":10,"qty_step":10}]}`,
	`{"seq":1,"ts":1798074011000000000,"type":"book","snapshot":true,"sym":"BTC-USD","u":1798074011526007,"tid":0,"aid":0,"bids":[[6500000,120],[6499950,30]],"asks":[[6500100,50],[6500200,10],[6510000,7]]}`,
	`{"seq":1,"ts":1798074011000000000,"type":"book","snapshot":true,"sym":"ETH-USD","u":9,"tid":0,"aid":0,"bids":[[350000,40]],"asks":[]}`,
	`{"seq":2,"ts":1798074012000000000,"type":"heartbeat"}`,
	`{"seq":3,"ts":1798074012345678901,"type":"trade","sym":"BTC-USD","px":6500100,"qty":20,"aggressor":"buy","tid":1,"aid":1}`,
	`{"seq":4,"ts":1798074012345999999,"type":"trade","sym":"BTC-USD","px":6500200,"qty":10,"aggressor":"sell","tid":2,"aid":2}`,
	`{"seq":5,"ts":1798074012346000000,"type":"level","sym":"BTC-USD","u":1798074011526008,"bids":[],"asks":[[6500100,30],[6500200,0]]}`,
}

func newAPI(t *testing.T, o Options, lines ...string) *API {
	t.Helper()
	values, s := stats.New(nil, market.Config{Source: market.SourceAny}, nil)
	apply(t, s, lines...)
	return New(s, values, o)
}

// get sends a request. header alternates names and values.
func get(h http.Handler, target string, header ...string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodGet, target, nil)
	for i := 0; i < len(header); i += 2 {
		r.Header.Set(header[i], header[i+1])
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

const (
	btcInfo = `{"symbol":"BTCUSDT","status":"TRADING","baseAsset":"BTC","baseAssetPrecision":8,"quoteAsset":"USDT","quotePrecision":8,"quoteAssetPrecision":8,` + ordersInfo +
		`"filters":[{"filterType":"PRICE_FILTER","minPrice":"0.01000000","maxPrice":"0.00000000","tickSize":"0.01000000"},` +
		`{"filterType":"LOT_SIZE","minQty":"0.00010000","maxQty":"92233720368.54770000","stepSize":"0.00010000"},` +
		`{"filterType":"NOTIONAL","minNotional":"0.00000100","applyMinToMarket":false,"maxNotional":"92233720368.54775807","applyMaxToMarket":false,"avgPriceMins":0}],` +
		`"permissions":[],"permissionSets":[["SPOT"]],` + stpInfo
	ethInfo = `{"symbol":"ETHUSDT","status":"TRADING","baseAsset":"ETH","baseAssetPrecision":8,"quoteAsset":"USDT","quotePrecision":8,"quoteAssetPrecision":8,` + ordersInfo +
		`"filters":[{"filterType":"PRICE_FILTER","minPrice":"0.01000000","maxPrice":"0.00000000","tickSize":"0.01000000"},` +
		`{"filterType":"LOT_SIZE","minQty":"0.00100000","maxQty":"92233720368.54700000","stepSize":"0.00100000"},` +
		`{"filterType":"NOTIONAL","minNotional":"0.00001000","applyMinToMarket":false,"maxNotional":"92233720368.54775807","applyMaxToMarket":false,"avgPriceMins":0}],` +
		`"permissions":[],"permissionSets":[["SPOT"]],` + stpInfo
	ordersInfo = `"baseCommissionPrecision":8,"quoteCommissionPrecision":8,"orderTypes":["LIMIT","MARKET"],` +
		`"icebergAllowed":false,"ocoAllowed":false,"otoAllowed":false,"opoAllowed":false,"quoteOrderQtyMarketAllowed":false,` +
		`"allowTrailingStop":false,"cancelReplaceAllowed":false,"amendAllowed":false,"pegInstructionsAllowed":false,` +
		`"marketQuoteNotionalLimitAllowed":false,"limitQuoteNotionalLimitAllowed":false,"isSpotTradingAllowed":true,"isMarginTradingAllowed":false,`
	stpInfo = `"defaultSelfTradePreventionMode":"NONE","allowedSelfTradePreventionModes":["NONE"]}`

	btcPrice = `{"symbol":"BTCUSDT","price":"65002.00000000"}`
	ethPrice = `{"symbol":"ETHUSDT","price":"0.00000000"}`
	btcBest  = `{"symbol":"BTCUSDT","bidPrice":"65000.00000000","bidQty":"0.00120000","askPrice":"65001.00000000","askQty":"0.00030000"}`
	ethBest  = `{"symbol":"ETHUSDT","bidPrice":"3500.00000000","bidQty":"0.00400000","askPrice":"0.00000000","askQty":"0.00000000"}`

	tradeOne = `{"id":1,"price":"65001.00000000","qty":"0.00020000","quoteQty":"13.00020000","time":1798074012345,"isBuyerMaker":false,"isBestMatch":true}`
	tradeTwo = `{"id":2,"price":"65002.00000000","qty":"0.00010000","quoteQty":"6.50020000","time":1798074012345,"isBuyerMaker":true,"isBestMatch":true}`
)

func infoOf(symbols string) string {
	return `{"timezone":"UTC","serverTime":946684800000,"rateLimits":[{"rateLimitType":"REQUEST_WEIGHT","interval":"MINUTE","intervalNum":1,"limit":6000}],` +
		`"exchangeFilters":[],"symbols":[` + symbols + `]}`
}

// The clock of a synctest bubble begins at 2000-01-01, 946684800 in Unix time.
func TestAnswers(t *testing.T) {
	for _, tt := range []struct {
		target string
		weight string
		want   string
	}{
		{"ping", "1", `{}`},
		{"time", "1", `{"serverTime":946684800000}`},

		{"exchangeInfo", "20", infoOf(btcInfo + "," + ethInfo)},
		{"exchangeInfo?symbol=ETHUSDT", "20", infoOf(ethInfo)},
		{"exchangeInfo?symbols=%5B%22ETHUSDT%22,%22BTCUSDT%22%5D", "20", infoOf(btcInfo + "," + ethInfo)},
		{"exchangeInfo?permissions=SPOT&symbolStatus=TRADING", "20", infoOf(btcInfo + "," + ethInfo)},
		{`exchangeInfo?permissions=["MARGIN","SPOT"]`, "20", infoOf(btcInfo + "," + ethInfo)},
		{`exchangeInfo?permissions=["MARGIN","TRD_GRP_025"]`, "20", infoOf("")},
		{"exchangeInfo?symbolStatus=HALT", "20", infoOf("")},
		{"exchangeInfo?symbol=ETHUSDT&showPermissionSets=false", "20", infoOf(strings.Replace(ethInfo, `[["SPOT"]]`, `[]`, 1))},

		{"depth?symbol=BTCUSDT", "5", `{"lastUpdateId":1798074011526008,"bids":[["65000.00000000","0.00120000"],["64999.50000000","0.00030000"]],"asks":[["65001.00000000","0.00030000"],["65100.00000000","0.00007000"]]}`},
		{"depth?symbol=BTCUSDT&limit=1&symbolStatus=TRADING", "5", `{"lastUpdateId":1798074011526008,"bids":[["65000.00000000","0.00120000"]],"asks":[["65001.00000000","0.00030000"]]}`},
		{"depth?symbol=ETHUSDT", "5", `{"lastUpdateId":9,"bids":[["3500.00000000","0.00400000"]],"asks":[]}`},

		{"trades?symbol=BTCUSDT", "25", "[" + tradeOne + "," + tradeTwo + "]"},
		{"trades?symbol=BTCUSDT&limit=1", "25", "[" + tradeTwo + "]"},
		{"trades?symbol=BTCUSDT&limit=1001", "25", "[" + tradeOne + "," + tradeTwo + "]"},
		{"trades?symbol=ETHUSDT", "25", "[]"},

		{"ticker/price?symbol=BTCUSDT", "2", btcPrice},
		{"ticker/price", "4", "[" + btcPrice + "," + ethPrice + "]"},
		{`ticker/price?symbols=["ETHUSDT"]`, "4", "[" + ethPrice + "]"},
		{"ticker/price?symbolStatus=BREAK", "4", "[]"},
		{`ticker/price?symbols=["ETHUSDT"]&symbolStatus=BREAK`, "4", "[]"},

		{"ticker/bookTicker?symbol=ETHUSDT", "2", ethBest},
		{"ticker/bookTicker", "4", "[" + btcBest + "," + ethBest + "]"},
		{`ticker/bookTicker?symbols=["ETHUSDT","BTCUSDT"]&symbolStatus=TRADING`, "4", "[" + btcBest + "," + ethBest + "]"},
	} {
		t.Run(tt.target, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				a := newAPI(t, Options{WeightLimit: DefaultWeightLimit}, twoSymbols...)
				w := get(a, Prefix+tt.target, "X-MBX-APIKEY", "ignored")
				if w.Code != http.StatusOK || w.Body.String() != tt.want {
					t.Errorf("%d\n got %s\nwant %s", w.Code, w.Body, tt.want)
				}
				h := w.Header()
				if got := h.Get("X-MBX-USED-WEIGHT-1M"); got != tt.weight {
					t.Errorf("weight %s, want %s", got, tt.weight)
				}
				if h.Get("Content-Type") != "application/json;charset=UTF-8" || h.Get("Cache-Control") != "no-store" || h.Get("Retry-After") != "" {
					t.Errorf("headers %v", h)
				}
			})
		})
	}
}

func TestTimeUnit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newAPI(t, Options{}, twoSymbols...)
		for _, tt := range []struct{ unit, target, want string }{
			{"MICROSECOND", "time", `"serverTime":946684800000000}`},
			{"microsecond", "time", `"serverTime":946684800000000}`},
			{"MICROSECOND", "exchangeInfo", `"serverTime":946684800000000,`},
			{"MICROSECOND", "trades?symbol=BTCUSDT&limit=1", `"time":1798074012345999,`},
			{"MILLISECOND", "time", `"serverTime":946684800000}`},
			{"millisecond", "time", `"serverTime":946684800000}`},
			{"Microsecond", "time", `"code":-1194,`},
			{"NANOSECOND", "depth?symbol=BTCUSDT", `"code":-1194,`},
		} {
			if w := get(a, Prefix+tt.target, "X-MBX-TIME-UNIT", tt.unit); !strings.Contains(w.Body.String(), tt.want) {
				t.Errorf("%s in %s: %s", tt.target, tt.unit, w.Body)
			}
		}
	})
}

// checkError requires a body of exactly code and msg.
func checkError(t *testing.T, what string, w *httptest.ResponseRecorder, status, code int) {
	t.Helper()
	var body map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("%s: %v in %s", what, err, w.Body)
	}
	msg, _ := body["msg"].(string)
	if w.Code != status || body["code"] != float64(code) || msg == "" || len(body) != 2 {
		t.Errorf("%s: %d %s, want %d with code %d", what, w.Code, w.Body, status, code)
	}
	if h := w.Header(); h.Get("Content-Type") != "application/json;charset=UTF-8" || h.Get("X-MBX-USED-WEIGHT-1M") == "" {
		t.Errorf("%s: headers %v", what, h)
	}
}

func TestWrongRequests(t *testing.T) {
	a := newAPI(t, Options{}, twoSymbols...)
	for target, code := range map[string]int{
		"ping?symbol=BTCUSDT":  -1101,
		"time?x=":              -1101,
		"depth":                -1102,
		"depth?limit=5":        -1102,
		"trades":               -1102,
		"trades?limit=5":       -1102,
		"depth?symbol=":        -1105,
		"trades?symbol=":       -1105,
		"ticker/price?symbol=": -1105,
		"ticker/price?symbols": -1105,
		"exchangeInfo?permissions=&symbol=BTCUSDT": -1105,

		"historicalTrades":                          -1102,
		"aggTrades?fromId=1":                        -1102,
		"klines?interval=1m":                        -1102,
		"klines?symbol=BTCUSDT":                     -1102,
		"uiKlines?symbol=BTCUSDT&limit=1":           -1102,
		"avgPrice":                                  -1102,
		"ticker/tradingDay":                         -1102,
		"ticker/tradingDay?timeZone=8":              -1102,
		"ticker":                                    -1102,
		"ticker?windowSize=1h&symbolStatus=TRADING": -1102,
		"klines?symbol=BTCUSDT&interval=":           -1105,
		"aggTrades?symbol=BTCUSDT&startTime=":       -1105,
		"ticker/24hr?symbol=":                       -1105,
		"ticker?symbol=BTCUSDT&windowSize=":         -1105,

		"depth?symbol=BTCUSDT&fromId=1":                  -1104,
		"trades?symbol=BTCUSDT&symbolStatus=HALT":        -1104,
		"ticker/bookTicker?symbol=BTCUSDT&Symbol=1":      -1104,
		"exchangeInfo?limit=1":                           -1104,
		"historicalTrades?symbol=BTCUSDT&startTime=1":    -1104,
		"aggTrades?symbol=BTCUSDT&symbolStatus=TRADING":  -1104,
		"klines?symbol=BTCUSDT&interval=1m&fromId=1":     -1104,
		"avgPrice?symbols=%5B%22BTCUSDT%22%5D":           -1104,
		"ticker/24hr?symbol=BTCUSDT&windowSize=1h":       -1104,
		"ticker/24hr?symbol=BTCUSDT&timeZone=8":          -1104,
		"ticker/tradingDay?symbol=BTCUSDT&windowSize=1h": -1104,
		"ticker?symbol=BTCUSDT&timeZone=8":               -1104,
		"depth?symbol=BTCUSDT&symbol=BTCUSDT":            -1101,
		"trades?symbol=BTCUSDT&limit=1&limit=2":          -1101,
		"depth?symbol=BTCUSDT&limit=%zz":                 -1100,
		"depth?symbol=BTCUSDT;limit=5":                   -1100,

		"depth?symbol=btcusdt":                               -1100,
		"depth?symbol=BTC/USDT":                              -1100,
		"trades?symbol=BTC%20USDT":                           -1100,
		"ticker/price?symbol=" + strings.Repeat("A", 51):     -1100,
		"depth?symbol=BTC-USD":                               -1121,
		"depth?symbol=BNBUSDT":                               -1121,
		"trades?symbol=BNBUSDT":                              -1121,
		"exchangeInfo?symbol=BNBUSDT":                        -1121,
		`ticker/price?symbols=["BTCUSDT","BNBUSDT"]`:         -1121,
		`ticker/price?symbols=["BTCUSDT","BTCUSDT"]`:         -1151,
		`ticker/bookTicker?symbols=["BTCUSDT","btcusdt"]`:    -1100,
		`ticker/bookTicker?symbols=["BTCUSDT",null]`:         -1100,
		"ticker/bookTicker?symbols=BTCUSDT":                  -1100,
		"ticker/bookTicker?symbols=BTCUSDT,ETHUSDT":          -1100,
		"ticker/bookTicker?symbols=null":                     -1100,
		`ticker/bookTicker?symbols=["BTCUSDT"`:               -1100,
		`exchangeInfo?symbols=[1]`:                           -1100,
		"ticker/price?symbols=[]":                            -1105,
		`ticker/price?symbol=BTCUSDT&symbols=["ETHUSDT"]`:    -1128,
		`exchangeInfo?symbol=BTCUSDT&symbols=["ETHUSDT"]`:    -1128,
		"exchangeInfo?symbol=BTCUSDT&permissions=SPOT":       -1128,
		`exchangeInfo?symbols=["BTCUSDT"]&permissions=SPOT`:  -1128,
		"exchangeInfo?symbol=BTCUSDT&symbolStatus=TRADING":   -1128,
		"exchangeInfo?permissions=spot":                      -1130,
		"exchangeInfo?permissions=TRD_GRP_001":               -1130,
		`exchangeInfo?permissions=["SPOT","TRD_GRP_026"]`:    -1130,
		`exchangeInfo?permissions=["SPOT"`:                   -1100,
		"exchangeInfo?showPermissionSets=yes":                -1130,
		"exchangeInfo?symbolStatus=OPEN":                     -1122,
		"depth?symbol=BTCUSDT&symbolStatus=trading":          -1122,
		"depth?symbol=BTCUSDT&symbolStatus=HALT":             -1220,
		"ticker/price?symbol=BTCUSDT&symbolStatus=HALT":      -1220,
		"ticker/bookTicker?symbol=BTCUSDT&symbolStatus=HALT": -1220,
		"depth?symbol=BNBUSDT&symbolStatus=HALT":             -1121,

		"depth?symbol=BTCUSDT&limit=0":           -1130,
		"trades?symbol=BTCUSDT&limit=0":          -1130,
		"depth?symbol=BTCUSDT&limit=-1":          -1100,
		"depth?symbol=BTCUSDT&limit=%2B5":        -1100,
		"depth?symbol=BTCUSDT&limit=5.0":         -1100,
		"trades?symbol=BTCUSDT&limit=five":       -1100,
		"trades?symbol=BTCUSDT&limit=2147483648": -1018,

		"klines?symbol=BNBUSDT&interval=1m":                  -1121,
		"avgPrice?symbol=BTC-USD":                            -1121,
		`ticker?symbols=["BTCUSDT","BNBUSDT"]`:               -1121,
		`ticker/tradingDay?symbols=["BTCUSDT","BTCUSDT"]`:    -1151,
		`ticker/24hr?symbol=BTCUSDT&symbols=["ETHUSDT"]`:     -1128,
		"ticker/24hr?symbol=BTCUSDT&symbolStatus=HALT":       -1220,
		"ticker/tradingDay?symbol=BTCUSDT&symbolStatus=HALT": -1220,
		"ticker?symbol=BTCUSDT&symbolStatus=HALT":            -1220,
		"ticker?symbol=BTCUSDT&symbolStatus=open":            -1122,

		"historicalTrades?symbol=BTCUSDT&fromId=-1":                  -1100,
		"historicalTrades?symbol=BTCUSDT&fromId=1e3":                 -1100,
		"historicalTrades?symbol=BTCUSDT&fromId=9223372036854775808": -1018,
		"historicalTrades?symbol=BTCUSDT&limit=0":                    -1130,
		"aggTrades?symbol=BTCUSDT&startTime=-1":                      -1100,
		"aggTrades?symbol=BTCUSDT&endTime=2026-12-25":                -1100,
		"aggTrades?symbol=BTCUSDT&endTime=9223372036854775808":       -1018,
		"aggTrades?symbol=BTCUSDT&fromId=1&startTime=1":              -1128,
		"aggTrades?symbol=BTCUSDT&fromId=0&endTime=1":                -1128,
		"klines?symbol=BTCUSDT&interval=1m&limit=0":                  -1130,

		"klines?symbol=BTCUSDT&interval=1W":                 -1120,
		"klines?symbol=BTCUSDT&interval=2m":                 -1120,
		"uiKlines?symbol=BTCUSDT&interval=60":               -1120,
		"klines?symbol=BTCUSDT&interval=1m&timeZone=UTC":    -1130,
		"klines?symbol=BTCUSDT&interval=1m&timeZone=14:01":  -1130,
		"klines?symbol=BTCUSDT&interval=1m&timeZone=-12:01": -1130,
		"klines?symbol=BTCUSDT&interval=1m&timeZone=+08:00": -1130, // a plus sign in a URL is a space
		"ticker/tradingDay?symbol=BTCUSDT&timeZone=15":      -1130,
		"ticker?symbol=BTCUSDT&windowSize=60m":              -1130,
		"ticker?symbol=BTCUSDT&windowSize=24h":              -1130,
		"ticker?symbol=BTCUSDT&windowSize=8d":               -1130,
		"ticker?symbol=BTCUSDT&windowSize=1d2h":             -1130,
		"ticker?symbol=BTCUSDT&windowSize=1w":               -1130,
		"ticker/24hr?type=mini":                             -1139,
		"ticker/tradingDay?symbol=BTCUSDT&type=ALL":         -1139,
		"ticker?symbol=BTCUSDT&type=1":                      -1139,
	} {
		checkError(t, target, get(a, Prefix+strings.ReplaceAll(target, `"`, "%22")), http.StatusBadRequest, code)
	}
	for _, path := range []string{"", "klines2", "depth/", "order", "account", "ticker/", "ticker/7d", "historicalBlockTrades?symbol=BTCUSDT"} {
		checkError(t, path, get(a, Prefix+path), http.StatusNotFound, -1020)
	}
	w := httptest.NewRecorder()
	a.ServeHTTP(w, httptest.NewRequest(http.MethodPost, Prefix+"depth?symbol=BTCUSDT", nil))
	checkError(t, "POST depth", w, http.StatusMethodNotAllowed, -1020)
	if w.Header().Get("Allow") != "GET, HEAD" {
		t.Errorf("Allow is %q", w.Header().Get("Allow"))
	}
}

// The limit selects the best levels, and a higher one than 7500 counts as 7500.
func TestDepthLimit(t *testing.T) {
	var bids, asks []string
	for i := range 8000 {
		bids = append(bids, fmt.Sprintf("[%d,10]", 100_000-i))
		asks = append(asks, fmt.Sprintf("[%d,20]", 100_001+i))
	}
	lines := slices.Clone(twoSymbols[:4])
	lines[1] = `{"seq":1,"ts":1798074011000000000,"type":"book","snapshot":true,"sym":"BTC-USD","u":5,"tid":0,"aid":0,"bids":[` +
		strings.Join(bids, ",") + `],"asks":[` + strings.Join(asks, ",") + `]}`
	for _, tt := range []struct {
		query  string
		levels int
		weight string
	}{
		{"", 100, "5"},
		{"&limit=1", 1, "5"},
		{"&limit=100", 100, "5"},
		{"&limit=101", 101, "25"},
		{"&limit=500", 500, "25"},
		{"&limit=501", 501, "50"},
		{"&limit=1000", 1000, "50"},
		{"&limit=1001", 1001, "250"},
		{"&limit=5000", 5000, "250"},
		{"&limit=5001", 5001, "500"},
		{"&limit=7500", 7500, "500"},
		{"&limit=7501", 7500, "500"},
	} {
		w := get(newAPI(t, Options{}, lines...), Prefix+"depth?symbol=BTCUSDT"+tt.query)
		var d struct{ Bids, Asks [][2]string }
		if err := json.Unmarshal(w.Body.Bytes(), &d); err != nil {
			t.Fatal(err)
		}
		if len(d.Bids) != tt.levels || len(d.Asks) != tt.levels || w.Header().Get("X-MBX-USED-WEIGHT-1M") != tt.weight {
			t.Errorf("%q: %d bids, %d asks, weight %s", tt.query, len(d.Bids), len(d.Asks), w.Header().Get("X-MBX-USED-WEIGHT-1M"))
		}
		if d.Bids[0] != [2]string{"1000.00000000", "0.00010000"} || d.Asks[0] != [2]string{"1000.01000000", "0.00020000"} {
			t.Errorf("%q: the best levels are %v and %v", tt.query, d.Bids[0], d.Asks[0])
		}
	}
}

// After every action of an engine, a snapshot has exactly its book.
func TestDepthIsTheBookOfTheEngine(t *testing.T) {
	e := feedtest.New(1, 1_798_074_011_526_000, "BTC-USD", "ETH-USD")
	a := newAPI(t, Options{}, e.Snapshot()...)
	e.Now += int64(time.Second)
	side := func(levels map[int64]int64, order func(a, b int64) int) string {
		out := []string{}
		for _, px := range slices.SortedFunc(func(yield func(int64) bool) {
			for px := range levels {
				if !yield(px) {
					return
				}
			}
		}, order) {
			out = append(out, fmt.Sprintf(`["%d.%02d000000","%d.%03d00000"]`, px/100, px%100, levels[px]/1000, levels[px]%1000))
		}
		return "[" + strings.Join(out, ",") + "]"
	}
	for range 2000 {
		apply(t, a.market, e.Step()...)
		for sym, name := range map[string]string{"BTC-USD": "BTCUSDT", "ETH-USD": "ETHUSDT"} {
			b := e.Books[sym]
			want := fmt.Sprintf(`{"lastUpdateId":%d,"bids":%s,"asks":%s}`, b.U,
				side(b.Bids, func(a, b int64) int { return cmp.Compare(b, a) }), side(b.Asks, cmp.Compare[int64]))
			if w := get(a, Prefix+"depth?symbol="+name+"&limit=5000"); w.Body.String() != want {
				t.Fatalf("%s\n got %s\nwant %s", name, w.Body, want)
			}
		}
	}
}

// The weight counts per client and minute of the clock. A refused request adds
// nothing, a wrong one does.
func TestRequestWeight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newAPI(t, Options{WeightLimit: 30, TrustedProxies: []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24")}}, twoSymbols...)
		check := func(what, target, client string, status int, used, retry string) {
			t.Helper()
			w := get(a, Prefix+target, "X-Forwarded-For", client) // httptest sends from 192.0.2.1
			if h := w.Header(); w.Code != status || h.Get("X-MBX-USED-WEIGHT-1M") != used || h.Get("Retry-After") != retry {
				t.Errorf("%s: %d, used %q, retry after %q; want %d, %q, %q", what, w.Code, h.Get("X-MBX-USED-WEIGHT-1M"), h.Get("Retry-After"), status, used, retry)
			}
			if status == http.StatusTooManyRequests {
				checkError(t, what, w, status, -1003)
			}
		}
		time.Sleep(12500 * time.Millisecond)
		check("first", "trades?symbol=BTCUSDT", "203.0.113.1", 200, "25", "")
		check("wrong limit", "depth?symbol=BTCUSDT&limit=x", "203.0.113.1", 400, "30", "")
		check("over the limit", "ping", "203.0.113.1", 429, "30", "48")
		check("wrong and over the limit", "depth", "203.0.113.1", 429, "30", "48")
		check("another client", "exchangeInfo", "203.0.113.2", 200, "20", "")
		check("too heavy for the rest", "trades?symbol=BTCUSDT", "203.0.113.2", 429, "20", "48")
		check("light enough for the rest", "ping", "203.0.113.2", 200, "21", "")
		time.Sleep(47400 * time.Millisecond)
		check("the last moment of the minute", "ping", "203.0.113.1", 429, "30", "1")
		time.Sleep(100 * time.Millisecond)
		check("the next minute", "ping", "203.0.113.1", 200, "1", "")
	})
}

// Without a proven state there is no answer at all, and no reason that names
// parts of the deployment.
func TestUnavailable(t *testing.T) {
	stopped := newAPI(t, Options{}, twoSymbols...)
	stopped.market.Disconnected()
	for what, a := range map[string]*API{"before the first event": newAPI(t, Options{}), "after a disconnect": stopped} {
		for path := range paths {
			target := path
			switch path {
			case "klines", "uiKlines":
				target += "?symbol=BTCUSDT&interval=1m"
			case "depth", "trades", "historicalTrades", "aggTrades", "avgPrice", "ticker", "ticker/tradingDay":
				target += "?symbol=BTCUSDT"
			}
			checkError(t, what+": "+path, get(a, Prefix+target), http.StatusServiceUnavailable, -1001)
		}
	}
}

// Trades from before the start of the gateway are missing, so a list that would
// need them is refused. The rest is not affected.
func TestMissingTrades(t *testing.T) {
	lines := slices.Clone(twoSymbols)
	for i := range lines { // the engine has traded before
		lines[i] = strings.NewReplacer(`"tid":0`, `"tid":100`, `"tid":1,`, `"tid":101,`, `"tid":2,`, `"tid":102,`).Replace(lines[i])
	}
	a := newAPI(t, Options{}, lines...)
	for target, status := range map[string]int{
		"trades?symbol=BTCUSDT&limit=2":   200,
		"trades?symbol=BTCUSDT&limit=3":   503,
		"trades?symbol=BTCUSDT":           503,
		"trades?symbol=ETHUSDT&limit=1":   503,
		"ticker/price?symbol=BTCUSDT":     200,
		"ticker/price?symbol=ETHUSDT":     503,
		"ticker/price":                    503,
		"ticker/bookTicker":               200,
		"depth?symbol=ETHUSDT":            200,
		"exchangeInfo?symbolStatus=BREAK": 200,
	} {
		w := get(a, Prefix+target)
		if status == http.StatusServiceUnavailable {
			checkError(t, target, w, status, -1001)
		} else if w.Code != status {
			t.Errorf("%s: %d %s", target, w.Code, w.Body)
		}
	}
}

// Replies count against the memory until they are written.
func TestReplyMemory(t *testing.T) {
	memory := budget.New(100)
	a := newAPI(t, Options{Memory: memory}, twoSymbols...)
	for range 100 {
		if w := get(a, Prefix+"ticker/price?symbol=BTCUSDT"); w.Code != http.StatusOK {
			t.Fatalf("a reply of %d bytes: %d %s", len(btcPrice), w.Code, w.Body)
		}
	}
	checkError(t, "a reply above the limit", get(a, Prefix+"exchangeInfo"), http.StatusServiceUnavailable, -1001)
	if used := memory.Used(); used != 0 {
		t.Fatalf("%d bytes are still taken", used)
	}
}

// pipes is a listener for net.Pipe, whose deadlines follow the clock of a
// synctest bubble. A write waits until the other side reads.
type pipes chan net.Conn

func (p pipes) Accept() (net.Conn, error) {
	if c, ok := <-p; ok {
		return c, nil
	}
	return nil, net.ErrClosed
}
func (p pipes) Close() error   { return nil }
func (p pipes) Addr() net.Addr { return &net.TCPAddr{} }

// A client can take the memory of a reply for a limited time only, and the
// limit is not left on a connection that goes on.
func TestClientsThatStopHalfway(t *testing.T) {
	const request = "GET /api/v3/ticker/price?symbol=BTCUSDT HTTP/1.1\r\nHost: x\r\n"
	for _, tt := range []struct{ what, request string }{
		{"reads nothing", request + "\r\n"},
		{"announces a body and does not send it", request + "Content-Length: 1\r\n\r\n"},
		{"never ends its chunked body", request + "Transfer-Encoding: chunked\r\n\r\n"},
	} {
		t.Run(tt.what, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				memory := budget.New(1000)
				listener := make(pipes)
				server := &http.Server{Handler: newAPI(t, Options{Memory: memory}, twoSymbols...)}
				go func() { _ = server.Serve(listener) }()
				defer func() { close(listener); server.Close() }()
				client, conn := net.Pipe()
				defer client.Close()
				listener <- conn
				if _, err := client.Write([]byte(tt.request)); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				if memory.Used() != int64(len(btcPrice)) {
					t.Fatalf("%d bytes are taken while the client waits, want %d", memory.Used(), len(btcPrice))
				}
				time.Sleep(replyTimeout + time.Second)
				if memory.Used() != 0 {
					t.Fatalf("%d bytes are still taken", memory.Used())
				}

				client, conn = net.Pipe()
				defer client.Close()
				listener <- conn
				replies := bufio.NewReader(client)
				for range 2 {
					if _, err := client.Write([]byte(request + "\r\n")); err != nil {
						t.Fatal(err)
					}
					res, err := http.ReadResponse(replies, nil)
					if err != nil {
						t.Fatal(err)
					}
					if body, err := io.ReadAll(res.Body); err != nil || string(body) != btcPrice {
						t.Fatalf("%s, %v", body, err)
					}
					time.Sleep(3 * replyTimeout)
				}
			})
		})
	}
}

package spot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/stats"
)

// newLogAPI returns an API that has read lines as a Kafka log. It has started
// from the checkpoint after the first line, which says that there was no trade
// before. h has the trades that do not fit in memory.
func newLogAPI(t *testing.T, h stats.History, lines ...string) *API {
	t.Helper()
	values, s := stats.New(nil, market.Config{Source: market.SourceAny, Kafka: true}, h)
	prev := map[string]int64{}
	for i, line := range lines {
		ev, err := feed.Parse([]byte(line))
		if err != nil {
			t.Fatalf("%v: %s", err, line)
		}
		ev.Epoch, ev.LogSource = "1", "log"
		if ev.Type == feed.TypeTrade {
			ev.Prev, prev[ev.Sym] = prev[ev.Sym], ev.TradeID
		}
		if i > 0 {
			s.Apply(ev)
			continue
		}
		log := kafkalog.NewState()
		log.Apply(ev, 0)
		if err := s.Restore(log.Checkpoint()); err != nil {
			t.Fatal(err)
		}
	}
	return New(s, values, Options{})
}

const logHello = `{"seq":1,"ts":1798156680000000000,"type":"hello","symbols":["BTC-USD","ETH-USD"],"run":"a","id_base":0,"last_id":0,"source":"log","unused":true,"instruments":[` +
	`{"sym":"BTC-USD","base":"BTC","quote":"USDT","px_dec":2,"qty_dec":5,"min_px":1,"px_step":1,"min_qty":10,"qty_step":10},` +
	`{"sym":"ETH-USD","base":"ETH","quote":"USDT","px_dec":2,"qty_dec":4,"min_px":1,"px_step":1,"min_qty":10,"qty_step":10}]}`

// midnight has five trades of BTCUSDT in four orders around 2026-12-25 00:00
// UTC, which is 1798156800 in Unix time. It ends at 00:04:20.5. ETHUSDT has
// never traded.
var midnight = []string{
	logHello,
	`{"seq":2,"ts":1798156710100000000,"type":"trade","sym":"BTC-USD","px":6500000,"qty":100,"aggressor":"buy","tid":1,"aid":1}`,
	`{"seq":3,"ts":1798156710100000000,"type":"level","sym":"BTC-USD","u":1,"bids":[[6490000,500]],"asks":[[6510000,400]]}`,
	`{"seq":4,"ts":1798156799999999999,"type":"trade","sym":"BTC-USD","px":6490000,"qty":200,"aggressor":"sell","tid":2,"aid":2}`,
	`{"seq":5,"ts":1798156799999999999,"type":"trade","sym":"BTC-USD","px":6490000,"qty":300,"aggressor":"sell","tid":3,"aid":2}`,
	`{"seq":6,"ts":1798156799999999999,"type":"level","sym":"BTC-USD","u":2,"bids":[[6490000,0],[6480000,70]],"asks":[]}`,
	`{"seq":7,"ts":1798156800000000000,"type":"trade","sym":"BTC-USD","px":6510000,"qty":100,"aggressor":"buy","tid":4,"aid":3}`,
	`{"seq":8,"ts":1798156800000000000,"type":"level","sym":"BTC-USD","u":3,"bids":[],"asks":[[6510000,300]]}`,
	`{"seq":9,"ts":1798156930250400000,"type":"trade","sym":"BTC-USD","px":6480000,"qty":50,"aggressor":"sell","tid":5,"aid":4}`,
	`{"seq":10,"ts":1798156930250400000,"type":"level","sym":"BTC-USD","u":4,"bids":[[6480000,20]],"asks":[]}`,
	`{"seq":11,"ts":1798157060500000000,"type":"heartbeat"}`,
}

func join(items ...string) string { return "[" + strings.Join(items, ",") + "]" }

// The values are calculated by hand.
func TestHistoryAndStatistics(t *testing.T) {
	const (
		trade1 = `{"id":1,"price":"65000.00000000","qty":"0.00100000","quoteQty":"65.00000000","time":1798156710100,"isBuyerMaker":false,"isBestMatch":true}`
		trade2 = `{"id":2,"price":"64900.00000000","qty":"0.00200000","quoteQty":"129.80000000","time":1798156799999,"isBuyerMaker":true,"isBestMatch":true}`
		trade3 = `{"id":3,"price":"64900.00000000","qty":"0.00300000","quoteQty":"194.70000000","time":1798156799999,"isBuyerMaker":true,"isBestMatch":true}`
		trade4 = `{"id":4,"price":"65100.00000000","qty":"0.00100000","quoteQty":"65.10000000","time":1798156800000,"isBuyerMaker":false,"isBestMatch":true}`
		trade5 = `{"id":5,"price":"64800.00000000","qty":"0.00050000","quoteQty":"32.40000000","time":1798156930250,"isBuyerMaker":true,"isBestMatch":true}`

		agg1 = `{"a":1,"p":"65000.00000000","q":"0.00100000","f":1,"l":1,"T":1798156710100,"m":false,"M":true}`
		agg2 = `{"a":2,"p":"64900.00000000","q":"0.00500000","f":2,"l":3,"T":1798156799999,"m":true,"M":true}`
		agg3 = `{"a":3,"p":"65100.00000000","q":"0.00100000","f":4,"l":4,"T":1798156800000,"m":false,"M":true}`
		agg4 = `{"a":4,"p":"64800.00000000","q":"0.00050000","f":5,"l":5,"T":1798156930250,"m":true,"M":true}`

		bar2358 = `[1798156680000,"65000.00000000","65000.00000000","65000.00000000","65000.00000000","0.00100000",1798156739999,"65.00000000",1,"0.00100000","65.00000000","0"]`
		bar2359 = `[1798156740000,"64900.00000000","64900.00000000","64900.00000000","64900.00000000","0.00500000",1798156799999,"324.50000000",2,"0.00000000","0.00000000","0"]`
		bar0000 = `[1798156800000,"65100.00000000","65100.00000000","65100.00000000","65100.00000000","0.00100000",1798156859999,"65.10000000",1,"0.00100000","65.10000000","0"]`
		bar0001 = `[1798156860000,"65100.00000000","65100.00000000","65100.00000000","65100.00000000","0.00000000",1798156919999,"0.00000000",0,"0.00000000","0.00000000","0"]`
		bar0002 = `[1798156920000,"64800.00000000","64800.00000000","64800.00000000","64800.00000000","0.00050000",1798156979999,"32.40000000",1,"0.00000000","0.00000000","0"]`
		bar0003 = `[1798156980000,"64800.00000000","64800.00000000","64800.00000000","64800.00000000","0.00000000",1798157039999,"0.00000000",0,"0.00000000","0.00000000","0"]`
		bar0004 = `[1798157040000,"64800.00000000","64800.00000000","64800.00000000","64800.00000000","0.00000000",1798157099999,"0.00000000",0,"0.00000000","0.00000000","0"]`

		december24 = `[1798070400000,"65000.00000000","65000.00000000","64900.00000000","64900.00000000","0.00600000",1798156799999,"389.50000000",3,"0.00100000","65.00000000","0"]`
		december25 = `[1798156800000,"65100.00000000","65100.00000000","64800.00000000","64800.00000000","0.00150000",1798243199999,"97.50000000",2,"0.00100000","65.10000000","0"]`
		dayInUTC8  = `[1798128000000,"65000.00000000","65100.00000000","64800.00000000","64800.00000000","0.00750000",1798214399999,"487.00000000",5,"0.00200000","130.10000000","0"]`

		btcDay = `{"symbol":"BTCUSDT","priceChange":"-200.00000000","priceChangePercent":"-0.308","weightedAvgPrice":"64933.33333333",` +
			`"prevClosePrice":"0.00000000","lastPrice":"64800.00000000","lastQty":"0.00050000",` +
			`"bidPrice":"64800.00000000","bidQty":"0.00020000","askPrice":"65100.00000000","askQty":"0.00300000",` +
			`"openPrice":"65000.00000000","highPrice":"65100.00000000","lowPrice":"64800.00000000","volume":"0.00750000","quoteVolume":"487.00000000",` +
			`"openTime":1798070660000,"closeTime":1798157060500,"firstId":1,"lastId":5,"count":5}`
		ethDay = `{"symbol":"ETHUSDT","priceChange":"0.00000000","priceChangePercent":"0.000","weightedAvgPrice":"0.00000000",` +
			`"prevClosePrice":"0.00000000","lastPrice":"0.00000000","lastQty":"0.00000000",` +
			`"bidPrice":"0.00000000","bidQty":"0.00000000","askPrice":"0.00000000","askQty":"0.00000000",` +
			`"openPrice":"0.00000000","highPrice":"0.00000000","lowPrice":"0.00000000","volume":"0.00000000","quoteVolume":"0.00000000",` +
			`"openTime":1798070660000,"closeTime":1798157060500,"firstId":-1,"lastId":-1,"count":0}`
		btcDayMini = `{"symbol":"BTCUSDT","openPrice":"65000.00000000","highPrice":"65100.00000000","lowPrice":"64800.00000000","lastPrice":"64800.00000000",` +
			`"volume":"0.00750000","quoteVolume":"487.00000000","openTime":1798070660000,"closeTime":1798157060500,"firstId":1,"lastId":5,"count":5}`
		ethDayMini = `{"symbol":"ETHUSDT","openPrice":"0.00000000","highPrice":"0.00000000","lowPrice":"0.00000000","lastPrice":"0.00000000",` +
			`"volume":"0.00000000","quoteVolume":"0.00000000","openTime":1798070660000,"closeTime":1798157060500,"firstId":-1,"lastId":-1,"count":0}`

		tradingDay = `{"symbol":"BTCUSDT","priceChange":"-300.00000000","priceChangePercent":"-0.461","weightedAvgPrice":"65000.00000000",` +
			`"openPrice":"65100.00000000","highPrice":"65100.00000000","lowPrice":"64800.00000000","lastPrice":"64800.00000000",` +
			`"volume":"0.00150000","quoteVolume":"97.50000000","openTime":1798156800000,"closeTime":1798243199999,"firstId":4,"lastId":5,"count":2}`
		tradingDayUTC8 = `{"symbol":"BTCUSDT","openPrice":"65000.00000000","highPrice":"65100.00000000","lowPrice":"64800.00000000","lastPrice":"64800.00000000",` +
			`"volume":"0.00750000","quoteVolume":"487.00000000","openTime":1798128000000,"closeTime":1798214399999,"firstId":1,"lastId":5,"count":5}`

		threeMinutes = `{"symbol":"BTCUSDT","priceChange":"0.00000000","priceChangePercent":"0.000","weightedAvgPrice":"64800.00000000",` +
			`"openPrice":"64800.00000000","highPrice":"64800.00000000","lowPrice":"64800.00000000","lastPrice":"64800.00000000",` +
			`"volume":"0.00050000","quoteVolume":"32.40000000","openTime":1798156860000,"closeTime":1798157060500,"firstId":5,"lastId":5,"count":1}`
		oneMinute = `{"symbol":"BTCUSDT","openPrice":"0.00000000","highPrice":"0.00000000","lowPrice":"0.00000000","lastPrice":"0.00000000",` +
			`"volume":"0.00000000","quoteVolume":"0.00000000","openTime":1798156980000,"closeTime":1798157060500,"firstId":-1,"lastId":-1,"count":0}`
		// It begins at 00:04, not at 00:04:20.5.
		window1d = `{"symbol":"BTCUSDT","openPrice":"65000.00000000","highPrice":"65100.00000000","lowPrice":"64800.00000000","lastPrice":"64800.00000000",` +
			`"volume":"0.00750000","quoteVolume":"487.00000000","openTime":1798070640000,"closeTime":1798157060500,"firstId":1,"lastId":5,"count":5}`
	)
	a := newLogAPI(t, nil, midnight...)
	for _, tt := range []struct{ target, weight, want string }{
		{"historicalTrades?symbol=BTCUSDT", "25", join(trade1, trade2, trade3, trade4, trade5)},
		{"historicalTrades?symbol=BTCUSDT&limit=2", "25", join(trade4, trade5)},
		{"historicalTrades?symbol=BTCUSDT&fromId=2&limit=2", "25", join(trade2, trade3)},
		{"historicalTrades?symbol=BTCUSDT&fromId=0&limit=1", "25", join(trade1)},
		{"historicalTrades?symbol=BTCUSDT&fromId=5", "25", join(trade5)},
		{"historicalTrades?symbol=BTCUSDT&fromId=6", "25", "[]"},
		{"historicalTrades?symbol=BTCUSDT&fromId=9223372036854775807", "25", "[]"},
		{"historicalTrades?symbol=ETHUSDT", "25", "[]"},

		{"aggTrades?symbol=BTCUSDT", "4", join(agg1, agg2, agg3, agg4)},
		{"aggTrades?symbol=BTCUSDT&limit=1", "4", join(agg4)},
		{"aggTrades?symbol=BTCUSDT&fromId=2&limit=2", "4", join(agg2, agg3)},
		{"aggTrades?symbol=ETHUSDT&fromId=0", "4", "[]"},
		// Both ends are included. The oldest ones come first if startTime is
		// sent, else the newest ones up to endTime.
		{"aggTrades?symbol=BTCUSDT&startTime=1798156799999&endTime=1798156799999", "4", join(agg2)},
		{"aggTrades?symbol=BTCUSDT&startTime=1798156799999&endTime=1798156800000", "4", join(agg2, agg3)},
		{"aggTrades?symbol=BTCUSDT&startTime=1798156799999&limit=2", "4", join(agg2, agg3)},
		{"aggTrades?symbol=BTCUSDT&endTime=1798156800000&limit=2", "4", join(agg2, agg3)},
		{"aggTrades?symbol=BTCUSDT&startTime=0&endTime=1798156710099", "4", "[]"},
		{"aggTrades?symbol=BTCUSDT&startTime=1798156930251", "4", "[]"},
		{"aggTrades?symbol=BTCUSDT&startTime=1798156930250&endTime=1798156710100", "4", "[]"},
		{"aggTrades?symbol=BTCUSDT&startTime=0&endTime=9999999999999", "4", join(agg1, agg2, agg3, agg4)},
		// In microseconds.
		{"aggTrades?symbol=BTCUSDT&startTime=1798156799999999&endTime=1798156799999999", "4", join(agg2)},
		{"aggTrades?symbol=BTCUSDT&startTime=1798156930250400", "4", join(agg4)},
		{"aggTrades?symbol=BTCUSDT&startTime=1798156930250401", "4", "[]"},
		{"aggTrades?symbol=BTCUSDT&endTime=1798156799999998", "4", join(agg1)},
		{"aggTrades?symbol=BTCUSDT&endTime=9223372036854775807&limit=1", "4", join(agg4)},

		{"klines?symbol=BTCUSDT&interval=1m", "2", join(bar2358, bar2359, bar0000, bar0001, bar0002, bar0003, bar0004)},
		{"klines?symbol=BTCUSDT&interval=1m&limit=3", "2", join(bar0002, bar0003, bar0004)},
		{"klines?symbol=BTCUSDT&interval=1m&startTime=1798156740000&limit=2", "2", join(bar2359, bar0000)},
		{"klines?symbol=BTCUSDT&interval=1m&startTime=1798156740001&endTime=1798156860000", "2", join(bar0000, bar0001)},
		{"klines?symbol=BTCUSDT&interval=1m&endTime=1798156859999&limit=1", "2", join(bar0000)},
		{"klines?symbol=BTCUSDT&interval=1m&startTime=1798157100000", "2", "[]"},
		{"klines?symbol=BTCUSDT&interval=1m&startTime=1798156860000&endTime=1798156800000", "2", "[]"},
		{"klines?symbol=BTCUSDT&interval=1d", "2", join(december24, december25)},
		{"klines?symbol=BTCUSDT&interval=1d&startTime=0&endTime=9999999999999&timeZone=0", "2", join(december24, december25)},
		{"klines?symbol=BTCUSDT&interval=1d&timeZone=8", "2", join(dayInUTC8)},
		{"klines?symbol=BTCUSDT&interval=1d&timeZone=%2B08:00&endTime=9223372036854775807", "2", join(dayInUTC8)},
		{"klines?symbol=ETHUSDT&interval=1M", "2", "[]"},
		{"uiKlines?symbol=BTCUSDT&interval=1m&limit=3", "2", join(bar0002, bar0003, bar0004)},
		{"uiKlines?symbol=BTCUSDT&interval=1d&timeZone=8", "2", join(dayInUTC8)},

		// The trades from 23:59:20 on: 422.00 USDT for 0.0065 BTC.
		{"avgPrice?symbol=BTCUSDT", "2", `{"mins":5,"price":"64923.07692308","closeTime":1798156930250}`},
		{"avgPrice?symbol=ETHUSDT", "2", `{"mins":5,"price":"0.00000000","closeTime":0}`},

		{"ticker/24hr?symbol=BTCUSDT", "2", btcDay},
		{"ticker/24hr?symbol=BTCUSDT&type=FULL&symbolStatus=TRADING", "2", btcDay},
		{"ticker/24hr?symbol=BTCUSDT&type=MINI", "2", btcDayMini},
		{`ticker/24hr?symbols=["ETHUSDT","BTCUSDT"]`, "2", join(btcDay, ethDay)},
		{"ticker/24hr", "80", join(btcDay, ethDay)},
		{"ticker/24hr?type=MINI", "80", join(btcDayMini, ethDayMini)},
		{"ticker/24hr?symbolStatus=HALT", "80", "[]"},

		{"ticker/tradingDay?symbol=BTCUSDT", "4", tradingDay},
		{`ticker/tradingDay?symbols=["BTCUSDT"]&type=FULL&timeZone=0`, "4", join(tradingDay)},
		{"ticker/tradingDay?symbol=BTCUSDT&type=MINI&timeZone=8", "4", tradingDayUTC8},
		{`ticker/tradingDay?symbols=["BTCUSDT","ETHUSDT"]&symbolStatus=BREAK`, "8", "[]"},

		{"ticker?symbol=BTCUSDT&windowSize=3m", "4", threeMinutes},
		{`ticker?symbols=["BTCUSDT"]&windowSize=3m&type=FULL`, "4", join(threeMinutes)},
		{"ticker?symbol=BTCUSDT&windowSize=1m&type=MINI", "4", oneMinute},
		{"ticker?symbol=BTCUSDT&type=MINI", "4", window1d},
		{`ticker?symbols=["BTCUSDT","ETHUSDT"]&symbolStatus=HALT`, "8", "[]"},
	} {
		a.weights = weights{}
		w := get(a, Prefix+strings.ReplaceAll(tt.target, `"`, "%22"), "X-MBX-APIKEY", "ignored")
		if w.Code != http.StatusOK || w.Body.String() != tt.want {
			t.Errorf("%s: %d\n got %s\nwant %s", tt.target, w.Code, w.Body, tt.want)
		}
		if got := w.Header().Get("X-MBX-USED-WEIGHT-1M"); got != tt.weight {
			t.Errorf("%s: weight %s, want %s", tt.target, got, tt.weight)
		}
	}
	for target, want := range map[string]string{
		"historicalTrades?symbol=BTCUSDT&limit=1":    `"time":1798156930250400,`,
		"aggTrades?symbol=BTCUSDT&limit=1":           `"T":1798156930250400,`,
		"klines?symbol=BTCUSDT&interval=1s&limit=1":  `[[1798157060000000,"64800.00000000","64800.00000000","64800.00000000","64800.00000000","0.00000000",1798157060999999,`,
		"avgPrice?symbol=BTCUSDT":                    `"closeTime":1798156930250400}`,
		"ticker/24hr?symbol=BTCUSDT":                 `"openTime":1798070660000000,"closeTime":1798157060500000,`,
		"ticker/tradingDay?symbol=BTCUSDT&type=MINI": `"openTime":1798156800000000,"closeTime":1798243199999999,`,
	} {
		if w := get(a, Prefix+target, "X-MBX-TIME-UNIT", "MICROSECOND"); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), want) {
			t.Errorf("%s in microseconds: %d %s, want %s", target, w.Code, w.Body, want)
		}
	}
}

// The weight of a ticker depends on how many symbols the request names, also if
// they do not exist.
func TestTickerWeight(t *testing.T) {
	a := newLogAPI(t, nil, midnight...)
	for _, tt := range []struct {
		names, code int
		day, window string
	}{
		{1, -1121, "2", "4"},
		{20, -1121, "2", "80"},
		{21, -1121, "40", "84"},
		{50, -1121, "40", "200"},
		{51, -1121, "40", "200"},
		{100, -1121, "40", "200"},
		{101, -1130, "80", "200"},
	} {
		names := make([]string, tt.names)
		for i := range names {
			names[i] = fmt.Sprintf("%%22X%d%%22", i)
		}
		for path, weight := range map[string]string{"ticker/24hr": tt.day, "ticker/tradingDay": tt.window, "ticker": tt.window} {
			a.weights = weights{}
			w := get(a, Prefix+path+"?symbols="+join(names...))
			checkError(t, fmt.Sprintf("%s for %d symbols", path, tt.names), w, http.StatusBadRequest, tt.code)
			if got := w.Header().Get("X-MBX-USED-WEIGHT-1M"); got != weight {
				t.Errorf("%s for %d symbols: weight %s, want %s", path, tt.names, got, weight)
			}
		}
	}
}

// recorded is a ClickHouse that has every trade and no bars.
type recorded struct {
	trades []market.Trade
	fail   func(context.Context) error
}

func (r *recorded) Trades(ctx context.Context, q stats.TradeQuery) ([]market.Trade, error) {
	if r.fail != nil {
		return nil, r.fail(ctx)
	}
	out := slices.DeleteFunc(slices.Clone(r.trades), func(t market.Trade) bool {
		return t.ID < q.MinID || t.ID > q.MaxID || t.AggID < q.MinAggID || t.Time < q.From || t.Time >= q.To
	})
	if q.Newest {
		slices.Reverse(out)
	}
	return out[:min(len(out), q.Limit)], nil
}

func (r *recorded) Runs(context.Context, stats.RunQuery) ([]stats.Run, error) {
	return nil, errors.New("this test needs no older bars")
}

// manyTrades returns the log and the trades of more orders than the memory of a
// gateway holds. Several can share a millisecond, and some IDs are not used.
func manyTrades() (lines []string, trades []market.Trade) {
	rng := rand.New(rand.NewPCG(1, 1))
	lines = append(lines, logHello)
	line := func(ts int64, format string, args ...any) {
		lines = append(lines, fmt.Sprintf(`{"seq":%d,"ts":%d,"sym":"BTC-USD",`, len(lines)+1, ts)+fmt.Sprintf(format, args...)+"}")
	}
	ts, tid, aid, prev := int64(1798156680000000000), int64(0), int64(0), int64(0)
	for u := range 7000 {
		ts += rng.Int64N(int64(20 * time.Millisecond))
		if rng.IntN(3) == 0 {
			ts += rng.Int64N(1000)
		}
		px := 6500000 + rng.Int64N(1000)
		for i := range 1 + rng.IntN(3) {
			if i == 0 || rng.IntN(2) == 0 {
				px++
				aid += 1 + rng.Int64N(3)
			}
			tid += 1 + rng.Int64N(3)
			trades = append(trades, market.Trade{ID: tid, AggID: aid, Px: px, Qty: 10, Prev: prev, Time: ts})
			prev = tid
			line(ts, `"type":"trade","px":%d,"qty":10,"aggressor":"buy","tid":%d,"aid":%d`, px, tid, aid)
		}
		line(ts, `"type":"level","u":%d,"bids":[[100,%d]],"asks":[]`, u+1, 10+u%2)
	}
	return lines, trades
}

// ask returns the decoded answer to a request that must succeed.
func ask[T any](t *testing.T, a *API, format string, args ...any) (v T) {
	t.Helper()
	target := fmt.Sprintf(format, args...)
	w := get(a, Prefix+target)
	if err := json.Unmarshal(w.Body.Bytes(), &v); w.Code != http.StatusOK || err != nil {
		t.Fatalf("%s: %d %.300s, %v", target, w.Code, w.Body, err)
	}
	return v
}

// A client that goes through all pages gets each item once, in memory and in
// ClickHouse.
func TestPages(t *testing.T) {
	lines, all := manyTrades()
	if len(all) < market.MaxTrades+1000 {
		t.Fatalf("%d trades fit in memory", len(all))
	}
	a := newLogAPI(t, &recorded{trades: all}, lines...)
	type trade struct{ ID, Time int64 }
	type agg struct {
		A, F, L, T int64
		Q          string
	}
	var trades, wantTrades []trade
	for _, tr := range all {
		wantTrades = append(wantTrades, trade{tr.ID, tr.Time / 1e6})
	}
	var wantAggs []agg
	for _, g := range market.Aggregate(all) {
		wantAggs = append(wantAggs, agg{A: g.ID, F: g.FirstID, L: g.LastID, T: g.Time / 1e6, Q: fmt.Sprintf("0.000%d0000", g.Qty/10)})
	}

	for from := int64(0); ; from = trades[len(trades)-1].ID + 1 {
		page := ask[[]trade](t, a, "historicalTrades?symbol=BTCUSDT&limit=997&fromId=%d", from)
		if len(page) == 0 {
			break
		}
		trades = append(trades, page...)
	}
	if !slices.Equal(trades, wantTrades) {
		t.Errorf("the pages by fromId have %d trades, want %d", len(trades), len(wantTrades))
	}
	if newest := ask[[]trade](t, a, "historicalTrades?symbol=BTCUSDT"); !slices.Equal(newest, wantTrades[len(wantTrades)-500:]) {
		t.Errorf("the newest trades are %v", newest)
	}

	var aggs []agg
	for from := int64(0); ; from = aggs[len(aggs)-1].A + 1 {
		page := ask[[]agg](t, a, "aggTrades?symbol=BTCUSDT&limit=997&fromId=%d", from)
		if len(page) == 0 {
			break
		}
		aggs = append(aggs, page...)
	}
	if !slices.Equal(aggs, wantAggs) {
		t.Errorf("the pages by fromId have %d aggregates, want %d", len(aggs), len(wantAggs))
	}

	// Ranges of 5 seconds that follow each other, in both units.
	for _, unit := range []time.Duration{time.Millisecond, time.Microsecond} {
		step := int64(5 * time.Second / unit)
		aggs = nil
		for start := all[0].Time / int64(unit); start <= all[len(all)-1].Time/int64(unit); start += step {
			page := ask[[]agg](t, a, "aggTrades?symbol=BTCUSDT&limit=1000&startTime=%d&endTime=%d", start, start+step-1)
			if len(page) == 1000 {
				t.Fatal("a range has more aggregates than fit in a page")
			}
			aggs = append(aggs, page...)
		}
		if !slices.Equal(aggs, wantAggs) {
			t.Errorf("the ranges of %s have %d aggregates, want %d", unit, len(aggs), len(wantAggs))
		}
	}

	var bars [][]any
	for start := int64(0); ; start = int64(bars[len(bars)-1][6].(float64)) + 1 {
		page := ask[[][]any](t, a, "klines?symbol=BTCUSDT&interval=1s&limit=7&startTime=%d", start)
		if len(page) == 0 {
			break
		}
		bars = append(bars, page...)
	}
	count := 0.0
	for i, b := range bars {
		if i > 0 && b[0].(float64) != bars[i-1][6].(float64)+1 {
			t.Fatalf("bar %d begins at %.0f, and the one before it ends at %.0f", i, b[0], bars[i-1][6])
		}
		count += b[8].(float64)
	}
	if int(count) != len(all) {
		t.Errorf("the klines count %.0f trades, want %d", count, len(all))
	}
}

// If ClickHouse does not answer, only the requests that need it fail, and they
// do so in time.
func TestClickHouseIsAway(t *testing.T) {
	lines, all := manyTrades()
	synctest.Test(t, func(t *testing.T) {
		h := &recorded{fail: func(context.Context) error { return errors.New("connection refused") }}
		a := newLogAPI(t, h, lines...)
		check := func(when string) {
			t.Helper()
			for _, target := range []string{"historicalTrades?symbol=BTCUSDT&fromId=0", "aggTrades?symbol=BTCUSDT&startTime=0"} {
				checkError(t, when+": "+target, get(a, Prefix+target), http.StatusServiceUnavailable, -1001)
			}
			for _, target := range []string{
				"historicalTrades?symbol=BTCUSDT&limit=1000", fmt.Sprintf("historicalTrades?symbol=BTCUSDT&fromId=%d", all[len(all)-9000].ID),
				"aggTrades?symbol=BTCUSDT", "klines?symbol=BTCUSDT&interval=1d", "avgPrice?symbol=BTCUSDT", "ticker/24hr", "ticker?symbol=BTCUSDT&windowSize=7d",
			} {
				if w := get(a, Prefix+target); w.Code != http.StatusOK {
					t.Errorf("%s: %s: %d %s", when, target, w.Code, w.Body)
				}
			}
		}
		check("ClickHouse refuses")
		h.fail = func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
		start := time.Now()
		check("ClickHouse hangs")
		if waited := time.Since(start); waited != 2*answerTimeout {
			t.Errorf("two requests have waited %s", waited)
		}
	})
}

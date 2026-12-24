package history_test

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/history"
	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/server"
	"github.com/JayChoi1736/liquiflow/internal/spot"
)

// agreesWithV1 asks the spot API of g for klines and tickers, and /v1 for the
// same ranges. ClickHouse must have every trade.
func (g *gateway) agreesWithV1(t *testing.T, ch *history.ClickHouse, e *engine) {
	t.Helper()
	handler := (&server.Server{Hub: hub.New(16), History: ch, Spot: spot.New(g.state, g.Stats, spot.Options{})}).Handler()
	ask := func(v any, format string, args ...any) {
		t.Helper()
		target := fmt.Sprintf(format, args...)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, target, nil))
		if err := json.Unmarshal(w.Body.Bytes(), v); w.Code != http.StatusOK || err != nil {
			t.Fatalf("%s: %d %.300s, %v", target, w.Code, w.Body, err)
		}
	}
	px := func(v int64) string { return string(market.AppendDecimal(nil, v, g.sym.PxDec)) }
	qty := func(v int64) string { return string(market.AppendDecimal(nil, v, g.sym.QtyDec)) }
	quote := func(v int64) string { return string(market.AppendDecimal(nil, v, g.sym.PxDec+g.sym.QtyDec)) }

	rng := rand.New(rand.NewPCG(5, 5))
	first, bars := e.trades[0].Time, 0
	for name, step := range map[string]time.Duration{
		"1s": time.Second, "1m": time.Minute, "5m": 5 * time.Minute, "15m": 15 * time.Minute, "30m": 30 * time.Minute,
		"1h": time.Hour, "4h": 4 * time.Hour, "1d": 24 * time.Hour,
	} {
		for range 10 {
			from := (first + rng.Int64N(e.Now-first)) / int64(step) * int64(step)
			to := from + int64(1+rng.IntN(1000))*int64(step)
			var v1 struct{ Candles []history.Candle }
			ask(&v1, "/v1/candles/%s?interval=%s&from=%d&to=%d", g.sym.Feed, name, from, to)
			var klines [][]any
			ask(&klines, "/api/v3/klines?symbol=%s&interval=%s&startTime=%d&endTime=%d&limit=1000", g.sym.Name, name, from/1e6, to/1e6-1)
			var want, got []string
			for _, c := range v1.Candles {
				want = append(want, fmt.Sprint(c.T/1e6, px(c.Open), px(c.High), px(c.Low), px(c.Close), qty(int64(c.Volume)), c.Trades))
			}
			for _, k := range klines {
				if k[8] != 0.0 { // /v1 leaves out bars without trades
					got = append(got, fmt.Sprint(int64(k[0].(float64)), k[1], k[2], k[3], k[4], k[5], k[8]))
				}
			}
			if !slices.Equal(got, want) {
				t.Fatalf("%s from %d to %d:\nklines  %.900q\ncandles %.900q", name, from, to, got, want)
			}
			bars += len(got)
		}
	}

	tickers := []string{"ticker/24hr?", "ticker/tradingDay?", "ticker/tradingDay?timeZone=8", "ticker/tradingDay?timeZone=-12:00", "ticker?windowSize=1m", "ticker?windowSize=1h", "ticker?windowSize=23h", "ticker?", "ticker?windowSize=7d"}
	for _, target := range tickers {
		var tk struct {
			WeightedAvgPrice, Volume, QuoteVolume string
			OpenTime, CloseTime, Count            int64
		}
		ask(&tk, "/api/v3/%s&symbol=%s", target, g.sym.Name)
		var v1 struct {
			Trades, Volume, Value int64
			VWAP                  float64
		}
		ask(&v1, "/v1/stats/%s?from=%d&to=%d", g.sym.Feed, tk.OpenTime*1e6, (tk.CloseTime+1)*1e6)
		got := fmt.Sprint(tk.Count, tk.Volume, tk.QuoteVolume, tk.WeightedAvgPrice)
		want := fmt.Sprint(v1.Trades, qty(v1.Volume), quote(v1.Value), fmt.Sprintf("%.8f", v1.VWAP/100))
		if got != want {
			t.Errorf("%s: %s, but /v1/stats has %s", target, got, want)
		}
	}
	t.Logf("%d klines and %d tickers are equal to /v1", bars, len(tickers))
}

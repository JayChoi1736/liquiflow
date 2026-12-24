package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/feed/feedtest"
	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/stats"
)

// silent is a ClickHouse that has nothing yet.
type silent struct{}

func (silent) Trades(context.Context, stats.TradeQuery) ([]market.Trade, error) {
	return nil, nil
}
func (silent) Runs(context.Context, stats.RunQuery) ([]stats.Run, error) { return nil, nil }

// A gateway that waits for ClickHouse is not ready for a minute. After that, it
// is better than none.
func TestReadyWaitsForTheRestore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := &Server{Hub: hub.New(16)}
		srv.Stats, srv.Market = stats.New(nil, market.Config{Source: market.SourceAny, Kafka: true}, silent{})
		for i, line := range []string{
			`{"seq":1,"ts":1000000000,"type":"hello","symbols":["BTC-USD"],"run":"0000000000000001","id_base":5,"last_id":5,` +
				`"instruments":[{"sym":"BTC-USD","base":"BTC","quote":"USDT","px_dec":2,"qty_dec":5,"min_px":1,"px_step":1,"min_qty":10,"qty_step":10}]}`,
			// It names a trade that ClickHouse does not have.
			`{"seq":2,"ts":1000000001,"type":"trade","sym":"BTC-USD","px":100,"qty":10,"aggressor":"buy","taker":1,"maker":2,"tid":8,"aid":8}`,
			`{"seq":3,"ts":1000000002,"type":"level","sym":"BTC-USD","u":6,"bids":[],"asks":[[100,0]]}`,
			`{"seq":4,"ts":2000000000,"type":"heartbeat"}`,
		} {
			ev, err := feed.Parse([]byte(line))
			if err != nil {
				t.Fatal(err)
			}
			if i == 1 {
				ev.Prev = 7
			}
			srv.Market.Apply(ev)
		}
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		go srv.Stats.Run(ctx)
		code := func() int {
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
			return rec.Code
		}
		time.Sleep(59 * time.Second)
		if got := code(); got != http.StatusServiceUnavailable || srv.Market.Err() != nil {
			t.Fatalf("after 59 s without the older trades: %d, %v", got, srv.Market.Err())
		}
		time.Sleep(2 * time.Second)
		if got := code(); got != http.StatusOK {
			t.Fatalf("after 61 s: %d", got)
		}
	})
}

// /readyz follows the state of the spot API and leaves /healthz alone.
func TestReadyFollowsTheMarketState(t *testing.T) {
	srv := &Server{Hub: hub.New(16)}
	get := func(path string) (int, string) {
		t.Helper()
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec.Code, rec.Body.String()
	}
	check := func(step string, code int, ready bool) {
		t.Helper()
		got, body := get("/readyz")
		var v struct {
			Ready *bool  `json:"ready"`
			Error string `json:"error"`
		}
		if err := json.Unmarshal([]byte(body), &v); err != nil || v.Ready == nil {
			t.Fatalf("%s: %s: %v", step, body, err)
		}
		if got != code || *v.Ready != ready || (v.Error == "") != ready {
			t.Fatalf("%s: %d %s", step, got, body)
		}
	}
	check("without -source", http.StatusServiceUnavailable, false)

	srv.Market = market.NewState(nil, market.Config{Source: market.SourceAny})
	check("before the first event", http.StatusServiceUnavailable, false)
	e := feedtest.New(1, 1_798_074_011_526_000, "BTC-USD")
	apply := func(lines []string) {
		for _, line := range lines {
			ev, err := feed.Parse([]byte(line))
			if err != nil {
				t.Fatal(err)
			}
			srv.Market.Apply(ev)
		}
	}
	apply(e.Snapshot())
	check("before the first complete second", http.StatusServiceUnavailable, false)
	e.Now += 1_000_000_000
	apply(e.Step())
	check("with a complete state", http.StatusOK, true)
	if _, body := get("/metrics"); !strings.Contains(body, "liquiflow_market_ready 1\n") ||
		!strings.Contains(body, `liquiflow_market_last_update_id{symbol="BTCUSDT"} 17980740115`) {
		t.Fatalf("metrics:\n%s", body)
	}
	srv.Market.Disconnected()
	check("after the end of the connection", http.StatusServiceUnavailable, false)
	if code, _ := get("/healthz"); code != http.StatusOK && code != http.StatusServiceUnavailable {
		t.Fatalf("/healthz answers %d", code)
	}
}

package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/feed/feedtest"
	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/JayChoi1736/liquiflow/internal/market"
)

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

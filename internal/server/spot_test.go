package server

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/feed/feedtest"
	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/spot"
	"github.com/JayChoi1736/liquiflow/internal/stats"
)

// The spot API has its paths beside those of /v1, and only with a state.
func TestSpotPaths(t *testing.T) {
	values, state := stats.New(nil, market.Config{Source: market.SourceAny}, nil)
	e := feedtest.New(1, 1_798_074_011_526_000, "BTC-USD")
	lines := e.Snapshot()
	e.Now += 1_000_000_000
	for _, line := range append(lines, e.Step()...) {
		ev, err := feed.Parse([]byte(line))
		if err != nil {
			t.Fatal(err)
		}
		state.Apply(ev)
	}
	with := httptest.NewServer((&Server{Hub: hub.New(16), Market: state, Spot: spot.New(state, values, spot.Options{})}).Handler())
	defer with.Close()
	without := httptest.NewServer((&Server{Hub: hub.New(16)}).Handler())
	defer without.Close()
	for _, tt := range []struct {
		server       *httptest.Server
		method, path string
		status       int
		body         string
	}{
		{with, "GET", "/api/v3/ping", 200, "{}"},
		{with, "HEAD", "/api/v3/ping", 200, ""},
		{with, "GET", "/api/v3/ticker/bookTicker", 200, `[{"symbol":"BTCUSDT",`},
		{with, "GET", "/api/v3/ticker/24hr", 200, `[{"symbol":"BTCUSDT",`},
		{with, "GET", "/api/v3/account", 404, `{"code":-1020,`},
		{with, "POST", "/api/v3/order", 404, `{"code":-1020,`},
		{with, "DELETE", "/api/v3/order", 404, `{"code":-1020,`},
		{with, "PUT", "/api/v3/depth", 405, `{"code":-1020,`},
		{with, "PATCH", "/api/v3/depth", 405, `{"code":-1020,`},
		{with, "OPTIONS", "/api/v3/order", 404, `{"code":-1020,`},
		{with, "POST", "/v1/symbols", 405, "Method Not Allowed"},
		{with, "GET", "/v1/symbols", 200, `{"symbols":`},
		{with, "GET", "/", 200, "<!"},
		{without, "GET", "/api/v3/ping", 404, "404 page not found"},
	} {
		req, err := http.NewRequest(tt.method, tt.server.URL+tt.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		res, err := tt.server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil || res.StatusCode != tt.status || !strings.HasPrefix(string(body), tt.body) {
			t.Errorf("%s %s: %d %.100s, %v", tt.method, tt.path, res.StatusCode, body, err)
		}
	}
}

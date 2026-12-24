package server

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/coder/websocket"

	"github.com/JayChoi1736/liquiflow/internal/fanout"
	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/feed/feedtest"
	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/spot"
	"github.com/JayChoi1736/liquiflow/internal/stats"
)

// trade gives the state an engine with one symbol and an event after its
// snapshot.
func trade(t *testing.T, state *market.State) {
	t.Helper()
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
}

// The spot API has its paths beside those of /v1, and only with a state.
func TestSpotPaths(t *testing.T) {
	values, state := stats.New(nil, market.Config{Source: market.SourceAny}, nil)
	trade(t, state)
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

// The WebSocket API has one path, which nothing else answers or redirects. It
// needs a registry for its connections.
func TestSpotWebSocketAPI(t *testing.T) {
	values, state := stats.New(nil, market.Config{Source: market.SourceAny}, nil)
	trade(t, state)
	registry := fanout.New(fanout.DefaultOptions())
	with := httptest.NewServer((&Server{Hub: hub.New(16), Market: state, Fanout: registry, Spot: spot.New(state, values, spot.Options{Registry: registry})}).Handler())
	defer with.Close()
	without := httptest.NewServer((&Server{Hub: hub.New(16), Market: state, Spot: spot.New(state, values, spot.Options{})}).Handler())
	defer without.Close()

	conn, _, err := websocket.Dial(t.Context(), with.URL+"/ws-api/v3", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	if err := conn.Write(t.Context(), websocket.MessageText, []byte(`{"id":1,"method":"ping"}`)); err != nil {
		t.Fatal(err)
	}
	if _, msg, err := conn.Read(t.Context()); string(msg) != `{"id":1,"status":200,"result":{},"rateLimits":[]}` {
		t.Errorf("got %s, %v", msg, err)
	}

	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	for _, tt := range []struct {
		method, url string
		status      int
		body        string
	}{
		{"GET", with.URL + "/ws-api/v3", 400, `{"code":-1020,`},
		{"POST", with.URL + "/ws-api/v3", 400, `{"code":-1020,`},
		{"GET", with.URL + "/ws-api/v3/", 404, "404 page not found"},
		{"GET", without.URL + "/ws-api/v3", 404, "404 page not found"},
	} {
		req, err := http.NewRequest(tt.method, tt.url, nil)
		if err != nil {
			t.Fatal(err)
		}
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil || res.StatusCode != tt.status || !strings.HasPrefix(string(body), tt.body) {
			t.Errorf("%s %s: %d %.100s, %v", tt.method, tt.url, res.StatusCode, body, err)
		}
	}
}

// The gateway serves the streams of the spot API next to /v1. While it shuts
// down, only /readyz changes for a load balancer.
func TestSpotStreams(t *testing.T) {
	streams := &spot.Streams{Registry: fanout.New(fanout.DefaultOptions())}
	values, state := stats.New(streams, market.Config{Source: market.SourceAny}, nil)
	streams.State, streams.Stats = state, values
	trade(t, state)
	srv := httptest.NewServer((&Server{Hub: hub.New(16), Fanout: streams.Registry, Market: state, Streams: streams}).Handler())
	defer srv.Close()

	conn, _, err := websocket.Dial(t.Context(), srv.URL+"/ws", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	read := func() string {
		t.Helper()
		_, msg, err := conn.Read(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		return string(msg)
	}
	if err := conn.Write(t.Context(), websocket.MessageText, []byte(`{"method":"LIST_SUBSCRIPTIONS","id":1}`)); err != nil {
		t.Fatal(err)
	}
	if got := read(); got != `{"result":[],"id":1}` {
		t.Fatalf("got %s", got)
	}

	status := func(path string) int {
		t.Helper()
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if code := status("/readyz"); code != http.StatusOK {
		t.Fatalf("/readyz answers %d", code)
	}
	streams.Drain(t.Context(), 0, 0)
	if code := status("/readyz"); code != http.StatusServiceUnavailable {
		t.Errorf("/readyz answers %d after the shutdown has begun", code)
	}
	if code := status("/v1/symbols"); code != http.StatusOK {
		t.Errorf("/v1/symbols answers %d", code)
	}
	if got := read(); !strings.HasPrefix(got, `{"e":"serverShutdown",`) {
		t.Errorf("got %s", got)
	}
	if _, _, err := conn.Read(t.Context()); websocket.CloseStatus(err) != websocket.StatusGoingAway {
		t.Errorf("the connection ended with %v", err)
	}
}

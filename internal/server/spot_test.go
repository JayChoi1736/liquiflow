package server

import (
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
)

// The gateway serves the streams of the spot API next to /v1. While it shuts
// down, only /readyz changes for a load balancer.
func TestSpotStreams(t *testing.T) {
	streams := &spot.Streams{Registry: fanout.New(fanout.DefaultOptions())}
	state := market.NewState(streams, market.Config{Source: market.SourceAny})
	streams.State = state
	srv := httptest.NewServer((&Server{Hub: hub.New(16), Fanout: streams.Registry, Market: state, Streams: streams}).Handler())
	defer srv.Close()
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

	conn, _, err := websocket.Dial(t.Context(), srv.URL+"/ws/btcusdt@trade", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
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
	if _, msg, err := conn.Read(t.Context()); err != nil || !strings.HasPrefix(string(msg), `{"e":"serverShutdown",`) {
		t.Errorf("got %s %v", msg, err)
	}
	if _, _, err := conn.Read(t.Context()); websocket.CloseStatus(err) != websocket.StatusGoingAway {
		t.Errorf("the connection ended with %v", err)
	}
}

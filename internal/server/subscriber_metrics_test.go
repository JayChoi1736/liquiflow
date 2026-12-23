package server

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/hub"
)

// healthCount returns an integer field of GET /healthz.
func healthCount(t *testing.T, s *Server, field string) int64 {
	t.Helper()
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	var body map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("/healthz body %q: %v", rec.Body.String(), err)
	}
	var n int64
	if err := json.Unmarshal(body[field], &n); err != nil {
		t.Fatalf("/healthz %s in %q: %v", field, rec.Body.String(), err)
	}
	return n
}

// waitSubscribers waits until /metrics and /healthz both report want.
func waitSubscribers(t *testing.T, s *Server, want int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		m, ok := scrape(t, s)["liquiflow_subscribers"]
		h := healthCount(t, s, "subscribers")
		if ok && m == want && h == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("liquiflow_subscribers=%d (present %v), /healthz subscribers=%d; want both %d", m, ok, h, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// The subscriber gauge follows subscribe, unsubscribe and slow-consumer
// drops, and always equals /healthz subscribers.
func TestSubscriberMetricMatchesHealth(t *testing.T) {
	h := hub.New(2)
	h.Publish(feed.Event{Type: feed.TypeHello, Symbols: []string{"BTC-USD", "ETH-USD"}, Raw: []byte(`{"seq":1,"type":"hello","symbols":["BTC-USD","ETH-USD"]}`)})
	h.Publish(feed.Event{Type: feed.TypeBBO, Seq: 2, Sym: "BTC-USD", Raw: []byte(`{"seq":2,"type":"bbo","sym":"BTC-USD"}`)})
	s := &Server{Hub: h}
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()
	waitSubscribers(t, s, 0)

	// Subscribe: a real SSE client on ETH-USD, which the trades below never match.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/v1/stream?symbols=ETH-USD", nil)
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if _, err := bufio.NewReader(resp.Body).ReadString('\n'); err != nil {
		t.Fatalf("first SSE line: %v", err)
	}
	waitSubscribers(t, s, 1)

	// A second subscriber on BTC-USD that never reads.
	slow := h.Subscribe(hub.Filter{Symbols: map[string]bool{"BTC-USD": true}})
	waitSubscribers(t, s, 2)

	// Slow-consumer drop: overflow its queue with BTC-USD trades.
	for seq := uint64(3); seq < 3+uint64(cap(slow.C))+1; seq++ {
		h.Publish(feed.Event{Type: feed.TypeTrade, Seq: seq, Sym: "BTC-USD", Raw: []byte(fmt.Sprintf(`{"seq":%d,"type":"trade","sym":"BTC-USD"}`, seq))})
	}
	for range slow.C {
	}
	if !errors.Is(slow.Err(), hub.ErrSlowConsumer) {
		t.Fatalf("slow subscriber ended with %v, want ErrSlowConsumer", slow.Err())
	}
	waitSubscribers(t, s, 1)

	// Unsubscribe: the SSE client disconnects.
	cancel()
	waitSubscribers(t, s, 0)
}

// The drop counter goes up by exactly one when a full queue ends a
// subscription, stays put when a client disconnects, and always equals
// /healthz dropped_subscribers.
func TestDroppedSubscribersMetricCountsOnlyQueueOverflow(t *testing.T) {
	h := hub.New(2)
	h.Publish(feed.Event{Type: feed.TypeHello, Symbols: []string{"BTC-USD"}, Raw: []byte(`{"seq":1,"type":"hello","symbols":["BTC-USD"]}`)})
	s := &Server{Hub: h}
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()

	wantDropped := func(when string, want int64) {
		t.Helper()
		m, ok := scrape(t, s)["liquiflow_dropped_subscribers_total"]
		if h := healthCount(t, s, "dropped_subscribers"); !ok || m != want || h != want {
			t.Fatalf("%s: liquiflow_dropped_subscribers_total=%d (present %v), /healthz dropped_subscribers=%d; want both %d", when, m, ok, h, want)
		}
	}
	connectAndDisconnect := func() {
		t.Helper()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/v1/stream", nil)
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		waitSubscribers(t, s, 1)
		cancel()
		waitSubscribers(t, s, 0)
	}

	wantDropped("at start", 0)
	connectAndDisconnect()
	wantDropped("after a client disconnect", 0)

	slow := h.Subscribe(hub.Filter{})
	for seq := uint64(2); h.Stats().Subscribers == 1; seq++ {
		h.Publish(feed.Event{Type: feed.TypeTrade, Seq: seq, Sym: "BTC-USD", Raw: []byte(fmt.Sprintf(`{"seq":%d,"type":"trade","sym":"BTC-USD"}`, seq))})
	}
	for range slow.C {
	}
	if !errors.Is(slow.Err(), hub.ErrSlowConsumer) {
		t.Fatalf("slow subscriber ended with %v, want ErrSlowConsumer", slow.Err())
	}
	wantDropped("after a queue overflow", 1)

	h.Unsubscribe(slow)
	connectAndDisconnect()
	wantDropped("after another client disconnect", 1)
}

package server

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/coder/websocket"
)

func TestLiveIntervalAndGlobDelivery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	h := hub.New(32)
	publish := func(line string) {
		t.Helper()
		publishReplay(t, h, line)
	}
	const hello = `{"epoch":"e1","seq":1,"type":"hello","symbols":["A1","B3","a1"]}`
	const initial = `{"seq":2,"type":"bbo","sym":"A1"}`
	const fromPattern = `{"seq":3,"type":"depth","sym":"B3","snapshot":true}`
	publish(hello)
	publish(initial)
	publish(`{"seq":3,"type":"bbo","sym":"a1"}`)
	publish(fromPattern)
	s := &Server{Hub: h, WaitReady: true}
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)

	connect := func(symbols string) func(string, int, string) {
		t.Helper()
		q := url.Values{"interval": {"1s"}, "symbols": {symbols}, "types": {"bbo,depth,trade,order,heartbeat"}}.Encode()
		ws := dialHeartbeatPeer(t, ctx, srv.URL+"/v1/ws?"+q, nil)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/v1/stream?"+q, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Last-Event-ID", "99") // live SSE ignores it even with interval
		res, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { res.Body.Close() })
		if res.StatusCode != http.StatusOK || res.Header.Get("Content-Type") != "text/event-stream" {
			t.Fatalf("SSE status %d, Content-Type %q", res.StatusCode, res.Header.Get("Content-Type"))
		}
		r := bufio.NewReader(res.Body)
		return func(typ string, seq int, data string) {
			t.Helper()
			readHeartbeatText(t, ctx, ws, data)
			for _, want := range []string{"event: " + typ + "\n", fmt.Sprintf("id: %d\n", seq), "data: " + data + "\n", "\n"} {
				got, err := r.ReadString('\n')
				if err != nil || got != want {
					t.Fatalf("SSE %s: got %q (%v), want %q", symbols, got, err, want)
				}
			}
		}
	}

	mixed := connect("A1,A*,A[0-9],B?")
	future := connect("D[0-9]?")
	mixed("hello", 1, hello)
	mixed("bbo", 2, initial)
	mixed("depth", 3, fromPattern)
	future("hello", 1, hello)

	const trade = `{"seq":5,"type":"trade","sym":"A1"}`
	const latest = `{"seq":7,"type":"bbo","sym":"A1"}`
	const heartbeat = `{"seq":8,"type":"heartbeat"}`
	publish(`{"seq":4,"type":"bbo","sym":"A1"}`)
	publish(trade)
	publish(`{"seq":6,"type":"trade","sym":"a1"}`)
	publish(latest)
	publish(heartbeat)
	mixed("trade", 5, trade)
	mixed("heartbeat", 8, heartbeat)
	mixed("bbo", 7, latest)
	future("heartbeat", 8, heartbeat)
	const metric = "liquiflow_interval_replaced_messages_total"
	if got := scrape(t, s)[metric]; got != 1 {
		t.Fatalf("%s = %d, want 1 for one shared cohort", metric, got)
	}

	h.Reset()
	const newHello = `{"epoch":"e2","seq":1,"type":"hello","symbols":["B2","D1X"]}`
	const newMixed = `{"seq":2,"type":"order","sym":"B2"}`
	const newFuture = `{"seq":3,"type":"bbo","sym":"D1X"}`
	const newHeartbeat = `{"seq":4,"type":"heartbeat"}`
	publish(newHello)
	mixed("hello", 1, newHello)
	future("hello", 1, newHello)
	publish(newMixed)
	publish(newFuture)
	publish(newHeartbeat)
	mixed("order", 2, newMixed)
	mixed("heartbeat", 4, newHeartbeat)
	future("heartbeat", 4, newHeartbeat)
	future("bbo", 3, newFuture)
}

func TestLiveIntervalAndGlobRequestValidation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	h := hub.New(16)
	publishReplay(t, h, heartbeatHello)
	srv := httptest.NewServer((&Server{Hub: h}).Handler())
	defer srv.Close()

	check := func(path, query string) {
		t.Helper()
		t.Run(path+"?"+query, func(t *testing.T) {
			target := srv.URL + "/v1/" + path + "?" + query
			var res *http.Response
			if path == "ws" {
				conn, resp, err := websocket.Dial(ctx, target, nil)
				if err == nil {
					conn.CloseNow()
					t.Fatal("invalid request upgraded")
				}
				res = resp
			} else {
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
				if err != nil {
					t.Fatal(err)
				}
				res, err = srv.Client().Do(req)
				if err != nil {
					t.Fatal(err)
				}
			}
			if res == nil {
				t.Fatal("no HTTP response")
			}
			if res.Body != nil {
				defer res.Body.Close()
			}
			if res.StatusCode != http.StatusBadRequest || !strings.HasPrefix(res.Header.Get("Content-Type"), "application/json") {
				t.Fatalf("status %d, Content-Type %q, want JSON 400", res.StatusCode, res.Header.Get("Content-Type"))
			}
		})
	}
	for _, endpoint := range []string{"ws", "stream"} {
		for _, query := range []string{
			"interval", "interval=", "interval=500ms", "interval=100ms&interval=250ms", "interval=%ZZ",
			"interval=100ms&%69nterval=%ZZ", "ignored=x;interval=100ms", "interval=100ms;ignored=x",
			"interval=250ms&epoch=e1&after=1", "interval=1s&epoch=", "interval=1s&after=", "interval=100ms&after=%ZZ",
			"symbols=A*%5B", "symbols=A*%5C", "symbols=A*,UNKNOWN",
		} {
			check(endpoint, query)
		}
	}
	for _, query := range []string{"interval=100ms", "interval=", "interval=%ZZ", "symbols=A*"} {
		check("replay", "epoch=e1&after=1&"+query)
	}
}

func TestWSGlobWithCursorAndNoInterval(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	h := hub.New(16)
	publishReplay(t, h, `{"epoch":"e1","seq":1,"type":"hello","symbols":["A1","B1"]}`)
	const replayed = `{"seq":3,"type":"trade","sym":"A1"}`
	const live = `{"seq":4,"type":"trade","sym":"A1"}`
	publishReplay(t, h, `{"seq":2,"type":"trade","sym":"B1"}`)
	publishReplay(t, h, replayed)
	srv := httptest.NewServer((&Server{Hub: h}).Handler())
	t.Cleanup(srv.Close)
	const cursor = "?epoch=e1&after=1&symbols=A*"
	for _, tc := range []struct {
		query string
		code  int
	}{{cursor, http.StatusOK}, {cursor + "&interval=100ms", http.StatusBadRequest}} {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/v1/cursor/check"+tc.query, nil)
		if err != nil {
			t.Fatal(err)
		}
		res, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != tc.code {
			t.Fatalf("cursor check %s: status %d, want %d", tc.query, res.StatusCode, tc.code)
		}
	}
	conn := dialHeartbeatPeer(t, ctx, srv.URL+"/v1/ws"+cursor, nil)
	readHeartbeatText(t, ctx, conn, replayed)
	publishReplay(t, h, live)
	readHeartbeatText(t, ctx, conn, live)
}

func TestWSIntervalSlowConsumerCloses1013(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	h := hub.New(1)
	publishReplay(t, h, heartbeatHello)
	s := &Server{Hub: h}
	srv := httptest.NewUnstartedServer(s.Handler())
	l := &pausedWriterListener{Listener: srv.Listener, pause: make(chan struct{}), writing: make(chan struct{}, 1), resume: make(chan struct{})}
	srv.Listener = l
	srv.Start()
	t.Cleanup(srv.Close)
	resume := sync.OnceFunc(func() { close(l.resume) })
	defer resume()

	conn := dialHeartbeatPeer(t, ctx, srv.URL+"/v1/ws?interval=100ms", nil)
	readHeartbeatText(t, ctx, conn, heartbeatHello)
	raw := h.Subscribe(hub.Filter{})
	defer h.Unsubscribe(raw)
	if got := string(<-raw.C); got != heartbeatHello {
		t.Fatalf("raw snapshot = %q", got)
	}
	publish := func(seq int) {
		t.Helper()
		want := heartbeatTrade(seq)
		publishReplay(t, h, want)
		select {
		case got := <-raw.C:
			if string(got) != want {
				t.Fatalf("unthrottled live message = %q, want %q", got, want)
			}
		default:
			t.Fatalf("unthrottled trade %d not available after publish", seq)
		}
	}
	close(l.pause)
	publish(2)
	awaitShutdown(t, ctx, l.writing, "interval WebSocket write to pause")
	overflow := 3
	for seq := 3; seq <= 7; seq++ {
		publish(seq)
		if h.Stats().Dropped != 0 {
			overflow = seq
			break
		}
	}
	waitSubscribers(t, s, 1)
	if st := h.Stats(); st.Dropped != 1 {
		t.Fatalf("dropped subscribers = %d, want 1", st.Dropped)
	}
	resume()
	for seq := 2; seq < overflow; seq++ {
		readHeartbeatText(t, ctx, conn, heartbeatTrade(seq))
	}
	wantReplayClose(t, ctx, conn, websocket.StatusTryAgainLater, "slow consumer")
}

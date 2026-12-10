package server

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/hub"
)

func testServer(t *testing.T, ready bool) (*hub.Hub, *httptest.Server) {
	t.Helper()
	h := hub.New(16)
	if ready {
		h.Publish(feed.Event{Type: feed.TypeHello, Symbols: []string{"BTC-USD", "ETH-USD"}, Raw: []byte(`{"seq":1,"type":"hello","symbols":["BTC-USD","ETH-USD"]}`)})
		h.Publish(feed.Event{Type: feed.TypeBBO, Sym: "BTC-USD", Raw: []byte(`{"seq":2,"type":"bbo","sym":"BTC-USD"}`)})
	}
	ts := httptest.NewServer((&Server{Hub: h}).Handler())
	t.Cleanup(ts.Close)
	return h, ts
}

func TestInvalidStreamFilters(t *testing.T) {
	_, ts := testServer(t, true)
	for _, tc := range []struct{ query, field, value string }{
		{"symbols=NO-SUCH-SYMBOL", "symbols", "NO-SUCH-SYMBOL"},
		{"types=not-an-event", "types", "not-an-event"},
		{"symbols=BTC-USD&types=not-an-event", "types", "not-an-event"},
		{"symbols=BTC-USD,NO-SUCH-SYMBOL", "symbols", "NO-SUCH-SYMBOL"},
		{"types=bbo,", "types", "empty"},
		{"symbols=BTC-USD&symbols=NO-SUCH-SYMBOL", "symbols", "multiple"},
	} {
		for _, endpoint := range []string{"/v1/stream", "/v1/ws"} {
			t.Run(endpoint+"?"+tc.query, func(t *testing.T) {
				url := ts.URL + endpoint + "?" + tc.query
				var resp *http.Response
				var err error
				if endpoint == "/v1/ws" {
					conn, response, dialErr := websocket.Dial(context.Background(), "ws"+strings.TrimPrefix(url, "http"), nil)
					resp, err = response, dialErr
					if err == nil {
						conn.CloseNow()
						t.Fatal("invalid WebSocket handshake succeeded")
					}
				} else {
					ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					defer cancel()
					req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
					resp, err = http.DefaultClient.Do(req)
					if err != nil {
						t.Fatal(err)
					}
				}
				if resp == nil {
					t.Fatalf("missing HTTP error response: %v", err)
				}
				defer resp.Body.Close()
				if resp.StatusCode != http.StatusBadRequest {
					t.Fatalf("status=%d, want 400", resp.StatusCode)
				}
				body, _ := io.ReadAll(resp.Body)
				if !strings.Contains(string(body), tc.field) || !strings.Contains(string(body), tc.value) {
					t.Fatalf("status=%d body=%s", resp.StatusCode, body)
				}
			})
		}
	}
}

// Before the first hello symbols cannot be checked, so both unfiltered and
// symbol-filtered subscriptions are accepted and wait for the engine.
func TestStreamsWaitForEngine(t *testing.T) {
	for _, path := range []string{"/v1/stream", "/v1/ws", "/v1/stream?symbols=BTC-USD", "/v1/ws?symbols=BTC-USD"} {
		t.Run(path, func(t *testing.T) {
			h, ts := testServer(t, false)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			url := ts.URL + path
			endpoint, _, _ := strings.Cut(path, "?")
			if endpoint == "/v1/ws" {
				conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(url, "http"), nil)
				if err != nil {
					t.Fatal(err)
				}
				defer conn.CloseNow()
				h.Publish(feed.Event{Type: feed.TypeHello, Raw: []byte(`{"seq":1,"type":"hello"}`)})
				_, msg, err := conn.Read(ctx)
				if err != nil || !strings.Contains(string(msg), `"type":"hello"`) {
					t.Fatalf("msg=%s err=%v", msg, err)
				}
			} else {
				req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					t.Fatalf("status=%d", resp.StatusCode)
				}
				h.Publish(feed.Event{Type: feed.TypeHello, Raw: []byte(`{"seq":1,"type":"hello"}`)})
				scan := bufio.NewScanner(resp.Body)
				for scan.Scan() {
					if strings.HasPrefix(scan.Text(), "data: ") {
						if !strings.Contains(scan.Text(), `"type":"hello"`) {
							t.Fatalf("event=%s", scan.Text())
						}
						return
					}
				}
				t.Fatalf("stream ended: %v", scan.Err())
			}
		})
	}
}

func TestValidStreamFiltersKeepSnapshotAndLiveEvents(t *testing.T) {
	h, ts := testServer(t, true)
	for _, endpoint := range []string{"/v1/stream", "/v1/ws"} {
		t.Run(endpoint, func(t *testing.T) {
			url := ts.URL + endpoint + "?symbols=BTC-USD&types=bbo"
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			var next func() string
			if endpoint == "/v1/ws" {
				conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(url, "http"), nil)
				if err != nil {
					t.Fatal(err)
				}
				defer conn.CloseNow()
				next = func() string {
					_, msg, err := conn.Read(ctx)
					if err != nil {
						t.Fatal(err)
					}
					return string(msg)
				}
			} else {
				req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					t.Fatalf("status=%d", resp.StatusCode)
				}
				scan := bufio.NewScanner(resp.Body)
				next = func() string {
					for scan.Scan() {
						if strings.HasPrefix(scan.Text(), "data: ") {
							return strings.TrimPrefix(scan.Text(), "data: ")
						}
					}
					t.Fatalf("stream ended: %v", scan.Err())
					return ""
				}
			}
			for _, want := range []string{"hello", "bbo"} {
				var ev struct {
					Type string `json:"type"`
				}
				if err := json.Unmarshal([]byte(next()), &ev); err != nil || ev.Type != want {
					t.Fatalf("event=%+v err=%v, want %s", ev, err, want)
				}
			}
			h.Publish(feed.Event{Type: feed.TypeBBO, Sym: "BTC-USD", Raw: []byte(`{"seq":3,"type":"bbo","sym":"BTC-USD"}`)})
			if got := next(); !strings.Contains(got, `"seq":3`) {
				t.Fatalf("live event=%s", got)
			}
		})
	}
}

// A local TCP feed exercises the gateway's real disconnect/reset path without
// requiring a compiled C++ engine or touching a running service.
func TestSnapshotEngineDisconnect(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	h := hub.New(16)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := &feed.Remote{Addr: listener.Addr().String(), OnConnect: h.Reset, OnDisconnect: h.Reset}
	go r.Run(ctx, h.Publish)
	srv := httptest.NewServer((&Server{Hub: h}).Handler())
	defer srv.Close()
	client := srv.Client()
	get := func(path string) (int, map[string]json.RawMessage) {
		t.Helper()
		resp, err := client.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var body map[string]json.RawMessage
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, body
	}
	wait := func(want int) map[string]json.RawMessage {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			code, body := get("/v1/snapshot/A")
			if code == want {
				return body
			}
			time.Sleep(10 * time.Millisecond)
		}
		code, body := get("/v1/snapshot/A")
		t.Fatalf("snapshot status = %d, body = %s; want %d", code, body, want)
		return nil
	}

	// Before hello, no value may be advertised as current.
	initialCode, initial := get("/v1/snapshot/A")
	if initialCode != http.StatusServiceUnavailable || string(initial["error"]) != `"engine unavailable"` {
		t.Fatalf("before hello: %d %s", initialCode, initial)
	}

	conn, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, event := range []string{
		`{"seq":1,"type":"hello","symbols":["A"]}`,
		`{"seq":1,"ts":123,"type":"depth","sym":"A","bids":[],"asks":[],"snapshot":true}`,
		`{"seq":1,"ts":124,"type":"bbo","sym":"A","bid":null,"ask":null,"snapshot":true}`,
	} {
		if _, err := io.WriteString(conn, event+"\n"); err != nil {
			t.Fatal(err)
		}
	}
	var live map[string]json.RawMessage
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		code, body := get("/v1/snapshot/A")
		if code == http.StatusOK && strings.Contains(string(body["depth"]), `"ts":123`) && strings.Contains(string(body["bbo"]), `"ts":124`) {
			live = body
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if live == nil {
		t.Fatal("complete initial snapshot never arrived")
	}
	response, err := client.Get(srv.URL + "/v1/snapshot/A")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if got := response.Header.Get("Cache-Control"); got != "no-store" {
		t.Fatalf("snapshot cache-control = %q, want no-store", got)
	}
	if code, body := get("/v1/snapshot/UNKNOWN"); code != http.StatusNotFound || string(body["error"]) != `"unknown symbol"` {
		t.Fatalf("unknown symbol while connected: %d %s", code, body)
	}
	conn.Close()
	listener.Close() // prevent a reconnect to an unserved listener
	stale := wait(http.StatusServiceUnavailable)
	if string(stale["error"]) != `"engine unavailable"` || stale["depth"] != nil || stale["bbo"] != nil {
		t.Fatalf("disconnect must not expose stale data: %s", stale)
	}
	if code, body := get("/healthz"); code != http.StatusServiceUnavailable || string(body["engine_ready"]) != "false" {
		t.Fatalf("health after disconnect: %d %s", code, body)
	}
	if code, body := get("/v1/snapshot/UNKNOWN"); code != http.StatusServiceUnavailable || string(body["error"]) != `"engine unavailable"` {
		t.Fatalf("unknown symbol while disconnected: %d %s", code, body)
	}
}

func TestViewerDisclosesSimulatedFeed(t *testing.T) {
	ts := httptest.NewServer((&Server{Hub: hub.New(1)}).Handler())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("viewer status: %d", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	viewer := string(body)
	if !strings.Contains(viewer, `Simulated data`) || !strings.Contains(viewer, `not a real exchange feed`) {
		t.Fatal("viewer must disclose simulated data and distinguish it from a real exchange feed")
	}
}

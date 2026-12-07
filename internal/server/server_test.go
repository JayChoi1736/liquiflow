package server

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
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

func TestSymbolsUnavailableUntilEngineHello(t *testing.T) {
	_, ts := testServer(t, false)
	for _, endpoint := range []string{"/v1/stream", "/v1/ws"} {
		t.Run(endpoint, func(t *testing.T) {
			url := ts.URL + endpoint + "?symbols=BTC-USD"
			var resp *http.Response
			var err error
			if endpoint == "/v1/ws" {
				_, resp, err = websocket.Dial(context.Background(), "ws"+strings.TrimPrefix(url, "http"), nil)
				if err == nil {
					t.Fatal("connection should not succeed before symbols are known")
				}
			} else {
				resp, err = http.Get(url)
				if err != nil {
					t.Fatal(err)
				}
			}
			if resp == nil {
				t.Fatalf("no response: %v", err)
			}
			defer resp.Body.Close()
			body, _ := io.ReadAll(resp.Body)
			if resp.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(body), "engine not ready") {
				t.Fatalf("status=%d body=%s", resp.StatusCode, body)
			}
		})
	}
}

func TestUnfilteredStreamsCanWaitForEngine(t *testing.T) {
	for _, endpoint := range []string{"/v1/stream", "/v1/ws"} {
		t.Run(endpoint, func(t *testing.T) {
			h, ts := testServer(t, false)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			url := ts.URL + endpoint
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

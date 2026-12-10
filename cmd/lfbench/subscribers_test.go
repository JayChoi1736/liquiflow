package main

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func testStream(t *testing.T, closeEarly bool) (string, *atomic.Int32, func()) {
	t.Helper()
	var connected atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		connected.Add(1)
		if closeEarly && connected.Load() == 1 {
			_ = c.Close(websocket.StatusGoingAway, "test close")
			return
		}
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		var seq int
		for {
			select {
			case <-r.Context().Done():
				return
			case <-ticker.C:
				seq++
				msg := fmt.Sprintf(`{"seq":%d,"ts":%d,"type":"trade"}`, seq, time.Now().UnixNano())
				ctx, cancel := context.WithTimeout(r.Context(), time.Second)
				err := c.Write(ctx, websocket.MessageText, []byte(msg))
				cancel()
				if err != nil {
					return
				}
			}
		}
	}))
	return "ws" + strings.TrimPrefix(server.URL, "http"), &connected, server.Close
}

func TestSubscribersReceiveAndIgnorePlannedShutdown(t *testing.T) {
	url, connected, closeServer := testStream(t, false)
	defer closeServer()
	results, err := runSubscribers(context.Background(), url, 3, 20*time.Millisecond, 80*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if connected.Load() != 3 || len(results) != 3 {
		t.Fatalf("connections=%d results=%d", connected.Load(), len(results))
	}
	for i, result := range results {
		if result.events == 0 || len(result.lat) == 0 || result.closed {
			t.Errorf("subscriber %d: %+v", i, result)
		}
	}
}

func TestSubscribersCountUnexpectedClose(t *testing.T) {
	url, _, closeServer := testStream(t, true)
	defer closeServer()
	results, err := runSubscribers(context.Background(), url, 2, 20*time.Millisecond, 80*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	closed := earlyCloses(results)
	for _, r := range results {
		if r.closed && r.measured >= 80*time.Millisecond {
			t.Errorf("early-closed subscriber measured %v, want less than the window", r.measured)
		}
	}
	if closed != 1 {
		t.Fatalf("closed=%d, want 1: %+v", closed, results)
	}
}

func TestSubscribersRejectInvalidInput(t *testing.T) {
	for _, n := range []int{0, -1} {
		if _, err := runSubscribers(context.Background(), "ws://127.0.0.1:1", n, 0, time.Second); err == nil {
			t.Errorf("n=%d accepted", n)
		}
	}
	if _, err := runSubscribers(context.Background(), "ws://127.0.0.1:1", 1, 0, 0); err == nil {
		t.Error("zero duration accepted")
	}
	if _, err := runSubscribers(context.Background(), "ws://127.0.0.1:1", 1, -1, time.Second); err == nil {
		t.Error("negative warmup accepted")
	}
}

func TestSubscriberReportIncludesEveryConnectionAndCloseTotal(t *testing.T) {
	var out bytes.Buffer
	reportSubscribers(&out, []subscriberResult{
		{stats: stats{events: 4, lat: []int64{100}}, measured: time.Second},
		{stats: stats{events: 1}, closed: true, closeReason: "peer closed", measured: 500 * time.Millisecond},
	})
	for _, want := range []string{"subscriber 1", "events      4 (4/s)", "latency", "subscriber 2", "events      1 (2/s)", "closed      true", "peer closed (after 500ms", "total       2 subscribers, 5 events (5/s), worst p99 100ns, early closes 1/2"} {
		if !bytes.Contains(out.Bytes(), []byte(want)) {
			t.Errorf("missing %q in %s", want, out.String())
		}
	}
}

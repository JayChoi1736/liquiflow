package spot

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// Each client learns in the form of its streams when its own connection ends.
func TestDrain(t *testing.T) {
	g := serving(t, nil)
	const window = 300 * time.Millisecond
	type notice struct {
		text   string
		closed time.Time
	}
	open := func(path string) <-chan notice {
		c := g.dial(path)
		out := make(chan notice, 1)
		go func() {
			defer close(out)
			_, msg, err := c.next()
			if err != nil {
				return
			}
			if _, _, err = c.next(); websocket.CloseStatus(err) == websocket.StatusGoingAway {
				out <- notice{string(msg), time.Now()}
			}
		}()
		return out
	}
	const wrapped = `{"stream":"!serverShutdown","data":{"e":"serverShutdown","E":%d,"T":%d}}`
	clients := []struct {
		format  string
		unit    time.Duration
		notices <-chan notice
	}{
		{`{"e":"serverShutdown","E":%d,"T":%d}`, time.Millisecond, open("/ws/btcusdt@trade")},
		{wrapped, time.Millisecond, open("/stream")},
		{wrapped, time.Microsecond, open("/stream?timeUnit=MICROSECOND")},
	}

	before := time.Now()
	g.streams.Drain(t.Context(), 50*time.Millisecond, window)
	if !g.streams.Draining() {
		t.Error("Draining is false")
	}
	var left []time.Duration
	for _, c := range clients {
		n, ok := <-c.notices
		if !ok {
			t.Fatalf("a client has not got the notice %s and the code 1001", c.format)
		}
		var e, end int64
		_, _ = fmt.Sscanf(n.text, c.format, &e, &end)
		if want := fmt.Sprintf(c.format, e, end); n.text != want {
			t.Errorf("got %s, want %s", n.text, want)
		}
		sent, ends := time.Unix(0, e*int64(c.unit)), time.Unix(0, end*int64(c.unit))
		if sent.Before(before.Truncate(time.Millisecond)) || n.closed.Before(ends.Add(-50*time.Millisecond)) {
			t.Errorf("%s: sent after %v, closed at %v", n.text, before, n.closed)
		}
		left = append(left, ends.Sub(sent))
	}
	slices.Sort(left)
	for i, d := range left {
		if highest := window*time.Duration(i+1)/3 + time.Millisecond; d > highest || d < 0 {
			t.Errorf("connection %d ends %v after the notice, want at most %v", i, d, highest)
		}
	}

	rec := httptest.NewRecorder()
	mux := http.NewServeMux()
	g.streams.Handle(mux)
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ws", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("a connection after the end gets status %d", rec.Code)
	}
}

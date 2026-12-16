package hub

import (
	"testing"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

// Readiness counters follow every way the hub gains or loses state: hello,
// Reset, and checkpoint Restore with or without hello.
func TestReadinessCounters(t *testing.T) {
	h := New(16)
	type want struct {
		ready                   bool
		disconnects, reconnects uint64
	}
	check := func(step string, w want) {
		t.Helper()
		st := h.Stats()
		if got := (want{st.EngineReady, st.FeedDisconnects, st.FeedReconnects}); got != w {
			t.Fatalf("%s: got %+v, want %+v", step, got, w)
		}
	}
	hello := func(seq string) {
		h.Publish(ev(t, `{"seq":`+seq+`,"type":"hello","symbols":["A"]}`))
	}

	check("initial", want{false, 0, 0})
	h.Reset() // feed.Remote resets on every connection attempt
	h.Publish(ev(t, `{"seq":1,"type":"trade","sym":"A"}`))
	check("not ready: reset and events without hello", want{false, 0, 0})

	hello("1")
	check("first ready is not a reconnect", want{true, 0, 0})
	hello("1")
	h.Publish(ev(t, `{"seq":2,"type":"trade","sym":"A"}`))
	check("hello while ready", want{true, 0, 0})

	h.Reset()
	check("disconnect", want{false, 1, 0})
	h.Reset()
	check("reset while not ready", want{false, 1, 0})
	hello("1")
	check("recovered", want{true, 1, 1})

	h.Restore("e1", 5, []feed.Event{ev(t, `{"seq":5,"type":"hello","symbols":["A"]}`)})
	check("restore ready over ready", want{true, 1, 1})
	h.Restore("e2", 7, nil)
	check("restore without hello", want{false, 2, 1})
	h.Restore("e2", 8, []feed.Event{ev(t, `{"seq":8,"type":"hello","symbols":["A"]}`)})
	check("restore with hello", want{true, 2, 2})
}

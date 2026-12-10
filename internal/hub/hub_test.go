package hub

import (
	"errors"
	"fmt"
	"testing"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

func ev(t *testing.T, line string) feed.Event {
	t.Helper()
	e, err := feed.Parse([]byte(line))
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func drain(s *Subscriber) []string {
	var out []string
	for {
		select {
		case m, ok := <-s.C:
			if !ok {
				return out
			}
			out = append(out, string(m))
		default:
			return out
		}
	}
}

func TestSnapshotThenLive(t *testing.T) {
	h := New(16)
	h.Publish(ev(t, `{"seq":1,"type":"hello","symbols":["A","B"]}`))
	h.Publish(ev(t, `{"seq":2,"type":"depth","sym":"A","bids":[],"asks":[]}`))
	h.Publish(ev(t, `{"seq":3,"type":"bbo","sym":"A","bid":null,"ask":null}`))
	h.Publish(ev(t, `{"seq":4,"type":"depth","sym":"B","bids":[],"asks":[]}`))
	h.Publish(ev(t, `{"seq":5,"type":"trade","sym":"A","px":1,"qty":1}`))

	s := h.Subscribe(Filter{Symbols: map[string]bool{"A": true}})
	h.Publish(ev(t, `{"seq":6,"type":"trade","sym":"B","px":1,"qty":1}`))
	h.Publish(ev(t, `{"seq":7,"type":"trade","sym":"A","px":2,"qty":1}`))

	got := drain(s)
	want := []string{
		`{"seq":1,"type":"hello","symbols":["A","B"]}`,
		`{"seq":2,"type":"depth","sym":"A","bids":[],"asks":[]}`,
		`{"seq":3,"type":"bbo","sym":"A","bid":null,"ask":null}`,
		`{"seq":7,"type":"trade","sym":"A","px":2,"qty":1}`,
	}
	if len(got) != len(want) {
		t.Fatalf("got %d events %v, want %d", len(got), got, len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("event %d = %s, want %s", i, got[i], want[i])
		}
	}
}

func TestTypeFilter(t *testing.T) {
	h := New(16)
	s := h.Subscribe(Filter{Types: map[string]bool{"trade": true}})
	h.Publish(ev(t, `{"seq":1,"type":"bbo","sym":"A"}`))
	h.Publish(ev(t, `{"seq":2,"type":"trade","sym":"A"}`))
	if got := drain(s); len(got) != 1 {
		t.Fatalf("got %v, want only the trade", got)
	}
}

func TestSlowConsumerDropped(t *testing.T) {
	h := New(2)
	s := h.Subscribe(Filter{})
	for range 5 {
		h.Publish(ev(t, `{"seq":1,"type":"trade","sym":"A"}`))
	}
	drain(s)
	if _, ok := <-s.C; ok {
		t.Fatal("expected channel closed")
	}
	if !errors.Is(s.Err(), ErrSlowConsumer) {
		t.Fatalf("err = %v, want ErrSlowConsumer", s.Err())
	}
	if st := h.Stats(); st.Subscribers != 0 || st.Dropped != 1 {
		t.Fatalf("stats = %+v", st)
	}
	h.Unsubscribe(s) // must not panic on double removal
}

// Cached state is replayed in symbol order with the seqs it was published
// with, ahead of live events, and live events for other symbols/types skip
// seqs on a filtered subscriber.
func TestFilteredSubscribeCachedOrderAndSkips(t *testing.T) {
	h := New(32)
	for _, line := range []string{
		`{"seq":1,"type":"hello","symbols":["A","B","C"]}`,
		`{"seq":2,"type":"bbo","sym":"B"}`,
		`{"seq":3,"type":"bbo","sym":"A"}`,
		`{"seq":4,"type":"depth","sym":"A"}`,
		`{"seq":5,"type":"trade","sym":"B"}`,
	} {
		h.Publish(ev(t, line))
	}
	s := h.Subscribe(Filter{Symbols: map[string]bool{"A": true, "B": true}, Types: map[string]bool{"trade": true, "bbo": true}})
	defer h.Unsubscribe(s)
	for _, line := range []string{
		`{"seq":6,"type":"order","sym":"A"}`,
		`{"seq":7,"type":"trade","sym":"C"}`,
		`{"seq":8,"type":"trade","sym":"A"}`,
		`{"seq":9,"type":"bbo","sym":"B"}`,
		`{"seq":10,"type":"trade","sym":"B"}`,
	} {
		h.Publish(ev(t, line))
	}
	var got []uint64
	for _, raw := range drain(s) {
		got = append(got, ev(t, raw).Seq)
	}
	want := []uint64{1, 3, 2, 8, 9, 10} // hello, cached A then B bbo, live
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("seqs %v, want %v", got, want)
	}
}

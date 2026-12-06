package hub

import (
	"errors"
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

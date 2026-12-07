package main

import (
	"strings"
	"testing"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/hub"
)

func TestFilteredHubStreamSkipsGlobalSequenceWithoutRecovery(t *testing.T) {
	h := hub.New(32)
	publish := func(line string) {
		t.Helper()
		event, err := feed.Parse([]byte(line))
		if err != nil {
			t.Fatal(err)
		}
		h.Publish(event)
	}
	publish(`{"seq":1,"type":"hello","symbols":["A","B","C"]}`)
	publish(`{"seq":2,"type":"bbo","sym":"B"}`)
	publish(`{"seq":3,"type":"bbo","sym":"A"}`)
	publish(`{"seq":4,"type":"depth","sym":"A"}`)
	publish(`{"seq":5,"type":"trade","sym":"B"}`)
	sub := h.Subscribe(hub.Filter{Symbols: map[string]bool{"A": true, "B": true}, Types: map[string]bool{"trade": true, "bbo": true}})
	defer h.Unsubscribe(sub)
	publish(`{"seq":6,"type":"order","sym":"A"}`)
	publish(`{"seq":7,"type":"trade","sym":"C"}`)
	publish(`{"seq":8,"type":"trade","sym":"A"}`)
	publish(`{"seq":9,"type":"bbo","sym":"B"}`)
	publish(`{"seq":10,"type":"trade","sym":"B"}`)
	state := newState()
	var received []uint64
	for {
		select {
		case raw := <-sub.C:
			ev, err := feed.Parse(raw)
			if err != nil {
				t.Fatal(err)
			}
			received = append(received, ev.Seq)
			if err := state.apply(raw); err != nil {
				t.Fatal(err)
			}
		default:
			want := []uint64{1, 3, 2, 8, 9, 10} // cached A then B bbo, followed by three live events
			if len(received) != len(want) {
				t.Fatalf("received %v, want %v", received, want)
			}
			for i := range want {
				if received[i] != want[i] {
					t.Fatalf("received %v, want %v", received, want)
				}
			}
			if state.trades != 2 || len(state.bbo) != 2 || state.epoch != 1 {
				t.Fatalf("state: %+v", state)
			}
			return
		}
	}
}

func TestEngineRestartHelloClearsOldState(t *testing.T) {
	state := newState()
	for _, raw := range []string{
		`{"seq":100,"type":"hello","symbols":["A","B"]}`,
		`{"seq":95,"type":"bbo","sym":"A"}`,
		`{"seq":96,"type":"depth","sym":"B"}`,
		`{"seq":120,"type":"trade","sym":"B"}`,
		`{"seq":1,"type":"hello","symbols":["A"]}`,
		`{"seq":1,"snapshot":true,"type":"bbo","sym":"A"}`,
		`{"seq":2,"type":"trade","sym":"A"}`,
	} {
		if err := state.apply([]byte(raw)); err != nil {
			t.Fatal(err)
		}
	}
	if state.trades != 1 || len(state.bbo) != 1 || len(state.depth) != 0 || state.epoch != 2 {
		t.Fatalf("state: %+v", state)
	}
}

func TestExplicitErrorRequiresReconnect(t *testing.T) {
	state := newState()
	err := readSSE(strings.NewReader("event: hello\nid: 1\ndata: {\"seq\":1,\"type\":\"hello\"}\n\nevent: error\ndata: {\"error\":\"slow consumer: send queue overflowed\"}\n\n"), state)
	if err == nil || !strings.Contains(err.Error(), "slow consumer") {
		t.Fatalf("error: %v", err)
	}
}

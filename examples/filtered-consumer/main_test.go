package main

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// Cached state with old seqs, then live events with gaps from filtering,
// must all be accepted without treating the gaps as loss.
func TestFilteredStreamAcceptsSkipsAndOldCachedSeq(t *testing.T) {
	state := newState()
	for _, raw := range []string{
		`{"seq":1,"type":"hello","symbols":["A","B","C"]}`,
		`{"seq":3,"type":"bbo","sym":"A"}`,
		`{"seq":2,"type":"bbo","sym":"B"}`,
		`{"seq":8,"type":"trade","sym":"A"}`,
		`{"seq":9,"type":"bbo","sym":"B"}`,
		`{"seq":10,"type":"trade","sym":"B"}`,
	} {
		if err := state.apply([]byte(raw)); err != nil {
			t.Fatal(err)
		}
	}
	if state.trades != 2 || len(state.bbo) != 2 || state.epoch != 1 {
		t.Fatalf("state: %+v", state)
	}
}

func TestClientErrorIsNotRetried(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, `{"error":"unknown symbols value"}`, http.StatusBadRequest)
	}))
	defer srv.Close()
	done := make(chan error, 1)
	go func() { done <- run(srv.URL) }()
	select {
	case err := <-done:
		if !errors.Is(err, errFatal) || !strings.Contains(err.Error(), "400") {
			t.Fatalf("err = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("run kept retrying a 400")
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

package server

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/hub"
)

// /healthz reports feed readiness and reconnect counters through a real
// engine connection: refused attempts before the first ready, then a
// disconnect and a recovery.
func TestHealthCountsFeedReconnects(t *testing.T) {
	// Reserve a port, then free it so the first connection attempts are refused.
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := probe.Addr().String()
	probe.Close()

	h := hub.New(16)
	srv := httptest.NewServer((&Server{Hub: h}).Handler())
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	remote := &feed.Remote{Addr: addr, OnConnect: h.Reset, OnDisconnect: h.Reset}
	done := make(chan error, 1)
	go func() { done <- remote.Run(ctx, h.Publish) }()
	defer func() {
		cancel()
		<-done
	}()

	type health struct {
		code        int
		ready       bool
		disconnects uint64
		reconnects  uint64
	}
	get := func() health {
		t.Helper()
		resp, err := srv.Client().Get(srv.URL + "/healthz")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var body struct {
			Ready       *bool   `json:"engine_ready"`
			Disconnects *uint64 `json:"feed_disconnects"`
			Reconnects  *uint64 `json:"feed_reconnects"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		if body.Ready == nil || body.Disconnects == nil || body.Reconnects == nil {
			t.Fatalf("healthz is missing readiness fields: %+v", body)
		}
		return health{resp.StatusCode, *body.Ready, *body.Disconnects, *body.Reconnects}
	}
	wait := func(step string, want health) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		got := get()
		for got != want && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
			got = get()
		}
		if got != want {
			t.Fatalf("%s: healthz = %+v, want %+v", step, got, want)
		}
	}
	serve := func(l net.Listener) net.Conn {
		t.Helper()
		conn, err := l.Accept()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(conn, `{"seq":1,"type":"hello","symbols":["A"]}`+"\n"); err != nil {
			t.Fatal(err)
		}
		return conn
	}

	// Refused attempts (the first is immediate, the next after 250ms).
	time.Sleep(400 * time.Millisecond)
	wait("refused", health{http.StatusServiceUnavailable, false, 0, 0})

	l, err := net.Listen("tcp", addr)
	if err != nil {
		t.Skipf("reserved port was taken meanwhile: %v", err)
	}
	defer l.Close()
	conn := serve(l)
	wait("first ready after retries", health{http.StatusOK, true, 0, 0})

	conn.Close()
	wait("disconnected", health{http.StatusServiceUnavailable, false, 1, 0})
	conn = serve(l) // Remote redials after the disconnect
	defer conn.Close()
	wait("recovered", health{http.StatusOK, true, 1, 1})
}

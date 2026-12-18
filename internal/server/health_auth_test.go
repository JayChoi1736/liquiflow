package server

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/hub"
)

// A refused engine authentication keeps /healthz at 503 but is not a feed
// disconnect or reconnect: only accepted connections move the counters and
// call OnConnect, which is where lfbridge starts a new epoch.
func TestHealthAuthRefusalIsNotAReconnect(t *testing.T) {
	// Synthetic token, generated for this test only.
	token := "mock-health-token-" + strings.Repeat("c", 32)
	tokenFile := filepath.Join(t.TempDir(), "engine.token")
	if err := os.WriteFile(tokenFile, []byte(token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var accept atomic.Bool   // the engine accepts the token
	var refused atomic.Int32 // refused handshakes
	accepted := make(chan net.Conn, 4)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			line, _ := bufio.NewReader(c).ReadString('\n')
			if !accept.Load() || line != "AUTH "+token+"\n" {
				io.WriteString(c, `{"type":"error","error":"authentication failed"}`+"\n")
				c.Close()
				refused.Add(1)
				continue
			}
			io.WriteString(c, `{"seq":1,"type":"hello","symbols":["A"]}`+"\n")
			accepted <- c
		}
	}()

	h := hub.New(16)
	srv := httptest.NewServer((&Server{Hub: h}).Handler())
	defer srv.Close()
	var connects, disconnects atomic.Int32
	remote := &feed.Remote{
		Addr:         ln.Addr().String(),
		TokenFile:    tokenFile,
		OnConnect:    func() { connects.Add(1); h.Reset() },
		OnDisconnect: func() { disconnects.Add(1); h.Reset() },
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- remote.Run(ctx, h.Publish) }()
	defer func() {
		cancel()
		<-done
	}()

	type health struct {
		code                    int
		ready                   bool
		disconnects, reconnects uint64
	}
	get := func() health {
		t.Helper()
		resp, err := srv.Client().Get(srv.URL + "/healthz")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var body struct {
			Ready       bool   `json:"engine_ready"`
			Disconnects uint64 `json:"feed_disconnects"`
			Reconnects  uint64 `json:"feed_reconnects"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		return health{resp.StatusCode, body.Ready, body.Disconnects, body.Reconnects}
	}
	waitUntil := func(step string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				t.Fatalf("%s: timed out; healthz = %+v", step, get())
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	expect := func(step string, want health, wantConnects, wantDisconnects int32) {
		t.Helper()
		if got := get(); got != want || connects.Load() != wantConnects || disconnects.Load() != wantDisconnects {
			t.Fatalf("%s: healthz = %+v connects=%d disconnects=%d; want %+v connects=%d disconnects=%d",
				step, got, connects.Load(), disconnects.Load(), want, wantConnects, wantDisconnects)
		}
	}

	// Refused before the first ready.
	waitUntil("refusals before ready", func() bool { return refused.Load() >= 2 })
	expect("refused before ready", health{http.StatusServiceUnavailable, false, 0, 0}, 0, 0)

	accept.Store(true)
	conn := <-accepted
	waitUntil("first ready", func() bool { return get().ready })
	expect("first ready", health{http.StatusOK, true, 0, 0}, 1, 0)

	// The token is rotated away, then the engine drops the connection: one
	// real disconnect, followed by refusals that must not count.
	accept.Store(false)
	before := refused.Load()
	conn.Close()
	waitUntil("refusals after disconnect", func() bool { return refused.Load() >= before+2 })
	expect("refused after disconnect", health{http.StatusServiceUnavailable, false, 1, 0}, 1, 1)

	accept.Store(true)
	conn = <-accepted
	defer conn.Close()
	waitUntil("recovered", func() bool { return get().ready })
	expect("recovered", health{http.StatusOK, true, 1, 1}, 2, 1)
}

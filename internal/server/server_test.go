package server

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/hub"
)

// A local TCP feed exercises the gateway's real disconnect/reset path without
// requiring a compiled C++ engine or touching a running service.
func TestSnapshotEngineDisconnect(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	h := hub.New(16)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := &feed.Remote{Addr: listener.Addr().String(), OnConnect: h.Reset, OnDisconnect: h.Reset}
	go r.Run(ctx, h.Publish)
	srv := httptest.NewServer((&Server{Hub: h}).Handler())
	defer srv.Close()
	client := srv.Client()
	get := func(path string) (int, map[string]json.RawMessage) {
		t.Helper()
		resp, err := client.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var body map[string]json.RawMessage
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, body
	}
	wait := func(want int) map[string]json.RawMessage {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			code, body := get("/v1/snapshot/A")
			if code == want {
				return body
			}
			time.Sleep(10 * time.Millisecond)
		}
		code, body := get("/v1/snapshot/A")
		t.Fatalf("snapshot status = %d, body = %s; want %d", code, body, want)
		return nil
	}

	// Before hello, no value may be advertised as current.
	initialCode, initial := get("/v1/snapshot/A")
	if initialCode != http.StatusServiceUnavailable || string(initial["error"]) != `"engine unavailable"` {
		t.Fatalf("before hello: %d %s", initialCode, initial)
	}

	conn, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, event := range []string{
		`{"seq":1,"type":"hello","symbols":["A"]}`,
		`{"seq":1,"ts":123,"type":"depth","sym":"A","bids":[],"asks":[],"snapshot":true}`,
		`{"seq":1,"ts":124,"type":"bbo","sym":"A","bid":null,"ask":null,"snapshot":true}`,
	} {
		if _, err := io.WriteString(conn, event+"\n"); err != nil {
			t.Fatal(err)
		}
	}
	var live map[string]json.RawMessage
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		code, body := get("/v1/snapshot/A")
		if code == http.StatusOK && strings.Contains(string(body["depth"]), `"ts":123`) && strings.Contains(string(body["bbo"]), `"ts":124`) {
			live = body
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if live == nil {
		t.Fatal("complete initial snapshot never arrived")
	}
	response, err := client.Get(srv.URL + "/v1/snapshot/A")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if got := response.Header.Get("Cache-Control"); got != "no-store" {
		t.Fatalf("snapshot cache-control = %q, want no-store", got)
	}
	if code, body := get("/v1/snapshot/UNKNOWN"); code != http.StatusNotFound || string(body["error"]) != `"unknown symbol"` {
		t.Fatalf("unknown symbol while connected: %d %s", code, body)
	}
	conn.Close()
	listener.Close() // prevent a reconnect to an unserved listener
	stale := wait(http.StatusServiceUnavailable)
	if string(stale["error"]) != `"engine unavailable"` || stale["depth"] != nil || stale["bbo"] != nil {
		t.Fatalf("disconnect must not expose stale data: %s", stale)
	}
	if code, body := get("/healthz"); code != http.StatusServiceUnavailable || string(body["engine_ready"]) != "false" {
		t.Fatalf("health after disconnect: %d %s", code, body)
	}
	if code, body := get("/v1/snapshot/UNKNOWN"); code != http.StatusServiceUnavailable || string(body["error"]) != `"engine unavailable"` {
		t.Fatalf("unknown symbol while disconnected: %d %s", code, body)
	}
}

func TestViewerDisclosesSimulatedFeed(t *testing.T) {
	ts := httptest.NewServer((&Server{Hub: hub.New(1)}).Handler())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("viewer status: %d", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	viewer := string(body)
	if !strings.Contains(viewer, `Simulated data`) || !strings.Contains(viewer, `not a real exchange feed`) {
		t.Fatal("viewer must disclose simulated data and distinguish it from a real exchange feed")
	}
}

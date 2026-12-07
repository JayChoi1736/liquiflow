package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestLocalWebSocketRunReportsGatewayTransport(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		for i := 0; i < 60; i++ {
			msg := fmt.Sprintf("{\"seq\":%d,\"ts\":%d,\"type\":\"trade\"}", i+1, time.Now().UnixNano())
			if err := conn.Write(r.Context(), websocket.MessageText, []byte(msg)); err != nil {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}))
	defer server.Close()
	binary := t.TempDir() + "/lfbench"
	if out, err := exec.Command("go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v: %s", err, out)
	}
	out, err := exec.Command(binary, "-ws", strings.Replace(server.URL, "http://", "ws://", 1), "-rate", "200", "-d", "100ms", "-warmup", "10ms").CombinedOutput()
	if err != nil {
		t.Fatalf("WebSocket run: %v: %s", err, out)
	}
	text := string(out)
	t.Logf("local synthetic WebSocket run:\n%s", text)
	for _, mark := range []string{"transport     gateway WebSocket", "rate          200 orders/s (configured)", "connections   1", "duration      100ms requested;", "scope         client receive after warmup", "events      ", "latency     "} {
		if !strings.Contains(text, mark) {
			t.Errorf("missing %q in %s", mark, text)
		}
	}
}

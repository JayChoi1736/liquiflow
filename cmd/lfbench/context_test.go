package main

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func TestRunContextReportsConditions(t *testing.T) {
	c, err := newRunContext("127.0.0.1:9100", "", 2000, 50*time.Millisecond, 10*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	c.report(&out, 48*time.Millisecond)
	for _, want := range []string{"transport     engine TCP", "rate          2000 orders/s (configured)", "connections   1", "duration      50ms requested; 48ms measured", "warmup        10ms", "scope         client receive after warmup; throughput includes snapshots; latency engine ts to client receive excludes snapshots"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("missing %q in %q", want, out.String())
		}
	}
}

func TestRunContextWebSocketAndUnix(t *testing.T) {
	for _, tc := range []struct{ engine, ws, transport string }{
		{"unix:/path/to/socket", "", "engine Unix socket"},
		{"", "ws://127.0.0.1:8080/v1/ws", "gateway WebSocket"},
	} {
		c, err := newRunContext(tc.engine, tc.ws, 0, time.Second, 0)
		if err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		c.report(&out, time.Second)
		if !strings.Contains(out.String(), "transport     "+tc.transport) || !strings.Contains(out.String(), "rate          unthrottled (configured)") {
			t.Errorf("unexpected context %q", out.String())
		}
	}
}

func TestRunContextRejectsUnknownAndInvalidConditions(t *testing.T) {
	for _, tc := range []struct {
		engine, ws string
		rate       int
		d, warmup  time.Duration
	}{
		{"localhost:1", "", -2, time.Second, 0},
		{"localhost:1", "", 1, 0, 0},
		{"localhost:1", "", 1, time.Second, -time.Second},
		{"", "", 1, time.Second, 0},
		{"localhost:1", "ws://localhost:2", 1, time.Second, 0},
	} {
		if _, err := newRunContext(tc.engine, tc.ws, tc.rate, tc.d, tc.warmup); err == nil {
			t.Errorf("accepted %+v", tc)
		}
	}
}

func TestRunContextRateOptional(t *testing.T) {
	c, err := newRunContext("127.0.0.1:9100", "", -1, time.Second, 0)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	c.report(&out, time.Second)
	if !strings.Contains(out.String(), "rate          unknown (-rate not given)") {
		t.Errorf("unexpected context %q", out.String())
	}
}

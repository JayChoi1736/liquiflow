package feed

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// captureLogs sends the default logger to a JSON buffer for this test. It
// returns the raw output and the decoded feed state records.
func captureLogs(t *testing.T) func() (string, []map[string]any) {
	var buf lockedBuffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return func() (string, []map[string]any) {
		raw := buf.String()
		var states []map[string]any
		sc := bufio.NewScanner(strings.NewReader(raw))
		for sc.Scan() {
			var rec map[string]any
			if err := json.Unmarshal(sc.Bytes(), &rec); err != nil {
				t.Fatalf("log line is not JSON: %q", sc.Text())
			}
			if _, ok := rec["state"]; ok {
				states = append(states, rec)
			}
		}
		return raw, states
	}
}

// waitFor polls the captured feed state records until done reports true.
func waitFor(t *testing.T, logs func() (string, []map[string]any), what string, done func([]map[string]any) bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, states := logs(); done(states) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	_, states := logs()
	t.Fatalf("timed out waiting for %s; got %v", what, summary(states))
}

// summary renders records as "state/attempt/err_kind" for comparison.
func summary(states []map[string]any) []string {
	var out []string
	for _, r := range states {
		s := fmt.Sprintf("%v/%v", r["state"], r["attempt"])
		if k, ok := r["err_kind"]; ok {
			s += "/" + fmt.Sprint(k)
		}
		out = append(out, s)
	}
	return out
}

func TestRemoteLogsReconnectStates(t *testing.T) {
	logs := captureLogs(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	// Connection 1 becomes ready, connection 2 closes before a hello, then
	// the engine is gone and dials are refused.
	go func() {
		defer ln.Close()
		c, err := ln.Accept()
		if err != nil {
			return
		}
		fmt.Fprintln(c, `{"seq":1,"type":"hello","symbols":["A"]}`)
		c.Close()
		if c, err = ln.Accept(); err == nil {
			c.Close()
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- (&Remote{Addr: addr}).Run(ctx, func(Event) {}) }()
	waitFor(t, logs, "a refused dial", func(s []map[string]any) bool {
		return len(s) > 0 && s[len(s)-1]["err_kind"] == "refused"
	})
	cancel()
	<-done

	_, states := logs()
	got := summary(states)
	// Connection 2 sends nothing, so the engine never accepted it: Dial
	// fails and no connected/disconnected pair is logged for it.
	want := []string{
		"connected/0", "ready/0", "disconnected/0/eof", "retrying/1/eof",
		"retrying/2/eof", "retrying/3/refused",
	}
	if strings.Join(got[:min(len(got), len(want))], " ") != strings.Join(want, " ") {
		t.Fatalf("states = %v\nwant prefix %v", got, want)
	}
	for _, r := range states {
		if r["feed"] != ModeTCP || r["addr"] != addr || r["msg"] != "feed "+r["state"].(string) {
			t.Fatalf("record lacks feed=tcp, addr or msg: %v", r)
		}
	}
	if states[1]["seq"] != 1.0 || states[2]["was_ready"] != true {
		t.Fatalf("ready seq / was_ready wrong: %v", states)
	}
	if states[4]["err"] != "before sending data: engine closed the connection" {
		t.Fatalf("unaccepted connection err = %v", states[4]["err"])
	}
	if states[3]["backoff"] == nil || states[3]["err"] != "read: engine closed the connection" {
		t.Fatalf("retrying record lacks backoff or err: %v", states[3])
	}
}

func TestRemoteLogsNoCredentials(t *testing.T) {
	logs := captureLogs(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- (&Remote{Addr: "user:s3cret@127.0.0.1:1"}).Run(ctx, func(Event) {}) }()
	waitFor(t, logs, "a retry", func(s []map[string]any) bool { return len(s) > 0 })
	cancel()
	<-done

	raw, states := logs()
	if strings.Contains(raw, "s3cret") {
		t.Fatalf("credential in logs:\n%s", raw)
	}
	r := states[0]
	if r["state"] != StateRetrying || r["addr"] != "REDACTED@127.0.0.1:1" || r["err_kind"] == "" || r["err"] == "" {
		t.Fatalf("retrying record = %v", r)
	}
}

func TestProcessLogsStatesWithRedactedArgs(t *testing.T) {
	logs := captureLogs(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p := &Process{
		Path: "/bin/sh",
		Args: []string{"-c", `printf '%s\n' '{"seq":1,"type":"hello","symbols":["A"]}'; exit 3`,
			"--token=s3cret", "--password", "s3cret2", "--addr", "u:s3cret3@h:1", "--rate", "5"},
	}
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx, func(Event) {}) }()
	waitFor(t, logs, "a retry", func(s []map[string]any) bool {
		return len(s) > 0 && s[len(s)-1]["state"] == StateRetrying
	})
	cancel()
	<-done

	raw, states := logs()
	if strings.Contains(raw, "s3cret") {
		t.Fatalf("credential in logs:\n%s", raw)
	}
	got := strings.Join(summary(states)[:4], " ")
	if got != "connected/0 ready/0 disconnected/0/exit retrying/1/exit" {
		t.Fatalf("states = %v", summary(states))
	}
	args := fmt.Sprint(states[0]["args"])
	if !strings.Contains(args, "--token=REDACTED --password REDACTED --addr REDACTED@h:1 --rate 5") {
		t.Fatalf("args = %s", args)
	}
	if states[0]["feed"] != ModeProcess || states[0]["pid"] == nil || states[0]["path"] != "/bin/sh" {
		t.Fatalf("connected record = %v", states[0])
	}
}

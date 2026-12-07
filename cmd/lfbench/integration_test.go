package main

import (
	"fmt"
	"net"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// Exercise the actual CLI against a local, synthetic NDJSON socket. The
// synthetic source checks result labeling, not engine performance.
func TestLocalRunsDistinguishConfiguredConditions(t *testing.T) {
	binary := t.TempDir() + "/lfbench"
	if out, err := exec.Command("go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v: %s", err, out)
	}
	var results []string
	for _, rate := range []int{100, 100, 200} {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			defer listener.Close()
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			defer conn.Close()
			for i := 0; i < 80; i++ {
				if _, err := fmt.Fprintf(conn, "{\"seq\":%d,\"ts\":%d,\"type\":\"trade\"}\n", i+1, time.Now().UnixNano()); err != nil {
					return
				}
				time.Sleep(time.Second / time.Duration(rate))
			}
		}()
		cmd := exec.Command(binary, "-engine", listener.Addr().String(), "-rate", fmt.Sprint(rate), "-d", "100ms", "-warmup", "10ms")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("run rate %d: %v: %s", rate, err, out)
		}
		<-done
		text := string(out)
		t.Logf("local synthetic TCP run configured %d orders/s:\n%s", rate, text)
		for _, marker := range []string{"transport     engine TCP", "connections   1", "duration      100ms requested;", "scope         client receive after warmup", "events      ", "latency     "} {
			if !strings.Contains(text, marker) {
				t.Errorf("run rate %d missing %q", rate, marker)
			}
		}
		results = append(results, text)
	}
	label := func(s string) string {
		for _, line := range strings.Split(s, "\n") {
			if strings.HasPrefix(line, "rate          ") {
				return line
			}
		}
		return ""
	}
	if label(results[0]) != label(results[1]) || label(results[0]) == label(results[2]) {
		t.Errorf("rate labels not comparable: %q / %q / %q", label(results[0]), label(results[1]), label(results[2]))
	}
}

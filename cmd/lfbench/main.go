// Command lfbench measures throughput and end-to-end latency of a liquiflow
// event stream, either straight from the engine socket or through the
// gateway's WebSocket endpoint.
//
//	lfbench -engine 127.0.0.1:9100 -d 10s
//	lfbench -ws ws://127.0.0.1:8080/v1/ws -d 10s
//
// Latency is receive time minus the event's engine `ts`, so it is only
// meaningful when both run on the same host (or with synchronized clocks).
// Snapshot events are excluded from latency.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"strings"
	"time"
)

type header struct {
	Seq      uint64 `json:"seq"`
	TS       int64  `json:"ts"`
	Snapshot bool   `json:"snapshot"`
}

type stats struct {
	events, bytes, gaps uint64
	lastSeq             uint64
	lat                 []int64
}

func (s *stats) add(line []byte, now int64) {
	s.events++
	s.bytes += uint64(len(line)) + 1
	h, ok := parseHeader(line)
	if !ok {
		return
	}
	if h.Snapshot {
		s.lastSeq = h.Seq
		return
	}
	if s.lastSeq != 0 && h.Seq != s.lastSeq+1 {
		s.gaps++
	}
	s.lastSeq = h.Seq
	s.lat = append(s.lat, now-h.TS)
}

// parseHeader reads seq, ts and the snapshot flag. The engine always starts
// a line with {"seq":N,"ts":T,"type":"...", so a fixed-layout scan avoids a
// full JSON decode, which would otherwise make the benchmark the bottleneck.
// Anything unexpected falls back to encoding/json.
func parseHeader(line []byte) (header, bool) {
	var h header
	rest, ok := bytes.CutPrefix(line, []byte(`{"seq":`))
	if !ok {
		return h, json.Unmarshal(line, &h) == nil
	}
	seq, rest, ok := parseUint(rest)
	if !ok {
		return h, false
	}
	rest, ok = bytes.CutPrefix(rest, []byte(`,"ts":`))
	if !ok {
		return h, false
	}
	ts, _, ok := parseUint(rest)
	if !ok {
		return h, false
	}
	h.Seq, h.TS = seq, int64(ts)
	h.Snapshot = bytes.Contains(line[:min(len(line), 96)], []byte(`"snapshot":true`))
	return h, true
}

func parseUint(b []byte) (uint64, []byte, bool) {
	var v uint64
	i := 0
	for ; i < len(b) && b[i] >= '0' && b[i] <= '9'; i++ {
		v = v*10 + uint64(b[i]-'0')
	}
	return v, b[i:], i > 0
}

func (s *stats) report(out io.Writer, elapsed time.Duration) {
	sec := elapsed.Seconds()
	fmt.Fprintf(out, "events      %d (%.0f/s)\n", s.events, float64(s.events)/sec)
	fmt.Fprintf(out, "throughput  %.1f MB/s\n", float64(s.bytes)/sec/1e6)
	fmt.Fprintf(out, "seq gaps    %d\n", s.gaps)
	if len(s.lat) == 0 {
		return
	}
	slices.Sort(s.lat)
	fmt.Fprintf(out, "latency     p50 %v  p99 %v  p99.9 %v  max %v\n",
		s.quantile(0.50), s.quantile(0.99), s.quantile(0.999), time.Duration(s.lat[len(s.lat)-1]))
}

// quantile expects s.lat to be sorted.
func (s *stats) quantile(p float64) time.Duration {
	if len(s.lat) == 0 {
		return 0
	}
	return time.Duration(s.lat[min(len(s.lat)-1, int(p*float64(len(s.lat))))])
}

func (s *stats) p99() time.Duration {
	slices.Sort(s.lat)
	return s.quantile(0.99)
}

func main() {
	engine := flag.String("engine", "", "engine address (host:port or unix:/path)")
	wsURL := flag.String("ws", "", "gateway WebSocket URL, e.g. ws://127.0.0.1:8080/v1/ws")
	dur := flag.Duration("d", 10*time.Second, "measurement duration")
	warmup := flag.Duration("warmup", time.Second, "time to discard before measuring")
	subscribers := flag.Int("subscribers", 1, "number of concurrent WebSocket subscribers")
	flag.Parse()
	if (*engine == "") == (*wsURL == "") {
		fmt.Fprintln(os.Stderr, "give exactly one of -engine or -ws")
		os.Exit(2)
	}
	if *subscribers < 1 || *dur <= 0 || *warmup < 0 || (*engine != "" && *subscribers != 1) {
		fmt.Fprintln(os.Stderr, "require positive -subscribers and -d, nonnegative -warmup; -subscribers > 1 requires -ws")
		os.Exit(2)
	}
	if *wsURL != "" {
		results, err := runSubscribers(context.Background(), *wsURL, *subscribers, *warmup, *dur)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		reportSubscribers(os.Stdout, results)
		if n := earlyCloses(results); n > 0 {
			fmt.Fprintf(os.Stderr, "%d of %d subscribers closed before the measurement ended\n", n, len(results))
			os.Exit(1)
		}
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), *warmup+*dur)
	defer cancel()

	var next func() ([]byte, error)
	if *engine != "" {
		network, addr := "tcp", *engine
		if p, ok := strings.CutPrefix(addr, "unix:"); ok {
			network, addr = "unix", p
		}
		conn, err := net.Dial(network, addr)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		context.AfterFunc(ctx, func() { conn.Close() })
		sc := bufio.NewScanner(conn)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		next = func() ([]byte, error) {
			if sc.Scan() {
				return sc.Bytes(), nil
			}
			if err := sc.Err(); err != nil {
				return nil, err
			}
			return nil, fmt.Errorf("eof")
		}
	}

	start := time.Now()
	measureFrom := start.Add(*warmup)
	var s stats
	measuring := false
	for {
		line, err := next()
		if err != nil {
			break
		}
		now := time.Now()
		if !measuring && now.After(measureFrom) {
			measuring = true
			s = stats{lastSeq: s.lastSeq}
		}
		s.add(line, now.UnixNano())
	}
	elapsed := time.Since(measureFrom)
	if !measuring || elapsed <= 0 {
		fmt.Fprintln(os.Stderr, "stream ended before measurement started")
		os.Exit(1)
	}
	s.report(os.Stdout, elapsed)
}

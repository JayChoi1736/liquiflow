// Command lfbench measures throughput and end-to-end latency of a liquiflow
// event stream, either straight from the engine socket or through the
// gateway's WebSocket endpoint.
//
//	lfbench -engine 127.0.0.1:9100 -engine-token-file engine.token -rate 2000 -d 10s
//	lfbench -ws ws://127.0.0.1:8080/v1/ws -rate 2000 -d 10s
//	lfbench -ws ws://127.0.0.1:8080/v1/ws -rate 2000 -subscribers 10
//	lfbench -ws ws://127.0.0.1:8080/ws/btcusdt@aggTrade/btcusdt@depth@100ms -subscribers 10
//	lfbench -ws ws://127.0.0.1:8090/ws/btcusdt@trade -subscribers 10
//
// -rate only labels the report with the engine's configured order rate;
// lfbench cannot observe it. Omit it when unknown.
//
// Latency is receive time minus the event's engine `ts`, so it is only
// meaningful when both run on the same host (or with synchronized clocks).
// Snapshot events are excluded from latency. On the market streams (/ws and
// /stream, JSON or SBE), latency is receive time minus the event time of the
// message, and a check of the update IDs of the depth streams finds lost
// messages.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed"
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

// Configured load cannot be inferred from received events (which may drop).
type runContext struct {
	transport        string
	rate             int // -1 = not given
	connections      int
	duration, warmup time.Duration
	scope            string
}

func newRunContext(engine, ws string, rate int, duration, warmup time.Duration) (runContext, error) {
	if (engine == "") == (ws == "") {
		return runContext{}, fmt.Errorf("give exactly one of -engine or -ws")
	}
	if rate < -1 {
		return runContext{}, fmt.Errorf("-rate must be 0 (unthrottled) or positive")
	}
	if duration <= 0 || warmup < 0 {
		return runContext{}, fmt.Errorf("-d must be positive and -warmup nonnegative")
	}
	transport, scope := "gateway WebSocket", "client receive after warmup; throughput includes snapshots; latency engine ts to client receive excludes snapshots"
	if isSpot(ws) {
		transport, scope = "market streams of the gateway", "client receive after warmup; latency event time to client receive, for messages with an event time"
	}
	if engine != "" {
		transport = "engine TCP"
		if strings.HasPrefix(engine, "unix:") {
			transport = "engine Unix socket"
		}
	}
	return runContext{transport: transport, rate: rate, connections: 1, duration: duration, warmup: warmup, scope: scope}, nil
}

func (c runContext) report(w io.Writer, measured time.Duration) {
	rate := fmt.Sprintf("%d orders/s (configured)", c.rate)
	switch c.rate {
	case 0:
		rate = "unthrottled (configured)"
	case -1:
		rate = "unknown (-rate not given)"
	}
	fmt.Fprintf(w, "transport     %s\nrate          %s\nconnections   %d\nduration      %s requested; %s measured\nwarmup        %s\nscope         %s\n",
		c.transport, rate, c.connections, c.duration, measured, c.warmup, c.scope)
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
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run is main without process globals, so tests can call it in-process.
func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("lfbench", flag.ContinueOnError)
	fs.SetOutput(stderr)
	engine := fs.String("engine", "", "engine address (host:port or unix:/path)")
	tokenFile := fs.String("engine-token-file", "", "file with the token for a TCP -engine (the engine's --auth-token-file format)")
	wsURL := fs.String("ws", "", "gateway WebSocket URL: /v1/ws, or market streams such as ws://127.0.0.1:8080/ws/btcusdt@trade")
	dur := fs.Duration("d", 10*time.Second, "measurement duration")
	warmup := fs.Duration("warmup", time.Second, "time to discard before measuring")
	rate := fs.Int("rate", -1, "engine's configured order rate, recorded in the report (0 = unthrottled; omit if unknown)")
	isolation := fs.Bool("isolation", false, "check that a paused engine consumer disconnects while a fast peer continues")
	hold := fs.Duration("hold", time.Second, "time the slow isolation peer does not read")
	timeout := fs.Duration("timeout", 15*time.Second, "isolation test deadline (includes hold and drain)")
	subscribers := fs.Int("subscribers", 1, "number of concurrent WebSocket subscribers")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	rc, err := newRunContext(*engine, *wsURL, *rate, *dur, *warmup)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	if *engine != "" && !strings.HasPrefix(*engine, "unix:") && *tokenFile == "" {
		fmt.Fprintln(stderr, "warning: TCP -engine without -engine-token-file; an engine with --auth-token-file will refuse the connection")
	}
	if *isolation {
		if *engine == "" || *hold <= 0 || *timeout <= *hold {
			fmt.Fprintln(stderr, "isolation requires -engine, positive -hold and -timeout greater than -hold")
			return 2
		}
		network, addr := "tcp", *engine
		if p, ok := strings.CutPrefix(addr, "unix:"); ok {
			network, addr = "unix", p
		}
		ctx, cancel := context.WithTimeout(context.Background(), *timeout)
		defer cancel()
		result, err := runIsolation(ctx, network, addr, *hold)
		fmt.Fprintf(stdout, "isolation fast_events=%d fast_seq=%d..%d slow_events=%d slow_last_seq=%d\n",
			result.FastEvents, result.FastFirstSeq, result.FastLastSeq, result.SlowEvents, result.SlowLastSeq)
		if err != nil {
			fmt.Fprintln(stderr, "isolation FAIL:", err)
			return 1
		}
		fmt.Fprintln(stdout, "isolation PASS: slow EOF and fast live seq continuity before and after")
		return 0
	}
	if *subscribers < 1 || (*engine != "" && *subscribers != 1) {
		fmt.Fprintln(stderr, "require positive -subscribers; -subscribers > 1 requires -ws")
		return 2
	}
	rc.connections = *subscribers
	if isSpot(*wsURL) {
		result, err := runSpot(context.Background(), *wsURL, *subscribers, *warmup, *dur)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		rc.report(stdout, *dur)
		result.report(stdout, *subscribers, *dur)
		if len(result.closed) > 0 {
			fmt.Fprintln(stderr, "the gateway closed clients before the measurement ended")
			return 1
		}
		return 0
	}
	if *wsURL != "" {
		results, err := runSubscribers(context.Background(), *wsURL, *subscribers, *warmup, *dur)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		var measured time.Duration
		for _, r := range results {
			measured = max(measured, r.measured)
		}
		rc.report(stdout, measured)
		reportSubscribers(stdout, results)
		if n := earlyCloses(results); n > 0 {
			fmt.Fprintf(stderr, "%d of %d subscribers closed before the measurement ended\n", n, len(results))
			return 1
		}
		return 0
	}

	ctx, cancel := context.WithTimeout(context.Background(), *warmup+*dur)
	defer cancel()

	var next func() ([]byte, error)
	if *engine != "" {
		conn, stream, err := feed.Dial(ctx, *engine, *tokenFile)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		defer conn.Close()
		context.AfterFunc(ctx, func() { conn.Close() })
		sc := bufio.NewScanner(stream)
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
		fmt.Fprintln(stderr, "stream ended before measurement started")
		return 1
	}
	rc.report(stdout, elapsed)
	s.report(stdout, elapsed)
	return 0
}

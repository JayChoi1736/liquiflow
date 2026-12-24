package main

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/JayChoi1736/liquiflow/internal/fanout"
	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/feed/feedtest"
	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/spot"
	spotstats "github.com/JayChoi1736/liquiflow/internal/stats"
)

// spotGateway serves the streams of a scripted engine until the test ends.
func spotGateway(t *testing.T) (streams *spot.Streams, json, sbe string) {
	t.Helper()
	streams = &spot.Streams{Registry: fanout.New(fanout.DefaultOptions())}
	streams.Stats, streams.State = spotstats.New(streams, market.Config{Source: market.SourceAny}, nil)
	mux := http.NewServeMux()
	streams.Handle(mux)
	serve := func(h http.Handler) string {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		server := &http.Server{Handler: h}
		go func() { _ = server.Serve(l) }()
		t.Cleanup(func() { _ = server.Close() })
		return "ws://" + l.Addr().String()
	}
	json, sbe = serve(mux), serve(streams.SBEHandler())

	engine := feedtest.New(1, 1000, "BTC-USD", "ETH-USD")
	// The gateway answers from the first full second after the snapshot.
	second := time.Now().Truncate(time.Second).UnixNano()
	engine.Now = second - int64(time.Millisecond)
	apply := func(lines []string) {
		for _, line := range lines {
			ev, err := feed.Parse([]byte(line))
			if err != nil {
				t.Error(err)
				return
			}
			ev.Epoch = "1"
			streams.State.Apply(ev)
		}
	}
	apply(engine.Snapshot())
	engine.Now = second
	apply(engine.Step())
	if err := streams.State.Err(); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	t.Cleanup(func() { stop(); <-done; streams.Registry.CloseAll(1001, "") })
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			engine.Now = max(engine.Now, time.Now().UnixNano())
			apply(engine.Step())
			time.Sleep(2 * time.Millisecond)
		}
	}()
	return streams, json, sbe
}

func TestMarketStreams(t *testing.T) {
	_, json, sbe := spotGateway(t)
	for name, url := range map[string]string{
		"raw":          json + "/ws/btcusdt@aggTrade/btcusdt@bookTicker/btcusdt@depth@100ms",
		"microseconds": json + "/ws/btcusdt@depth@100ms?timeUnit=MICROSECOND",
		"combined":     json + "/stream?streams=btcusdt@depth@100ms/ethusdt@depth@100ms",
		"SBE":          sbe + "/ws/btcusdt@trade/btcusdt@bestBidAsk/btcusdt@depth",
		"combined SBE": sbe + "/stream?streams=btcusdt@depth/ethusdt@depth",
	} {
		t.Run(name, func(t *testing.T) {
			var out bytes.Buffer
			if code := run([]string{"-ws", url, "-subscribers", "3", "-warmup", "50ms", "-d", "600ms"}, &out, &out); code != 0 {
				t.Fatalf("exit %d\n%s", code, &out)
			}
			for _, want := range []string{
				`transport     market streams of the gateway\n`,
				`connections   3\n`,
				`messages    [1-9]\d* `,
				`depth gaps  0 of [1-9]\d* messages\n`,
				`latency     p50 [0-9.]+ms  p99 `, // not the milliseconds of another unit
				`total       3 clients, early closes 0\n`,
			} {
				if !regexp.MustCompile(want).Match(out.Bytes()) {
					t.Errorf("no %q in\n%s", want, &out)
				}
			}
		})
	}
}

func TestMarketStreamsEnd(t *testing.T) {
	streams, json, _ := spotGateway(t)
	go func() {
		for streams.Registry.Metrics()[0].Value < 2 {
			time.Sleep(time.Millisecond)
		}
		streams.Registry.CloseAll(1013, "too slow")
	}()
	var out bytes.Buffer
	if code := run([]string{"-ws", json + "/ws/btcusdt@trade", "-subscribers", "2", "-warmup", "0s", "-d", "300ms"}, &out, &out); code != 1 {
		t.Errorf("exit %d, want 1", code)
	}
	if want := "closed      2: code 1013 too slow\n"; !strings.Contains(out.String(), want) {
		t.Errorf("no %q in\n%s", want, &out)
	}
}

func TestDepthGap(t *testing.T) {
	at := time.UnixMilli(1_798_074_011_040)
	c := spotClient{books: map[string]int64{}}
	for _, msg := range []string{
		`{"e":"depthUpdate","E":1798074011040,"s":"BTCUSDT","U":11,"u":15,"b":[["1.0","2.0"]],"a":[]}`,
		`{"stream":"btcusdt@depth","data":{"e":"depthUpdate","E":1798074011040,"s":"BTCUSDT","U":16,"u":16,"b":[],"a":[]}}`,
		`{"e":"depthUpdate","E":1798074011040,"s":"ETHUSDT","U":90,"u":95,"b":[],"a":[]}`,
		`{"e":"depthUpdate","E":1798074011040,"s":"BTCUSDT","U":11,"u":16,"b":[],"a":[]}`, // of a slower stream
		`{"e":"depthUpdate","E":1798074011040,"s":"BTCUSDT","U":18,"u":20,"b":[],"a":[]}`, // 17 is missing
	} {
		c.add(websocket.MessageText, []byte(msg), at.Add(30*time.Millisecond))
	}
	if c.depths != 5 || c.gaps != 1 {
		t.Errorf("%d gaps in %d messages, want 1 in 5", c.gaps, c.depths)
	}
	if d := c.delays.quantile(0.5); d < 30*time.Millisecond || d > 33*time.Millisecond {
		t.Errorf("delay %v, want 30ms or up to 9%% more", d)
	}
}

func TestIsSpot(t *testing.T) {
	for url, want := range map[string]bool{
		"ws://h/ws": true, "ws://h/ws/btcusdt@trade": true, "ws://h/stream?streams=a": true,
		"ws://h/v1/ws": false, "ws://h/": false, "ws://h/wsx": false, "": false,
	} {
		if got := isSpot(url); got != want {
			t.Errorf("%q: %v", url, got)
		}
	}
}

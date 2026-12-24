package main

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gobwas/ws"

	"github.com/JayChoi1736/liquiflow/internal/fanout"
	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/spot"
	"github.com/JayChoi1736/liquiflow/internal/stats"
)

// A replay applies the output of an engine without a rate limit to the code of
// the gateway, and records every message that a client of all streams gets.
// Each action has the time that it would have at a given rate. Counts and
// sizes therefore depend only on the actions, not on the machine.

// begin is the time of the first action, a full second.
const begin = int64(1_798_113_600_000_000_000) // 2026-12-24 12:00:00 UTC

const (
	day        = 24 * time.Hour
	history    = 32*day + time.Hour // internal/stats keeps bars of a minute for 32 days
	sbePrefix  = "sbe:"             // an SBE stream has the name of a JSON stream with other messages
	jsonHead   = `{"stream":"`
	jsonMiddle = `","data":`
)

// message is one message for the clients of a stream.
type message struct {
	at     time.Duration // since begin
	stream string        // with sbePrefix for an SBE stream
	size   int           // of the payload, without the wrapper of a combined stream
}

// recording is what one replay has seen.
type recording struct {
	from, to time.Duration // the full seconds that count
	messages []message
	apply    []time.Duration // for each action, the time on the goroutine of the feed
	garbage  float64         // bytes allocated for one action
	all      float64         // bytes per second of every variant of every stream
	market   float64         // bytes of heap of the market data with a full history, without the journal of /v1
}

// engineRun is the output of an engine: its hello and the events of each order
// action.
type engineRun struct {
	hello   []byte
	symbols []string
	actions [][][]byte
}

// readRun splits the output of an engine. An action begins with an order event.
// The engine cancels the rest of a market order in the same action.
func readRun(r io.Reader) (run engineRun, err error) {
	lines := bufio.NewScanner(r)
	lines.Buffer(nil, 1<<20)
	open := false
	for lines.Scan() {
		line := slices.Clone(lines.Bytes())
		var ev struct {
			Type, Event string
			Symbols     []string
		}
		if err := json.Unmarshal(line, &ev); err != nil {
			return run, fmt.Errorf("event after %d actions: %w", len(run.actions), err)
		}
		if run.hello == nil {
			if ev.Type != feed.TypeHello {
				return run, errors.New("the recording does not begin with a hello")
			}
			run.hello, run.symbols = line, ev.Symbols
			continue
		}
		switch ev.Type {
		case feed.TypeHello, feed.TypeHeartbeat:
			return run, errors.New("the recording must be one run of an engine with --rate 0")
		case feed.TypeOrder:
			if !open || ev.Event == "accept" {
				run.actions = append(run.actions, nil)
				open = true
			}
		case feed.TypeLevel:
			open = false
		}
		n := len(run.actions) - 1
		if n < 0 {
			return run, fmt.Errorf("the first action begins with a %s event", ev.Type)
		}
		run.actions[n] = append(run.actions[n], line)
	}
	if err := lines.Err(); err != nil {
		return run, err
	}
	if len(run.actions) == 0 {
		return run, errors.New("the recording has no actions")
	}
	return run, nil
}

// gateway is the part of a gateway behind its feed.
type gateway struct {
	readers   []func(feed.Event)
	streams   *spot.Streams
	prev      map[string]int64 // the newest trade of each symbol
	json, sbe *http.Server
}

func newGateway() (*gateway, error) {
	o := fanout.DefaultOptions()
	o.FlushInterval, o.PingInterval, o.MaxQueueAge = 0, 0, 0 // a replay does not follow the clock
	s := &spot.Streams{Registry: fanout.New(o)}
	s.Stats, s.State = stats.New(s, market.Config{Source: market.SourceAny, Kafka: true}, nil)
	mux := http.NewServeMux()
	s.Handle(mux)
	g := &gateway{
		readers: []func(feed.Event){s.State.Apply},
		streams: s, prev: map[string]int64{},
		json: &http.Server{Handler: mux}, sbe: &http.Server{Handler: s.SBEHandler()},
	}
	for _, server := range []*http.Server{g.json, g.sbe} {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			g.stop()
			return nil, err
		}
		server.Addr = l.Addr().String()
		go func() { _ = server.Serve(l) }()
	}
	return g, nil
}

func (g *gateway) stop() {
	g.streams.Registry.CloseAll(ws.StatusGoingAway, "")
	_ = g.json.Close()
	_ = g.sbe.Close()
}

// apply applies one event as a gateway does.
func (g *gateway) apply(line []byte, at int64) error {
	var ev feed.Event
	for _, read := range g.readers {
		var err error
		if ev, err = feed.Parse(line); err != nil {
			return err
		}
		ev.Epoch, ev.Time, ev.Prev = "1", at, g.prev[ev.Sym]
		read(ev)
	}
	if ev.Type == feed.TypeTrade {
		g.prev[ev.Sym] = ev.TradeID
	}
	return nil
}

// fill gives the gateway a history of this length that ends at begin: one trade
// in each second of the last 25 hours, and one in each minute before.
func (g *gateway) fill(run engineRun, history time.Duration) error {
	h, err := feed.ParseHello(run.hello)
	if err != nil {
		return err
	}
	// The hello of an earlier run of the same engine.
	var hello map[string]json.RawMessage
	if err := json.Unmarshal(run.hello, &hello); err != nil {
		return err
	}
	id := h.IDBase - 1_000_000_000
	hello["run"], hello["id_base"], hello["last_id"] = json.RawMessage(`"0"`), fmt.Append(nil, id), fmt.Append(nil, id)
	line, err := json.Marshal(hello)
	if err != nil {
		return err
	}
	at := begin - int64(history)
	if err := g.apply(line, at); err != nil {
		return err
	}
	prices := run.prices()
	for seq := 0; at < begin; {
		step := time.Minute
		if at >= begin-int64(day+time.Hour) {
			step = time.Second
		}
		id++
		for _, sym := range run.symbols {
			seq += 2
			// The quantity is about that of all trades at the reference load.
			trade := fmt.Appendf(nil, `{"seq":%d,"type":"trade","sym":%q,"px":%d,"qty":%d,"aggressor":"buy","tid":%d,"aid":%d}`,
				seq-1, sym, prices[sym], 6400*int64(step/time.Second), id, id)
			level := fmt.Appendf(nil, `{"seq":%d,"type":"level","sym":%q,"u":%d,"bids":[],"asks":[]}`, seq, sym, id)
			if err := errors.Join(g.apply(trade, at), g.apply(level, at)); err != nil {
				return err
			}
		}
		at += int64(step)
	}
	return g.streams.State.Err()
}

// prices returns the first price of each symbol.
func (run engineRun) prices() map[string]int64 {
	prices := map[string]int64{}
	for _, events := range run.actions {
		for _, line := range events {
			var ev struct {
				Sym string
				Px  int64
			}
			if json.Unmarshal(line, &ev) == nil && ev.Px > 0 && prices[ev.Sym] == 0 {
				prices[ev.Sym] = ev.Px
			}
		}
		if len(prices) == len(run.symbols) {
			break
		}
	}
	return prices
}

// client is a connection that takes everything it gets.
type client struct {
	conn net.Conn
	pong chan error // an error is the end of the connection
	// name returns the stream of a message and the size of its payload. It is
	// nil if only the bytes count.
	name func(payload []byte) (stream string, size int)

	mu    sync.Mutex
	got   []message
	bytes int
}

func dial(url string, name func([]byte) (string, int)) (*client, error) {
	conn, br, _, err := ws.Dial(context.Background(), url)
	if err != nil {
		return nil, fmt.Errorf("%.60s: %w", url, err)
	}
	c := &client{conn: conn, name: name, pong: make(chan error, 1)}
	src := bufio.NewReaderSize(conn, 64<<10)
	if br != nil {
		src = br
	}
	go func() { c.pong <- c.read(src) }()
	return c, nil
}

func (c *client) read(src io.Reader) error {
	var payload []byte
	for {
		h, err := ws.ReadHeader(src)
		if err != nil {
			return err
		}
		payload = slices.Grow(payload[:0], int(h.Length))[:h.Length]
		if _, err := io.ReadFull(src, payload); err != nil {
			return err
		}
		switch h.OpCode {
		case ws.OpClose:
			return fmt.Errorf("the gateway closed the connection: %q", payload)
		case ws.OpPong:
			c.pong <- nil
			continue
		}
		c.mu.Lock()
		c.bytes += ws.HeaderSize(h) + len(payload)
		if c.name != nil {
			stream, size := c.name(payload)
			c.got = append(c.got, message{stream: stream, size: size})
		}
		c.mu.Unlock()
	}
}

var ping = ws.MustCompileFrame(ws.MaskFrame(ws.NewPingFrame(nil)))

// settle waits until the clients have everything that the gateway has
// published. The gateway answers a ping behind it.
func settle(clients []*client) error {
	for _, c := range clients {
		if _, err := c.conn.Write(ping); err != nil {
			return err
		}
	}
	for _, c := range clients {
		if err := <-c.pong; err != nil {
			return err
		}
	}
	return nil
}

// wrapped returns the stream of a message of a combined stream, and the size of
// the message without its wrapper.
func wrapped(payload []byte) (string, int) {
	head := payload[:min(len(payload), 100)]
	name, _, _ := strings.Cut(strings.TrimPrefix(string(head), jsonHead), jsonMiddle)
	return name, len(payload) - wrapperSize(name)
}

// wrapperSize is the number of bytes that a combined stream adds to a message.
func wrapperSize(stream string) int { return len(jsonHead) + len(stream) + len(jsonMiddle) + len("}") }

// sbeKinds are the streams of the templates of the SBE stream schema.
var sbeKinds = map[uint16]string{10000: "trade", 10001: "bestBidAsk", 10002: "depth20", 10003: "depth"}

// replay runs the actions at this rate, after a history of this length.
func replay(run engineRun, perSecond float64, history time.Duration) (*recording, error) {
	empty := liveHeap()
	g, err := newGateway()
	if err != nil {
		return nil, err
	}
	defer g.stop()
	if err := g.fill(run, history); err != nil {
		return nil, fmt.Errorf("the gateway is not ready: %w", err)
	}
	rec := &recording{market: liveHeap() - empty}
	// A gateway with -kafka reads the log again for /v1.
	g.readers = append(g.readers, hub.NewWithJournal(1, hub.DefaultJournalEvents, hub.DefaultJournalBytes).Publish)

	symbols := g.streams.State.Symbols()
	sbeStream := func(payload []byte) (string, int) {
		i := slices.IndexFunc(symbols, func(s *market.Symbol) bool { return strings.HasSuffix(string(payload), s.Name) })
		if len(payload) < 8 || i < 0 {
			return "unknown", len(payload)
		}
		kind := sbeKinds[binary.LittleEndian.Uint16(payload[2:])]
		return sbePrefix + strings.ToLower(symbols[i].Name) + "@" + kind, len(payload)
	}
	jsonNames, sbeNames := g.streams.Names()
	all := strings.Join(jsonNames, "/")
	query := url.Values{"streams": {all}}.Encode()
	var clients []*client
	for _, c := range []struct {
		url  string
		name func([]byte) (string, int)
	}{
		{g.json.Addr + "/stream?" + query, wrapped},
		{g.sbe.Addr + "/ws/" + strings.Join(sbeNames, "/"), sbeStream},
		// With these, the gateway encodes every variant of the JSON streams.
		{g.json.Addr + "/stream?timeUnit=MICROSECOND&" + query, nil},
		{g.json.Addr + "/ws/" + all, nil},
		{g.json.Addr + "/ws/" + all + "?timeUnit=MICROSECOND", nil},
	} {
		c, err := dial("ws://"+c.url, c.name)
		if err != nil {
			return nil, err
		}
		defer c.conn.Close()
		clients = append(clients, c)
	}
	if err := settle(clients); err != nil {
		return nil, err
	}

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if err := g.apply(run.hello, begin); err != nil {
		return nil, err
	}
	step := float64(time.Second) / perSecond
	named := clients[:2]
	for i, events := range run.actions {
		at := time.Duration(math.Round(float64(i) * step))
		start := time.Now()
		for j, line := range events {
			// The events of the engine are at least a microsecond apart, so
			// each trade has an SBE message of its own.
			if err := g.apply(line, begin+int64(at)+int64(j)*1000); err != nil {
				return nil, err
			}
		}
		rec.apply = append(rec.apply, time.Since(start))
		if err := settle(named); err != nil {
			return nil, err
		}
		for _, c := range named {
			c.mu.Lock()
			for _, m := range c.got {
				m.at = at
				rec.messages = append(rec.messages, m)
			}
			c.got = c.got[:0]
			c.mu.Unlock()
		}
	}
	runtime.ReadMemStats(&after)
	if err := settle(clients); err != nil {
		return nil, err
	}
	n := float64(len(run.actions))
	rec.garbage = float64(after.TotalAlloc-before.TotalAlloc) / n
	for _, c := range clients {
		c.mu.Lock()
		rec.all += float64(c.bytes) / (n / perSecond)
		c.mu.Unlock()
	}
	// The engine lays down its book in the first second.
	rec.from, rec.to = time.Second, time.Duration(n*step).Truncate(time.Second)
	if rec.to <= rec.from {
		return nil, errors.New("the recording has less than two seconds of actions")
	}
	return rec, nil
}

func liveHeap() float64 {
	runtime.GC()
	runtime.GC() // empties the sync.Pool victim caches
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return float64(m.HeapAlloc)
}

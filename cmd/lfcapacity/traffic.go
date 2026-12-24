package main

import (
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Load is what a client gets, per second and on average unless it says
// something else.
type Load struct {
	Name    string  `json:"name"`
	Streams string  `json:"streams"`
	Actions float64 `json:"actions"` // of the engine, for all symbols together

	Messages float64 `json:"messages"`
	Payload  float64 `json:"payload_bytes"`
	Header   float64 `json:"header_bytes"` // of the WebSocket frames
	Writes   float64 `json:"writes"`
	Packets  float64 `json:"packets"`
	// Each of these is the largest value of any second.
	BusiestMessages float64 `json:"busiest_messages"`
	BusiestWrites   float64 `json:"busiest_writes"`
	BusiestWire     float64 `json:"busiest_wire_bytes"`
	// Ready[n-1] is the shortest time in seconds in which n messages become ready,
	// up to one second, for all clients together. Each message goes to this share
	// of the clients.
	Ready spans   `json:"ready_ms"`
	Share float64 `json:"share"`
}

const (
	maxBatch     = 64   // frames in one write of internal/fanout
	segment      = 1448 // bytes in one packet: 1500 - IP 20 - TCP 32
	packetHeader = 66   // bytes: Ethernet 14, IP 20, TCP 32 with timestamps
)

func (l Load) wire() float64 { return l.Payload + l.Header + packetHeader*l.Packets }

// headerSize is the size of the header of a WebSocket frame from a server.
func headerSize(payload int) int {
	switch {
	case payload < 126:
		return 2
	case payload < 1<<16:
		return 4
	}
	return 10
}

// scenario is a load to calculate.
type scenario struct {
	name     string
	actions  float64 // per second
	streams  string  // of a client, separated by spaces; a name can end with *
	combined bool    // on /stream, which wraps each message
	others   string  // streams of two other groups of clients, each as large as this one
}

const (
	oneSymbol    = "btcusdt@aggTrade btcusdt@bookTicker btcusdt@depth@100ms"
	otherSymbols = "ethusdt@aggTrade ethusdt@bookTicker ethusdt@depth@100ms solusdt@aggTrade solusdt@bookTicker solusdt@depth@100ms"
)

// scenarios are the reference load of the design and changes of it.
var scenarios = []scenario{
	{"reference", 500, oneSymbol, false, ""},
	{"reference on /stream", 500, oneSymbol, true, ""},
	{"SBE", 500, "sbe:btcusdt@trade sbe:btcusdt@bestBidAsk sbe:btcusdt@depth", false, ""},
	{"clients split over 3 symbols", 500, oneSymbol, false, otherSymbols},
	{"3 symbols for each client", 500, oneSymbol + " " + otherSymbols, false, ""},
	{"all JSON streams of one symbol", 500, "btcusdt@*", false, ""},
	{"events x 2", 1000, oneSymbol, false, ""},
	{"events x 5", 2500, oneSymbol, false, ""},
	{"events x 10", 5000, oneSymbol, false, ""},
	{"3 symbols for each client, events x 5", 2500, oneSymbol + " " + otherSymbols, false, ""},
}

// has reports whether the stream is in the list.
func has(streams, stream string) bool {
	return slices.ContainsFunc(strings.Fields(streams), func(name string) bool {
		prefix, all := strings.CutSuffix(name, "*")
		return stream == name || all && strings.HasPrefix(stream, prefix)
	})
}

// load returns what a client of the scenario gets. The client takes every write
// at once, and the gateway writes to it as internal/fanout does.
func (r *recording) load(sc scenario, flush time.Duration) Load {
	l := Load{Name: sc.name, Streams: sc.streams, Actions: sc.actions, Share: 1}
	if sc.others != "" {
		l.Share = 1.0 / 3
	}
	type second struct{ messages, writes, wire float64 }
	seconds := make([]second, (r.to-r.from)/time.Second)
	counts := func(at time.Duration) bool { return at >= r.from && at < r.to }

	lastWrite, frames, bytes := -flush, 0, 0
	write := func(at time.Duration) {
		if counts(at) {
			packets := math.Ceil(float64(bytes) / segment)
			l.Writes++
			l.Packets += packets
			s := &seconds[(at-r.from)/time.Second]
			s.writes++
			s.wire += float64(bytes) + packetHeader*packets
		}
		lastWrite, frames, bytes = at, 0, 0
	}
	type receivers struct{ client, others bool }
	streams := map[string]receivers{}
	var ready []time.Duration
	for _, m := range r.messages {
		to, known := streams[m.stream]
		if !known {
			to = receivers{has(sc.streams, m.stream), has(sc.others, m.stream)}
			streams[m.stream] = to
		}
		if (to.client || to.others) && counts(m.at) {
			ready = append(ready, m.at)
		}
		if !to.client {
			continue
		}
		if frames > 0 && lastWrite+flush <= m.at {
			write(lastWrite + flush)
		}
		size := m.size
		if sc.combined {
			size += wrapperSize(m.stream)
		}
		frames++
		bytes += size + headerSize(size)
		// The messages of one action become ready one after the other. With
		// 10,000 clients the writer is awake before the second one is queued,
		// so the first one has a write of its own.
		if lastWrite+flush <= m.at || frames == maxBatch {
			write(m.at)
		}
		if !counts(m.at) {
			continue
		}
		l.Messages++
		l.Payload += float64(size)
		l.Header += float64(headerSize(size))
		seconds[(m.at-r.from)/time.Second].messages++
	}
	for _, sum := range []*float64{&l.Messages, &l.Payload, &l.Header, &l.Writes, &l.Packets} {
		*sum /= float64(len(seconds))
	}
	for _, s := range seconds {
		l.BusiestMessages = max(l.BusiestMessages, s.messages)
		l.BusiestWrites = max(l.BusiestWrites, s.writes)
		l.BusiestWire = max(l.BusiestWire, s.wire)
	}
	l.Ready = shortestSpans(ready)
	return l
}

// shortestSpans returns, for each number of messages, the shortest time from the
// first to the last of them.
func shortestSpans(times []time.Duration) (s spans) {
	for n := 1; n <= len(times); n++ {
		shortest := time.Duration(math.MaxInt64)
		for i := range times[n-1:] {
			shortest = min(shortest, times[i+n-1]-times[i])
		}
		if shortest > time.Second {
			break
		}
		s = append(s, shortest.Seconds())
	}
	return s
}

// spans are times in seconds. As text, they are in milliseconds.
type spans []float64

func (s spans) MarshalText() (text []byte, err error) {
	for i, v := range s {
		if i > 0 {
			text = append(text, ' ')
		}
		text = strconv.AppendFloat(text, math.Round(v*1e6)/1e3, 'f', -1, 64)
	}
	return text, nil
}

func (s *spans) UnmarshalText(text []byte) error {
	*s = nil
	for _, f := range strings.Fields(string(text)) {
		v, err := strconv.ParseFloat(f, 64)
		if err != nil {
			return err
		}
		*s = append(*s, v/1e3)
	}
	return nil
}

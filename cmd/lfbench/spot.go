package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

// isSpot reports whether the URL is that of the market streams, in JSON or SBE,
// and not /v1/ws.
func isSpot(address string) bool {
	u, err := url.Parse(address)
	return err == nil && (u.Path == "/stream" || strings.HasPrefix(u.Path+"/", "/ws/"))
}

// spotStats is what clients of the market streams have received.
type spotStats struct {
	messages, bytes uint64
	depths, gaps    uint64 // diff depth messages, and those that do not follow the one before
	delays          histogram
	early           uint64         // messages from the future, because the clocks differ
	closed          map[string]int // connections that ended early, by the reason
}

func (s *spotStats) merge(o *spotStats) {
	s.messages += o.messages
	s.bytes += o.bytes
	s.depths += o.depths
	s.gaps += o.gaps
	s.early += o.early
	for i, n := range o.delays {
		s.delays[i] += n
	}
	if s.closed == nil {
		s.closed = map[string]int{}
	}
	for reason, n := range o.closed {
		s.closed[reason] += n
	}
}

func (s *spotStats) report(out io.Writer, clients int, elapsed time.Duration) {
	sec := elapsed.Seconds()
	fmt.Fprintf(out, "messages    %d (%.0f/s, %.1f/s for each client)\n", s.messages, float64(s.messages)/sec, float64(s.messages)/sec/float64(clients))
	fmt.Fprintf(out, "payload     %.1f MB/s\n", float64(s.bytes)/sec/1e6)
	fmt.Fprintf(out, "depth gaps  %d of %d messages\n", s.gaps, s.depths)
	if n := s.delays.count(); n > 0 {
		fmt.Fprintf(out, "latency     p50 %v  p99 %v  p99.9 %v  max %v  (%d messages with an event time)\n",
			s.delays.quantile(0.5), s.delays.quantile(0.99), s.delays.quantile(0.999), s.delays.quantile(1), n)
	}
	if s.early > 0 {
		fmt.Fprintf(out, "WARNING: %d messages arrived before their event time. The clocks differ, so the latency is wrong.\n", s.early)
	}
	closed := 0
	for _, reason := range slices.Sorted(maps.Keys(s.closed)) {
		fmt.Fprintf(out, "closed      %d: %s\n", s.closed[reason], reason)
		closed += s.closed[reason]
	}
	fmt.Fprintf(out, "total       %d clients, early closes %d\n", clients, closed)
}

// histogram counts delays in buckets whose limits grow by a factor of 2^(1/8),
// so a quantile is at most 9% too high. 10,000 clients cannot keep every delay.
type histogram [160]uint32

const shortestDelay = 100 * time.Microsecond

func (h *histogram) add(d time.Duration) {
	i := 0
	if d > shortestDelay {
		i = int(math.Ceil(8 * math.Log2(float64(d)/float64(shortestDelay))))
	}
	h[min(i, len(h)-1)]++
}

func (h *histogram) count() (n uint64) {
	for _, c := range h {
		n += uint64(c)
	}
	return n
}

func (h *histogram) quantile(q float64) time.Duration {
	left := uint64(math.Ceil(q * float64(h.count())))
	for i, c := range h {
		if uint64(c) >= left {
			d := time.Duration(float64(shortestDelay) * math.Exp2(float64(i)/8))
			return d.Round(10 * time.Microsecond)
		}
		left -= uint64(c)
	}
	return 0
}

// spotClient reads the messages of one connection.
type spotClient struct {
	spotStats
	books map[string]int64 // the last update of each symbol
}

func (c *spotClient) add(typ websocket.MessageType, msg []byte, now time.Time) {
	c.messages++
	c.bytes += uint64(len(msg))
	var micros int64
	if typ == websocket.MessageBinary {
		micros = c.sbe(msg)
	} else {
		micros = c.json(msg)
	}
	if micros > 0 {
		d := now.Sub(time.UnixMicro(micros))
		if d < 0 {
			c.early++
		}
		c.delays.add(d)
	}
}

// depthUpdate is a message of a diff depth stream, or the wrapper around it.
type depthUpdate struct {
	Symbol string       `json:"s"`
	First  int64        `json:"U"`
	Last   int64        `json:"u"`
	Data   *depthUpdate `json:"data"`
}

// json returns the event time in microseconds, 0 if the message has none, like
// those of @bookTicker and of partial depth.
func (c *spotClient) json(msg []byte) int64 {
	if bytes.Contains(msg[:min(len(msg), 100)], []byte(`"e":"depthUpdate"`)) {
		var d depthUpdate
		if json.Unmarshal(msg, &d) == nil {
			if d.Data != nil {
				d = *d.Data
			}
			c.depth(d.Symbol, d.First, d.Last)
		}
	}
	_, rest, ok := bytes.Cut(msg, []byte(`"E":`))
	if !ok {
		return 0
	}
	t, _, _ := parseUint(rest)
	if t < 1e14 { // milliseconds; microseconds only with timeUnit=MICROSECOND
		t *= 1000
	}
	return int64(t)
}

// sbe does the same for the messages of the SBE stream schema. After a header
// of 8 bytes, each of them begins with the event time in microseconds.
func (c *spotClient) sbe(msg []byte) int64 {
	if len(msg) < 16 {
		return 0
	}
	field := func(i int) int64 { return int64(binary.LittleEndian.Uint64(msg[8+8*i:])) }
	const diffDepth = 10003
	if binary.LittleEndian.Uint16(msg[2:]) == diffDepth && len(msg) >= 32 {
		// The symbol is at the end, behind its length. That is smaller than
		// any letter, so the first match is the length.
		n := 1
		for n < len(msg)-32 && int(msg[len(msg)-n-1]) != n {
			n++
		}
		c.depth(string(msg[len(msg)-n:]), field(1), field(2))
	}
	return field(0)
}

// depth checks that an update continues the one before. A client with two
// speeds of one symbol gets some updates twice, which is no gap.
func (c *spotClient) depth(symbol string, first, last int64) {
	c.depths++
	before, ok := c.books[symbol]
	if ok && first > before+1 {
		c.gaps++
	}
	c.books[symbol] = max(before, last)
}

// runSpot opens the connections one after the other and reads each one from the
// start, because the gateway closes a client that does not read. The
// measurement begins when all of them are open and the warmup is over.
func runSpot(parent context.Context, address string, clients int, warmup, duration time.Duration) (*spotStats, error) {
	if clients < 1 || warmup < 0 || duration <= 0 {
		return nil, errors.New("subscribers must be positive, warmup nonnegative and duration positive")
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	var from atomic.Int64 // Unix nanoseconds of the start of the measurement
	from.Store(math.MaxInt64)
	results := make([]spotClient, clients)
	var wg sync.WaitGroup
	fail := func(i int, err error) (*spotStats, error) {
		cancel()
		wg.Wait()
		return nil, fmt.Errorf("client %d: %w", i+1, err)
	}
	for i := range results {
		dial, stop := context.WithTimeout(ctx, 10*time.Second)
		conn, _, err := websocket.Dial(dial, address, nil)
		stop()
		if err != nil {
			return fail(i, err)
		}
		conn.SetReadLimit(1 << 20)
		wg.Go(func() {
			defer conn.CloseNow()
			c := &results[i]
			c.books = map[string]int64{}
			for {
				typ, msg, err := conn.Read(ctx)
				if err != nil {
					if ctx.Err() == nil {
						c.closed = map[string]int{closeReason(err): 1}
					}
					return
				}
				if now := time.Now(); now.UnixNano() >= from.Load() {
					c.add(typ, msg, now)
				}
			}
		})
	}
	from.Store(time.Now().Add(warmup).UnixNano())
	select {
	case <-time.After(warmup + duration):
	case <-parent.Done():
		cancel()
		wg.Wait()
		return nil, parent.Err()
	}
	cancel()
	wg.Wait()
	sum := &spotStats{}
	for i := range results {
		sum.merge(&results[i].spotStats)
	}
	return sum, nil
}

// closeReason leaves out what differs between the connections.
func closeReason(err error) string {
	var closed websocket.CloseError
	if errors.As(err, &closed) {
		return fmt.Sprintf("code %d %s", closed.Code, cmp.Or(closed.Reason, "without a reason"))
	}
	return "without a close frame"
}

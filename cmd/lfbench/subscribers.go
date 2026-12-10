package main

import (
	"context"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// subscriberResult keeps each connection's measurement separate. A close is
// unexpected only when the peer terminates before the planned measurement end.
type subscriberResult struct {
	stats
	closed      bool
	closeReason string
	// measured is how long this subscriber was in the measurement window:
	// the full duration, or less if it closed early.
	measured time.Duration
}

// earlyCloses counts subscribers that the peer closed before the window ended.
func earlyCloses(results []subscriberResult) int {
	n := 0
	for i := range results {
		if results[i].closed {
			n++
		}
	}
	return n
}

func reportSubscribers(out io.Writer, results []subscriberResult) {
	var events uint64
	var worstP99 time.Duration
	for i := range results {
		r := &results[i]
		fmt.Fprintf(out, "subscriber %d\n", i+1)
		if r.measured > 0 {
			r.stats.report(out, r.measured)
		}
		fmt.Fprintf(out, "closed      %t\n", r.closed)
		if r.closed {
			fmt.Fprintf(out, "close error %s (after %v of measurement)\n", r.closeReason, r.measured)
		}
		events += r.events
		if p := r.p99(); p > worstP99 {
			worstP99 = p
		}
	}
	var sec, rate float64
	for i := range results {
		sec = max(sec, results[i].measured.Seconds())
	}
	if sec > 0 {
		rate = float64(events) / sec
	}
	fmt.Fprintf(out, "total       %d subscribers, %d events (%.0f/s), worst p99 %v, early closes %d/%d\n",
		len(results), events, rate, worstP99, earlyCloses(results), len(results))
}

func runSubscribers(parent context.Context, url string, count int, warmup, duration time.Duration) ([]subscriberResult, error) {
	if count < 1 || warmup < 0 || duration <= 0 {
		return nil, fmt.Errorf("subscribers must be positive, warmup nonnegative and duration positive")
	}
	connections := make([]*websocket.Conn, 0, count)
	// Establish every subscriber before starting the common measurement clock.
	for i := 0; i < count; i++ {
		dctx, cancelDial := context.WithTimeout(parent, 10*time.Second)
		c, _, err := websocket.Dial(dctx, url, nil)
		cancelDial()
		if err != nil {
			for _, opened := range connections {
				opened.CloseNow()
			}
			return nil, fmt.Errorf("subscriber %d dial: %w", i+1, err)
		}
		c.SetReadLimit(1 << 20)
		connections = append(connections, c)
	}
	start := time.Now()
	measureFrom := start.Add(warmup)
	end := measureFrom.Add(duration)
	ctx, cancel := context.WithDeadline(parent, end)
	defer cancel()
	results := make([]subscriberResult, count)
	var wg sync.WaitGroup
	for i, c := range connections {
		wg.Add(1)
		go func(i int, c *websocket.Conn) {
			defer wg.Done()
			defer c.CloseNow()
			result := &results[i]
			for {
				_, line, err := c.Read(ctx)
				now := time.Now()
				if err != nil {
					result.measured = duration
					if now.Before(end) && ctx.Err() == nil {
						result.closed = true
						result.closeReason = err.Error()
						result.measured = max(0, now.Sub(measureFrom))
					}
					return
				}
				if !now.Before(measureFrom) {
					result.add(line, now.UnixNano())
				} else if h, ok := parseHeader(line); ok {
					result.lastSeq = h.Seq
				}
			}
		}(i, c)
	}
	wg.Wait()
	if err := parent.Err(); err != nil {
		return results, err
	}
	return results, nil
}

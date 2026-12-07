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
}

func reportSubscribers(out io.Writer, results []subscriberResult, duration time.Duration) {
	closes := 0
	for i := range results {
		r := &results[i]
		fmt.Fprintf(out, "subscriber %d\n", i+1)
		r.stats.report(out, duration)
		fmt.Fprintf(out, "closed      %t\n", r.closed)
		if r.closed {
			closes++
			fmt.Fprintf(out, "close error %s\n", r.closeReason)
		}
	}
	fmt.Fprintf(out, "early closes %d/%d\n", closes, len(results))
}

func runSubscribers(parent context.Context, url string, count int, warmup, duration time.Duration) ([]subscriberResult, error) {
	if count < 1 || warmup < 0 || duration <= 0 {
		return nil, fmt.Errorf("subscribers must be positive, warmup nonnegative and duration positive")
	}
	connections := make([]*websocket.Conn, 0, count)
	// Establish every subscriber before starting the common measurement clock.
	for i := 0; i < count; i++ {
		c, _, err := websocket.Dial(parent, url, nil)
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
					if now.Before(end) && ctx.Err() == nil {
						result.closed = true
						result.closeReason = err.Error()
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

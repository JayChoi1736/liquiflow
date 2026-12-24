// Command local-book keeps the order book of one symbol from the depth stream
// of the spot market data API. It follows the procedure under "How to manage a
// local order book correctly" in
// https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md
// and starts again with a new connection and a new snapshot whenever the
// connection ends or an update is missing.
//
//	go run ./examples/local-book -ws ws://localhost:8080 -rest http://localhost:8080 -symbol BTCUSDT
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/coder/websocket"
)

const (
	minBackoff = 250 * time.Millisecond
	maxBackoff = 5 * time.Second
	buffered   = 1024 // updates that wait while the snapshot is on its way
)

// client keeps the book of one symbol.
type client struct {
	ws, rest string // base URLs
	symbol   string
	onBook   func(*book) // called after each update; must not keep the book
}

func main() {
	ws := flag.String("ws", "ws://localhost:8080", "base URL of the streams")
	rest := flag.String("rest", "http://localhost:8080", "base URL of the REST API")
	symbol := flag.String("symbol", "BTCUSDT", "symbol")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	var printed time.Time
	c := client{ws: *ws, rest: *rest, symbol: *symbol, onBook: func(b *book) {
		if time.Since(printed) < time.Second {
			return
		}
		printed = time.Now()
		bid, ask := b.best()
		fmt.Printf("update %d: %d bids, best %s (%s); %d asks, best %s (%s)\n",
			b.id, len(b.bids), bid, b.bids[bid], len(b.asks), ask, b.asks[ask])
	}}
	c.run(ctx)
}

// run keeps the book until ctx ends.
func (c *client) run(ctx context.Context) {
	backoff := minBackoff
	for {
		began := time.Now()
		err := c.follow(ctx)
		if ctx.Err() != nil {
			return
		}
		if time.Since(began) > maxBackoff {
			backoff = minBackoff
		}
		log.Printf("the book is dropped: %v; starting again in %v", err, backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, maxBackoff)
	}
}

// follow keeps the book for one connection. It returns why it had to stop. The
// numbers are the steps of the documented procedure.
func (c *client) follow(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// 1. Open the stream.
	conn, _, err := websocket.Dial(ctx, c.ws+"/ws/"+strings.ToLower(c.symbol)+"@depth@100ms", nil)
	if err != nil {
		return err
	}
	defer conn.CloseNow()
	conn.SetReadLimit(16 << 20) // after a break of the feed, one update can replace the whole book

	// 2. Buffer the updates, and note the first ID of the first one.
	updates := make(chan update, buffered)
	ended := make(chan error, 1)
	go func() {
		defer close(updates)
		ended <- receive(ctx, conn, updates)
	}()
	u, ok := <-updates
	if !ok {
		return <-ended
	}

	// 3 and 4. Get a snapshot that is not older than the first update.
	s, err := c.snapshot(ctx)
	for ; err == nil && s.LastUpdateID < u.FirstID; s, err = c.snapshot(ctx) {
		select {
		case err := <-ended:
			return err
		case <-time.After(minBackoff):
		}
	}
	if err != nil {
		return err
	}

	// 5 to 7. Apply the updates that the snapshot does not contain, the
	// buffered ones and all that follow.
	for b := newBook(s); ok; u, ok = <-updates {
		if err := b.apply(u); err != nil {
			return fmt.Errorf("%w: the book has %d, the next update begins with %d", err, b.id, u.FirstID)
		}
		c.onBook(b)
	}
	return <-ended
}

// receive passes the updates on until the connection ends. The library answers
// the pings of the server meanwhile.
func receive(ctx context.Context, conn *websocket.Conn, updates chan<- update) error {
	for {
		_, msg, err := conn.Read(ctx)
		if err != nil {
			return err
		}
		var u update
		if err := json.Unmarshal(msg, &u); err != nil {
			return err
		}
		switch u.Type {
		case "depthUpdate":
		case "serverShutdown":
			return errors.New("the server shuts down")
		default:
			return fmt.Errorf("unexpected message: %.200s", msg)
		}
		select {
		case updates <- u:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (c *client) snapshot(ctx context.Context) (s snapshot, err error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	q := url.Values{"symbol": {c.symbol}, "limit": {"5000"}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.rest+"/api/v3/depth?"+q.Encode(), nil)
	if err != nil {
		return s, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return s, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return s, fmt.Errorf("the snapshot failed: %s", resp.Status)
	}
	err = json.NewDecoder(resp.Body).Decode(&s)
	return s, err
}

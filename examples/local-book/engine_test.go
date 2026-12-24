package main

import (
	"cmp"
	"context"
	"log"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

// TestRealEngine compares the book of the client with that of a running
// engine. Restart the engine or change the gateway meanwhile.
//
// LIQUIFLOW_SPOT_URL is the base URL of the gateway or of a load balancer, for
// example http://127.0.0.1:8080. LIQUIFLOW_ENGINE_ADDR is the address of the
// engine, which must accept several consumers. LIQUIFLOW_FOR is the duration.
func TestRealEngine(t *testing.T) {
	base, engine := os.Getenv("LIQUIFLOW_SPOT_URL"), os.Getenv("LIQUIFLOW_ENGINE_ADDR")
	if base == "" || engine == "" {
		t.Skip("set LIQUIFLOW_SPOT_URL and LIQUIFLOW_ENGINE_ADDR to run it")
	}
	duration, err := time.ParseDuration(cmp.Or(os.Getenv("LIQUIFLOW_FOR"), "30s"))
	if err != nil {
		t.Fatal(err)
	}
	log.SetOutput(os.Stderr)

	const sym = "BTC-USD"
	var (
		mu    sync.Mutex
		truth = map[int64]string{} // books of the engine, by update ID
		c     = client{ws: "ws" + strings.TrimPrefix(base, "http"), rest: base, symbol: "BTCUSDT"}
		mine  = map[int64]string{} // books of the client that have not been compared
		runs  []string
	)
	ctx, stop := context.WithTimeout(t.Context(), duration)
	defer stop()
	c.onBook = func(b *book) {
		mu.Lock()
		defer mu.Unlock()
		mine[b.id] = text(b.bids, b.asks)
	}
	var b *feed.Book
	var decimals feed.Instrument
	emit := func(ev feed.Event) {
		switch {
		case ev.Type == feed.TypeHello:
			h, err := feed.ParseHello(ev.Raw)
			if err != nil {
				t.Error(err)
			}
			for _, i := range h.Instruments {
				if i.Sym == sym {
					decimals = i
				}
			}
			runs = append(runs, h.Run)
			return
		case ev.Sym != sym:
			return
		case ev.Type == feed.TypeBook:
			b, _ = feed.ParseBook(ev)
		case ev.Type != feed.TypeLevel || b == nil:
			return
		default:
			if err := b.Apply(ev); err != nil {
				t.Error(err)
			}
		}
		mu.Lock()
		defer mu.Unlock()
		truth[b.U] = text(decimalSide(b.Bids, decimals.PxDec, decimals.QtyDec), decimalSide(b.Asks, decimals.PxDec, decimals.QtyDec))
	}

	var running sync.WaitGroup
	running.Go(func() { c.run(ctx) })
	running.Go(func() { _ = (&feed.Remote{Addr: engine}).Run(ctx, emit) })
	running.Wait()

	equal := 0
	for id, got := range mine {
		switch want, known := truth[id]; {
		case !known: // from before this test has read the engine
		case got != want:
			t.Errorf("book %d of the client is\n %s\nand that of the engine\n %s", id, got, want)
		default:
			equal++
		}
	}
	if equal < 10 || len(mine)-equal > 10 {
		t.Errorf("only %d of %d books could be compared", equal, len(mine))
	}
	t.Logf("%d of %d books are equal, engine runs %v", equal, len(mine), runs)
}

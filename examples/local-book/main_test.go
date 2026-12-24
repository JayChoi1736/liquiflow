package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/JayChoi1736/liquiflow/internal/fanout"
	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/feed/feedtest"
	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/spot"
)

func TestMain(m *testing.M) {
	slog.SetDefault(slog.New(slog.DiscardHandler))
	log.SetOutput(io.Discard)
	os.Exit(m.Run())
}

func TestApply(t *testing.T) {
	b := newBook(snapshot{LastUpdateID: 160, Bids: []level{{"9.00", "1.0"}, {"10.00", "2.0"}}, Asks: []level{{"11.00", "3.0"}}})
	for _, u := range []update{
		{FirstID: 150, LastID: 160, Bids: []level{{"10.00", "7.0"}}}, // is in the snapshot
		{FirstID: 155, LastID: 162, Bids: []level{{"10.00", "0.0"}}, Asks: []level{{"11.00", "4.0"}, {"9.50", "0.5"}}},
		{FirstID: 163, LastID: 163, Asks: []level{{"12.00", "0.0"}}}, // removes nothing
	} {
		if err := b.apply(u); err != nil {
			t.Fatal(err)
		}
	}
	if got, want := text(b.bids, b.asks), "9.00 1.0|11.00 4.0,9.50 0.5"; got != want || b.id != 163 {
		t.Fatalf("book %d is %s, want %s", b.id, got, want)
	}
	if bid, ask := b.best(); bid != "9.00" || ask != "9.50" {
		t.Fatalf("best prices %s and %s", bid, ask)
	}
	if err := b.apply(update{FirstID: 165, LastID: 166}); !errors.Is(err, errGap) {
		t.Fatalf("update 164 is missing, but the error is %v", err)
	}
}

func text(bids, asks map[string]string) string {
	side := func(levels map[string]string) string {
		var out []string
		for _, px := range slices.Sorted(maps.Keys(levels)) {
			out = append(out, px+" "+levels[px])
		}
		return strings.Join(out, ",")
	}
	return side(bids) + "|" + side(asks)
}

// exchange has an engine, the gateways that follow it, and a client that
// reaches them through one address. Every book of the client is compared with
// the one that the engine had after the same update.
type exchange struct {
	*testing.T
	engine   *feedtest.Engine
	epoch    int
	gateways []*gateway

	target atomic.Pointer[gateway] // where the address leads
	opened atomic.Int32            // connections of the client
	drop   atomic.Bool             // the next update does not reach the client

	mu       sync.Mutex
	books    map[int64]string // of the engine, by update ID
	compared int
	last     int64 // update ID of the client's book
}

type gateway struct {
	*httptest.Server
	state   *market.State
	streams *spot.Streams
}

func newExchange(t *testing.T, kafka bool, gateways int) *exchange {
	x := &exchange{T: t, books: map[int64]string{}}
	for range gateways {
		g := &gateway{streams: &spot.Streams{Registry: fanout.New(fanout.DefaultOptions()), MaxMessages: 5}}
		g.state = market.NewState(g.streams, market.Config{Source: market.SourceAny, Kafka: kafka})
		g.streams.State = g.state
		mux := http.NewServeMux()
		g.streams.Handle(mux)
		mux.HandleFunc("GET /api/v3/depth", g.depth)
		g.Server = httptest.NewServer(mux)
		t.Cleanup(g.Close)
		x.gateways = append(x.gateways, g)
	}
	x.target.Store(x.gateways[0])
	x.start(1_798_074_011_526_000)

	address := httptest.NewServer(x)
	ctx, stop := context.WithCancel(t.Context())
	c := client{ws: address.URL, rest: address.URL, symbol: "BTCUSDT", onBook: x.compare}
	var running sync.WaitGroup
	running.Go(func() { c.run(ctx) })
	t.Cleanup(func() {
		stop()
		running.Wait()
		address.CloseClientConnections()
		address.Close()
	})
	return x
}

// depth serves the snapshot from the state behind the streams.
func (g *gateway) depth(w http.ResponseWriter, r *http.Request) {
	err := g.state.Sync(r.Context())
	for _, sym := range g.state.Symbols() {
		if err != nil || sym.Name != r.FormValue("symbol") {
			continue
		}
		limit, _ := strconv.Atoi(r.FormValue("limit"))
		u, bids, asks, err := g.state.Depth(sym, limit)
		if err != nil {
			break
		}
		levels := func(side []market.Level) (out []level) {
			for _, l := range side {
				out = append(out, level{decimal(l.Px, sym.PxDec), decimal(l.Qty, sym.QtyDec)})
			}
			return out
		}
		_ = json.NewEncoder(w).Encode(snapshot{u, levels(bids), levels(asks)})
		return
	}
	http.Error(w, "", http.StatusServiceUnavailable)
}

func decimal(v int64, dec int) string { return string(market.AppendDecimal(nil, v, dec)) }

// decimalSide writes one side of a book of the engine as the API does.
func decimalSide(levels map[int64]int64, pxDec, qtyDec int) map[string]string {
	out := map[string]string{}
	for px, qty := range levels {
		out[decimal(px, pxDec)] = decimal(qty, qtyDec)
	}
	return out
}

// ServeHTTP is the address of the client. It passes requests on to the target.
func (x *exchange) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g := x.target.Load()
	if !strings.HasPrefix(r.URL.Path, "/ws") {
		g.Config.Handler.ServeHTTP(w, r)
		return
	}
	up, _, err := websocket.Dial(x.Context(), g.URL+r.URL.Path, nil)
	if err != nil {
		http.Error(w, "", http.StatusServiceUnavailable)
		return
	}
	defer up.CloseNow()
	down, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer down.CloseNow()
	x.opened.Add(1)
	ctx := down.CloseRead(x.Context())
	for {
		typ, msg, err := up.Read(ctx)
		if err != nil {
			down.Close(websocket.CloseStatus(err), "")
			return
		}
		if x.drop.CompareAndSwap(true, false) {
			continue
		}
		if down.Write(ctx, typ, msg) != nil {
			return
		}
	}
}

// start runs a new engine process and connects the gateways to it.
func (x *exchange) start(idBase int64) {
	now := idBase * 1000
	if x.engine != nil {
		now = max(now, x.engine.Now)
	}
	x.engine = feedtest.New(uint64(idBase), idBase, "BTC-USD", "ETH-USD")
	x.engine.Now = now
	x.saw()
	x.connect()
}

// connect begins a new epoch with a snapshot of the engine.
func (x *exchange) connect() {
	x.epoch++
	x.apply(x.engine.Snapshot())
}

func (x *exchange) apply(lines []string) {
	for _, line := range lines {
		ev, err := feed.Parse([]byte(line))
		if err != nil {
			x.Fatal(err)
		}
		ev.Epoch = fmt.Sprintf("%08d", x.epoch)
		for _, g := range x.gateways {
			g.state.Apply(ev)
		}
	}
}

// step lets the engine handle one order. Its time runs faster than the clock.
func (x *exchange) step() []string {
	x.engine.Now += int64(5 * time.Millisecond)
	defer x.saw()
	return x.engine.Step()
}

// saw keeps the present book of the engine.
func (x *exchange) saw() {
	b := x.engine.Books["BTC-USD"]
	x.mu.Lock()
	defer x.mu.Unlock()
	x.books[b.U] = text(decimalSide(b.Bids, 2, 3), decimalSide(b.Asks, 2, 3))
}

func (x *exchange) compare(b *book) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if want := x.books[b.id]; text(b.bids, b.asks) != want {
		x.Errorf("book %d of the client is\n %s\nand that of the engine\n %s", b.id, text(b.bids, b.asks), want)
	}
	x.compared++
	x.last = b.id
}

// follow lets the market run until the client has had the connection number
// opened and 20 right books after the update ID from.
func (x *exchange) follow(what string, opened int32, from int64) {
	x.Helper()
	right := func() (n int, last int64) {
		x.mu.Lock()
		defer x.mu.Unlock()
		return x.compared, x.last
	}
	before, last := right()
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Microsecond) {
		x.apply(x.step())
		n, u := right()
		if x.opened.Load() < opened || u <= from {
			before = n
		}
		if n >= before+20 {
			x.Logf("%s: %d right books, update %d to %d, connection %d", what, n, last, u, x.opened.Load())
			break
		}
		if x.Failed() || time.Now().After(deadline) {
			x.Fatalf("%s: %d books, update %d, connection %d", what, n, u, x.opened.Load())
		}
	}
	if n := x.opened.Load(); n != opened {
		x.Fatalf("%s: the client has opened %d connections, want %d", what, n, opened)
	}
}

func TestOneGateway(t *testing.T) {
	x := newExchange(t, false, 1)
	x.follow("start", 1, 0)

	x.drop.Store(true)
	x.follow("a lost update", 2, x.engine.Books["BTC-USD"].U)

	x.gateways[0].state.Disconnected()
	x.start(x.engine.LastID() + 1000)
	x.follow("a restart of the engine", 3, x.engine.IDBase)
}

func TestTwoGateways(t *testing.T) {
	x := newExchange(t, true, 2)
	x.follow("start", 1, 0)

	// Nobody records what the engine does while lfbridge is away.
	for range 50 {
		x.step()
	}
	x.connect()
	x.follow("a restart of the bridge", 1, x.engine.Books["BTC-USD"].U)
	x.start(x.engine.LastID() + 1000)
	x.follow("a restart of the engine", 1, x.engine.IDBase)

	first := x.gateways[0]
	x.target.Store(x.gateways[1])
	var stopping sync.WaitGroup
	stopping.Go(func() { first.streams.Drain(t.Context(), 0, 100*time.Millisecond) })
	x.follow("a move to the other gateway", 2, x.engine.Books["BTC-USD"].U)
	stopping.Wait()
}

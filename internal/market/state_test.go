package market

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/feed/feedtest"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
)

// client follows the documented procedure for a local book on @depth@100ms.
type client struct {
	u    int64
	book *feed.Book
}

func (c *client) apply(t *testing.T, b batch) {
	t.Helper()
	if b.u <= c.u {
		return
	}
	if b.first > c.u+1 {
		t.Fatalf("the client has missed updates: its book is at %d, the batch begins at %d", c.u, b.first)
	}
	for px, qty := range b.bids {
		if c.book.Bids[px] = qty; qty == 0 {
			delete(c.book.Bids, px)
		}
	}
	for px, qty := range b.asks {
		if c.book.Asks[px] = qty; qty == 0 {
			delete(c.book.Asks, px)
		}
	}
	c.u = b.u
}

// gateway is a State that reads a log from a checkpoint or from its start.
type gateway struct {
	*State
	tap    *tap
	serves int                // offset of the first event after which it serves, -1 before
	client map[string]*client // by feed name, connected at that moment
	seen   map[string]int64   // u of the last book that was compared
}

func newGateway() *gateway {
	l := newTap()
	return &gateway{State: kafkaState(l), tap: l, serves: -1, client: map[string]*client{}, seen: map[string]int64{}}
}

// follow applies the event at offset and compares every answer with the log.
func (g *gateway) follow(t *testing.T, r *recorder, offset int) {
	t.Helper()
	g.tap.offset = offset
	g.Apply(r.events[offset])
	if g.serves < 0 {
		if g.Err() != nil {
			return
		}
		g.serves = offset
	}
	if g.Err() != nil {
		t.Fatalf("offset %d: the gateway stops serving: %v", offset, g.Err())
	}
	for _, sym := range g.Symbols() {
		u, best, err := g.BBO(sym)
		if err != nil {
			t.Fatalf("offset %d: %v", offset, err)
		}
		if g.seen[sym.Feed] != u { // else the book is the one that was compared before
			g.seen[sym.Feed] = u
			now, text := depth(t, g.State, sym)
			if want := r.books[sym.Feed][u]; now != u || text != want {
				t.Fatalf("offset %d: book %d of %s\n got %s\nwant %s", offset, u, sym.Name, text, want)
			}
			if fmt.Sprint(best) != bestOf(t, text) {
				t.Fatalf("offset %d: best prices %+v of %s in %s", offset, best, sym.Name, text)
			}
		}
		c := g.client[sym.Feed]
		if c == nil {
			b := feed.NewBook(0)
			_, bids, asks, _ := g.Depth(sym, all)
			for _, l := range bids {
				b.Bids[l.Px] = l.Qty
			}
			for _, l := range asks {
				b.Asks[l.Px] = l.Qty
			}
			g.client[sym.Feed] = &client{u: u, book: b}
			continue
		}
		for _, b := range g.tap.batches[offset] {
			if b.window != 100*time.Millisecond || b.sym != sym.Feed {
				continue
			}
			c.apply(t, b)
			if got, want := string(c.book.AppendLevels(nil)), r.books[sym.Feed][c.u]; got != want {
				t.Fatalf("offset %d: the client's book %d of %s\n got %s\nwant %s", offset, c.u, sym.Name, got, want)
			}
		}
	}
}

func bestOf(t *testing.T, text string) string {
	t.Helper()
	ev, err := feed.Parse([]byte(`{"type":"book",` + text + `}`))
	if err != nil {
		t.Fatal(err)
	}
	l, err := feed.ParseLevels(ev, feed.TypeBook)
	if err != nil {
		t.Fatal(err)
	}
	b := book{bids: levels(l.Bids), asks: levels(l.Asks)}
	return fmt.Sprint(b.best())
}

// recorded returns the trades of the log whose action has ended after offset,
// and the ID of each one whose predecessor is missing in the log.
func (r *recorder) recorded(sym string, offset int) (trades []Trade, broken map[int64]bool) {
	broken = map[int64]bool{}
	var open []Trade
	for _, ev := range r.events[:offset+1] {
		switch {
		case ev.Type == feed.TypeTrade && ev.Sym == sym:
			open = append(open, Trade{ID: ev.TradeID, AggID: ev.AggID, Prev: ev.Prev, Time: ev.Time})
		case ev.Type == feed.TypeLevel && ev.Sym == sym, ev.Type == feed.TypeHello, ev.Type == feed.TypeDisconnect:
			for _, tr := range open {
				if n := len(trades); n > 0 && trades[n-1].ID != tr.Prev {
					broken[tr.ID] = true
				}
				trades = append(trades, tr)
			}
			open = nil
		}
	}
	return trades, broken
}

// checkTrades asks for random pages. An answer must have every recorded trade
// of its range, or there is none.
func (g *gateway) checkTrades(t *testing.T, r *recorder, offset int, rng *rand.Rand) (answers, refusals int) {
	t.Helper()
	for _, sym := range g.Symbols() {
		trades, broken := r.recorded(sym.Feed, offset)
		var aggs []AggTrade
		cut := map[int64]bool{} // aggregates that can lack a trade
		for _, tr := range trades {
			aggs = tr.addTo(aggs)
			cut[tr.AggID] = cut[tr.AggID] || broken[tr.ID]
		}
		if last, ok, err := g.LastTrade(sym); err == nil {
			if ok != (len(trades) > 0) || ok && last.ID != trades[len(trades)-1].ID {
				t.Fatalf("offset %d: last trade of %s is %d, %v", offset, sym.Name, last.ID, ok)
			}
		}
		for range 6 {
			q := Range{Limit: 1 + rng.IntN(40), FromID: -1, Start: -1, End: -1}
			if n := len(trades); n > 0 {
				some := trades[rng.IntN(n)]
				switch rng.IntN(5) {
				case 0:
					q.FromID = some.ID - rng.Int64N(3)
				case 1:
					q.FromID = some.AggID - rng.Int64N(3)
				case 2:
					q.Start = some.Time - rng.Int64N(2)
				case 3:
					q.Start, q.End = some.Time, some.Time+rng.Int64N(int64(50*time.Millisecond))
				}
			}
			if p, err := g.Trades(sym, q); errors.Is(err, ErrTrades) {
				refusals++
			} else {
				answers++
				want, _ := pick(trades, tradeKey, q, 0, true)
				got := slices.Clone(p.Items)
				for i := range got { // the log of this test has no more
					got[i] = Trade{ID: got[i].ID, AggID: got[i].AggID, Prev: got[i].Prev, Time: got[i].Time}
				}
				if err != nil || p.Older != 0 || !slices.Equal(got, want) {
					t.Fatalf("offset %d: trades of %s for %+v: %v, older %d\n got %v\nwant %v", offset, sym.Name, q, err, p.Older, got, want)
				}
				for i, tr := range want {
					if i > 0 && broken[tr.ID] {
						t.Fatalf("offset %d: the page %+v of %s goes over a missing trade before %d", offset, q, sym.Name, tr.ID)
					}
				}
			}
			if p, err := g.AggTrades(sym, q); errors.Is(err, ErrTrades) {
				refusals++
			} else {
				answers++
				want, _ := pick(aggs, aggKey, q, 0, true)
				if err != nil || p.Older != 0 || len(p.Items) != len(want) {
					t.Fatalf("offset %d: aggregates of %s for %+v: %v, older %d\n got %v\nwant %v", offset, sym.Name, q, err, p.Older, p.Items, want)
				}
				for i, a := range p.Items {
					if a.ID != want[i].ID || a.FirstID != want[i].FirstID || a.LastID != want[i].LastID || a.Time != want[i].Time || cut[a.ID] {
						t.Fatalf("offset %d: aggregate %+v of %s, want %+v, cut %v", offset, a, sym.Name, want[i], cut[a.ID])
					}
				}
			}
		}
	}
	return answers, refusals
}

// Two gateways that read the same log send the same updates and batches and
// give the same answers, wherever they begin, over restarts of the engine and
// the bridge, cuts in the middle of actions and lost records.
func TestGatewaysAreEqual(t *testing.T) {
	for seed := range uint64(4) {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			t.Parallel()
			r, _ := history(t, seed, 1200)
			rng := rand.New(rand.NewPCG(seed, 11))
			first := newGateway()
			for offset := range r.events {
				first.follow(t, r, offset)
			}
			if first.serves < 0 || first.tap.closed.Load() != 0 {
				t.Fatalf("the gateway serves from %d and has closed its streams %d times", first.serves, first.tap.closed.Load())
			}
			checkOrder(t, first.tap, len(r.events))
			answers, refusals := 0, 0
			for range 6 {
				from := rng.IntN(len(r.events) * 9 / 10)
				g := newGateway()
				if err := g.Restore(r.at(from)); err != nil {
					t.Fatal(err)
				}
				for offset := from + 1; offset < len(r.events); offset++ {
					g.follow(t, r, offset)
					if g.serves >= 0 && rng.IntN(100) == 0 {
						a, b := g.checkTrades(t, r, offset, rng)
						answers, refusals = answers+a, refusals+b
					}
					if g.serves < 0 || offset <= g.serves {
						continue
					}
					if got, want := g.tap.calls[offset], first.tap.calls[offset]; !slices.Equal(got, want) {
						t.Fatalf("from checkpoint %d, offset %d:\n got %q\nwant %q", from, offset, got, want)
					}
					if got, want := fmt.Sprint(g.tap.batches[offset]), fmt.Sprint(first.tap.batches[offset]); got != want {
						t.Fatalf("from checkpoint %d, offset %d:\n got %s\nwant %s", from, offset, got, want)
					}
				}
			}
			t.Logf("%d records, %d answers about trades, %d refusals", len(r.events), answers, refusals)
			if answers < 100 || refusals < 100 {
				t.Fatalf("%d answers and %d refusals prove little", answers, refusals)
			}
		})
	}
}

// checkOrder checks that the batches of a stream follow each other without a
// gap and that no ID goes back.
func checkOrder(t *testing.T, l *tap, n int) {
	t.Helper()
	last := map[string]int64{}
	for offset := range n {
		for _, b := range l.batches[offset] {
			key := b.sym + b.window.String()
			if before, ok := last[key]; ok && b.first != before+1 || b.u < b.first {
				t.Fatalf("offset %d: batch %v after %d", offset, b, before)
			}
			last[key] = b.u
		}
	}
}

func hello(e string) string {
	return `{"seq":1,"ts":1000000000,"type":"hello","run":"a","id_base":100,"last_id":100,"source":"` + e + `","symbols":["BTC-USD"],` +
		`"instruments":[{"sym":"BTC-USD","base":"BTC","quote":"USDT","px_dec":2,"qty_dec":5,"min_px":1,"px_step":1,"min_qty":10,"qty_step":10}]}`
}

// direct returns a State that has read these lines from an engine, and serves.
func direct(t *testing.T, l Listener, c Config, lines ...string) *State {
	t.Helper()
	c.Source = "c5f0c91d27ab3e84"
	s := NewState(l, c)
	apply(t, s, hello(c.Source), `{"seq":2,"ts":2000000000,"type":"heartbeat"}`)
	if s.Err() != nil {
		t.Fatal(s.Err())
	}
	apply(t, s, lines...)
	return s
}

const (
	twoTrades = `{"seq":3,"ts":2100000000,"type":"trade","sym":"BTC-USD","px":10000,"qty":10,"aggressor":"sell","tid":101,"aid":101}`
	secondOne = `{"seq":4,"ts":2100000001,"type":"trade","sym":"BTC-USD","px":10000,"qty":30,"aggressor":"sell","tid":102,"aid":101}`
	nextPrice = `{"seq":5,"ts":2100000002,"type":"trade","sym":"BTC-USD","px":9999,"qty":20,"aggressor":"sell","tid":103,"aid":102}`
	endOfIt   = `{"seq":6,"ts":2100000003,"type":"level","sym":"BTC-USD","u":101,"bids":[[9999,70]],"asks":[[10001,40]]}`
)

// Trades of one taker order at one price are one aggregate, and nobody sees a
// trade before its action has ended.
func TestActionIsPublishedAsAWhole(t *testing.T) {
	l := newTap()
	s := direct(t, l, Config{}, twoTrades, secondOne, nextPrice)
	sym := find(t, s, "BTCUSDT")
	if *sym != (Symbol{"BTC-USD", "BTCUSDT", "BTC", "USDT", 2, 5, 1, 1, 10, 10}) {
		t.Fatalf("symbol %+v", *sym)
	}
	newest := Range{Limit: 1, FromID: -1, Start: -1, End: -1}
	if _, err := s.Trades(sym, newest); !errors.Is(err, ErrTrades) {
		t.Fatalf("a trade is visible before its action has ended: %v", err)
	}
	apply(t, s, endOfIt)
	want := `BTCUSDT u=101-101 time=2100000003 ` +
		`trades=[{101 101 10000 10 100 2100000000 true} {102 101 10000 30 101 2100000001 true} {103 102 9999 20 102 2100000002 true}] ` +
		`agg=[{101 101 102 10000 40 2100000000 true} {102 103 103 9999 20 2100000002 true}] ` +
		`bids=[{9999 70}] asks=[{10001 40}] bbo={{9999 70} {10001 40}}`
	if got := l.calls[0][len(l.calls[0])-1]; got != want {
		t.Fatalf("update\n got %s\nwant %s", got, want)
	}
	last, ok, err := s.LastTrade(sym)
	if err != nil || !ok || last.ID != 103 || last.Px != 9999 {
		t.Fatalf("last trade %+v, %v, %v", last, ok, err)
	}
}

// Without Kafka a gateway only knows the trades since its connection.
func TestTradesWithoutKafka(t *testing.T) {
	s := direct(t, nil, Config{History: true}, twoTrades, secondOne, nextPrice, endOfIt)
	s.cfg.History = false
	sym := find(t, s, "BTCUSDT")
	for _, tt := range []struct {
		r          Range
		trades     int // -1 for an error
		aggregates int
	}{
		{Range{3, -1, -1, -1}, 3, -1},
		{Range{2, -1, -1, -1}, 2, 2},
		{Range{4, -1, -1, -1}, -1, -1},
		{Range{9, 101, -1, -1}, 3, 2},
		{Range{9, 100, -1, -1}, -1, -1}, // 100 may exist
		{Range{1, 102, -1, -1}, 1, 1},
		{Range{9, 104, -1, -1}, 0, 0},
		{Range{9, -1, 2100000001, -1}, -1, -1}, // times prove nothing here
		{Range{1, -1, -1, 2100000001}, -1, -1},
	} {
		p, err := s.Trades(sym, tt.r)
		if n := len(p.Items); err == nil && n != tt.trades || (err != nil) != (tt.trades < 0) {
			t.Errorf("%+v: %d trades, %v; want %d", tt.r, n, err, tt.trades)
		}
		a, err := s.AggTrades(sym, tt.r)
		if n := len(a.Items); err == nil && n != tt.aggregates || (err != nil) != (tt.aggregates < 0) {
			t.Errorf("%+v: %d aggregates, %v; want %d", tt.r, n, err, tt.aggregates)
		}
	}
}

// The end of the connection refuses everything at once. The next engine must
// have the same source and higher IDs, and begins with an empty memory.
func TestEngineConnectionEnds(t *testing.T) {
	l := newTap()
	s := direct(t, l, Config{}, twoTrades, secondOne, nextPrice, endOfIt)
	sym := find(t, s, "BTCUSDT")
	s.Disconnected()
	if _, _, _, err := s.Depth(sym, 5); !errors.Is(err, ErrNotReady) || l.closed.Load() != 1 {
		t.Fatalf("after the end of the connection: %v, streams closed %d times", err, l.closed.Load())
	}
	refused := func(what, hello string) {
		t.Helper()
		apply(t, s, hello, `{"seq":2,"ts":5000000000,"type":"heartbeat"}`, `{"seq":3,"ts":7000000000,"type":"heartbeat"}`)
		if err := s.Err(); err == nil || errors.Is(err, ErrNotReady) {
			t.Fatalf("%s: %v", what, err)
		}
	}
	other := `{"seq":1,"ts":1,"type":"hello","run":"b","id_base":%d,"last_id":%d%s,"instruments":[{"sym":"BTC-USD","base":"BTC","quote":"USDT","px_dec":2,"qty_dec":5}]}`
	src := `,"source":"c5f0c91d27ab3e84"`
	refused("another ID file", fmt.Sprintf(other, 200, 200, `,"source":"c000000000000000"`))
	refused("no ID file", fmt.Sprintf(other, 200, 200, ""))
	refused("a run with the highest known ID", fmt.Sprintf(other, 103, 103, src))
	refused("the same run, set back", hello("c5f0c91d27ab3e84"))
	refused("an engine without IDs", `{"seq":1,"ts":1,"type":"hello","source":"c5f0c91d27ab3e84"}`)
	apply(t, s, fmt.Sprintf(other, 104, 104, src), `{"seq":2,"ts":5000000000,"type":"heartbeat"}`)
	if s.Err() != nil {
		t.Fatal(s.Err())
	}
	if len(l.removed) != 1 { // the new engine describes other steps
		t.Fatalf("removed %v", l.removed)
	}
	sym = find(t, s, "BTCUSDT")
	if u, bids, asks, err := s.Depth(sym, 5); u != 104 || len(bids)+len(asks) != 0 || err != nil {
		t.Fatalf("book of the new engine: %d %v %v %v", u, bids, asks, err)
	}
	if _, _, err := s.LastTrade(sym); !errors.Is(err, ErrTrades) {
		t.Fatalf("last trade: %v, although clients have seen some", err)
	}
	if l.closed.Load() != 1 {
		t.Fatalf("streams closed %d times", l.closed.Load())
	}
}

// The setup command gives an ID file another source. A gateway that still has
// the old one refuses the records of the new deployment at once.
func TestOldSourceIsRefused(t *testing.T) {
	r, e := newRecorder(t), newEngine(1, idBase)
	r.connect(e, all)
	l := newTap()
	s := kafkaState(l)
	run := func(n int) {
		for range n {
			e.Now += int64(10 * time.Millisecond)
			for _, line := range e.Step() {
				r.record(line, false)
			}
		}
		for _, ev := range r.events {
			s.Apply(ev)
		}
		r.events = nil
	}
	run(200)
	if s.Err() != nil {
		t.Fatal(s.Err())
	}
	r.source = "k000000000000000"
	run(1)
	if s.Err() == nil || l.closed.Load() != 1 {
		t.Fatalf("a record with another source: %v, streams closed %d times", s.Err(), l.closed.Load())
	}
	next := newEngine(2, e.LastID()+5)
	next.Source, next.Now = r.source, e.Now
	e = next
	r.connect(e, all)
	run(200)
	if s.Err() == nil {
		t.Fatal("a hello with another source is accepted")
	}
	r.source = source // a hello that passes ends the refusal
	next = newEngine(3, e.LastID()+5)
	next.Now = e.Now
	e = next
	r.connect(e, all)
	run(200)
	if s.Err() != nil || l.closed.Load() != 1 {
		t.Fatalf("after a good hello: %v, streams closed %d times", s.Err(), l.closed.Load())
	}
	if c := kafkaState(nil); c.Restore(kafkalog.Checkpoint{Offset: 5}) != nil || c.Err() == nil || errors.Is(c.Err(), ErrNotReady) {
		t.Fatalf("a checkpoint without a source: %v", c.Err())
	}
	r.place.Broker = 2
	r.connect(e, all)
	run(1)
	if s.Err() == nil || l.closed.Load() != 2 {
		t.Fatalf("a hello of another broker: %v", s.Err())
	}
}

// A symbol that a new hello does not list is gone, and the others go on.
func TestRemovedSymbol(t *testing.T) {
	r, e := newRecorder(t), newEngine(1, idBase)
	r.connect(e, all)
	for range 200 {
		e.Now += int64(10 * time.Millisecond)
		for _, line := range e.Step() {
			r.record(line, false)
		}
	}
	e.Symbols = []string{"BTC-USD"}
	r.connect(e, all)
	l := newTap()
	s := kafkaState(l)
	eth := (*Symbol)(nil)
	for _, ev := range r.events {
		if eth == nil && s.Err() == nil {
			eth = find(t, s, "ETHUSDT")
		}
		s.Apply(ev)
	}
	if !slices.Equal(l.removed, []string{"ETHUSDT"}) || len(s.Symbols()) != 1 || l.closed.Load() != 0 {
		t.Fatalf("removed %v, left %d, closed %d", l.removed, len(s.Symbols()), l.closed.Load())
	}
	if _, _, _, err := s.Depth(eth, 5); !errors.Is(err, ErrUnknownSymbol) {
		t.Fatalf("depth of a removed symbol: %v", err)
	}
	depth(t, s, find(t, s, "BTCUSDT"))
}

// A symbol whose description has changed is another one. Until its book arrives,
// there is no answer, because an empty book would deny what clients have seen.
func TestSymbolWithoutABook(t *testing.T) {
	r, e := newRecorder(t), newEngine(1, idBase)
	r.connect(e, all)
	r.run(e, 200)
	l := newTap()
	s := kafkaState(l)
	for _, ev := range r.events {
		s.Apply(ev)
	}
	old := find(t, s, "BTCUSDT")
	before, _ := depth(t, s, old)
	n := len(r.events)
	r.connect(e, all)
	for _, ev := range r.events[n:] {
		if ev.Type == feed.TypeHello {
			ev.Raw = []byte(strings.ReplaceAll(string(ev.Raw), `"min_qty":10`, `"min_qty":20`))
		}
		s.Apply(ev)
		sym := find(t, s, "BTCUSDT")
		if sym == old || sym.MinQty != 20 {
			t.Fatalf("symbol %+v after the new hello", *sym)
		}
		u, _, _, err := s.Depth(sym, 5)
		_, _, bboErr := s.BBO(sym)
		if ev.Type == feed.TypeBook && ev.Sym == sym.Feed {
			if err != nil || bboErr != nil || u < before {
				t.Fatalf("with the book: %d after %d, %v, %v", u, before, err, bboErr)
			}
			break
		}
		if !errors.Is(err, ErrNotReady) || !errors.Is(bboErr, ErrNotReady) {
			t.Fatalf("before the book, Depth answers %d, %v and BBO %v", u, err, bboErr)
		}
	}
	if _, _, _, err := s.Depth(old, 5); !errors.Is(err, ErrUnknownSymbol) {
		t.Fatalf("depth of the old symbol: %v", err)
	}
}

// Data that nobody renews gets too old. A state that waits for a book gets
// older too, whatever else arrives.
func TestAgeLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := newTap()
		s := direct(t, l, Config{MaxAge: 5 * time.Second})
		go s.Watch(t.Context())
		time.Sleep(4900 * time.Millisecond)
		if s.Err() != nil || l.closed.Load() != 0 {
			t.Fatalf("after 4.9 s: %v", s.Err())
		}
		apply(t, s, `{"seq":3,"ts":2100000000,"type":"heartbeat"}`)
		time.Sleep(5 * time.Second)
		if s.Err() != nil {
			t.Fatalf("5 s after an event: %v", s.Err())
		}
		time.Sleep(200 * time.Millisecond)
		if !errors.Is(s.Err(), ErrStale) || l.closed.Load() != 1 {
			t.Fatalf("after 5.2 s: %v, streams closed %d times", s.Err(), l.closed.Load())
		}
		apply(t, s, `{"seq":4,"ts":2100000001,"type":"heartbeat"}`)
		if s.Err() != nil {
			t.Fatalf("after a new event: %v", s.Err())
		}
		for seq := 6; seq < 60; seq++ { // 5 is missing
			time.Sleep(100 * time.Millisecond)
			apply(t, s, fmt.Sprintf(`{"seq":%d,"ts":%d,"type":"heartbeat"}`, seq, 2100000000+seq))
		}
		if !errors.Is(s.Err(), ErrStale) || l.closed.Load() != 2 {
			t.Fatalf("5.4 s after a missing event: %v, streams closed %d times", s.Err(), l.closed.Load())
		}
	})
}

// ends notes when each window ends, in milliseconds since the start of the
// test, and the last update ID that the window has.
type ends struct {
	noListener
	start time.Time
	u     int64
	got   map[time.Duration][]string
}

func (e *ends) OnUpdate(u *Update) { e.u = u.LastID }

func (e *ends) OnBatchEnd(w time.Duration) {
	e.got[w] = append(e.got[w], fmt.Sprintf("%d:%d", time.Since(e.start).Milliseconds(), e.u))
}

// The windows of 10 ms and 50 ms end on time without an event. The others end
// only with an event, which is the same one on every gateway.
func TestShortWindowsEndWithoutAnEvent(t *testing.T) {
	level := func(seq, ms, u int) string {
		return fmt.Sprintf(`{"seq":%d,"ts":%d,"type":"level","sym":"BTC-USD","u":%d,"bids":[[9999,%d]],"asks":[]}`, seq, 2_000_000_000+ms*1_000_000, u, u)
	}
	heartbeat := func(seq, ms int) string {
		return fmt.Sprintf(`{"seq":%d,"ts":%d,"type":"heartbeat"}`, seq, 2_000_000_000+ms*1_000_000)
	}
	type arrival struct {
		ms   int
		line string
	}
	for _, tt := range []struct {
		name          string
		events        []arrival
		ten, fifty    string // when these windows end, and with which update
		hundred, full string
	}{
		{
			"no event", nil,
			"[15:0 25:0 35:0 45:0 55:0 65:0 75:0 85:0 95:0 105:0 115:0 125:0 135:0 145:0 155:0]", "[55:0 105:0 155:0]", "[]", "[]",
		},
		{
			"one change, then heartbeats", []arrival{{12, level(3, 12, 101)}, {112, heartbeat(4, 112)}},
			"[12:0 25:101 35:101 45:101 55:101 65:101 75:101 85:101 95:101 105:101 112:101 125:101 135:101 145:101 155:101]", "[55:101 105:101 155:101]", "[112:101]", "[]",
		},
		{
			// An event of a window that the timer has ended goes into the next
			// batch, which ends at the same event as on every other gateway.
			"late events", []arrival{{58, level(3, 48, 101)}, {60, level(4, 51, 102)}, {62, heartbeat(5, 61)}, {63, level(6, 64, 103)}},
			"[15:0 25:0 35:0 45:0 55:0 60:101 62:102 74:103 84:103 94:103 104:103 114:103 124:103 134:103 144:103 154:103]", "[55:0 60:101 104:103 154:103]", "[]", "[]",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l := &ends{got: map[time.Duration][]string{}}
				s := direct(t, l, Config{})
				l.start, l.got = time.Now(), map[time.Duration][]string{}
				go s.Watch(t.Context())
				for _, a := range tt.events {
					time.Sleep(time.Until(l.start.Add(time.Duration(a.ms) * time.Millisecond)))
					apply(t, s, a.line)
				}
				time.Sleep(time.Until(l.start.Add(159 * time.Millisecond)))
				synctest.Wait()
				for i, want := range []string{tt.ten, tt.fifty, tt.hundred, tt.full} {
					if got := fmt.Sprint(l.got[Windows[i]]); got != want {
						t.Errorf("windows of %v\n got %s\nwant %s", Windows[i], got, want)
					}
				}
			})
		})
	}
}

// Nothing ends on time before the state can answer, or after its data is too
// old.
func TestTimerStopsWithTheData(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := &ends{got: map[time.Duration][]string{}}
		starting := NewState(l, Config{Source: SourceAny})
		apply(t, starting, hello("c5f0c91d27ab3e84"))
		clear(l.got)
		go starting.Watch(t.Context())
		time.Sleep(200 * time.Millisecond)
		synctest.Wait()
		if len(l.got) != 0 {
			t.Fatalf("before the first full second: %v", l.got)
		}
		s := direct(t, l, Config{MaxAge: time.Second})
		go s.Watch(t.Context())
		time.Sleep(1100 * time.Millisecond)
		synctest.Wait()
		n := len(l.got[Windows[0]])
		time.Sleep(time.Second)
		synctest.Wait()
		if n < 90 || len(l.got[Windows[0]]) != n || s.Err() == nil {
			t.Fatalf("%d windows in 1.1 s, then %d, %v", n, len(l.got[Windows[0]]), s.Err())
		}
	})
}

// run records n actions of e and lets it have the time of 10 ms before each.
func (r *recorder) run(e *feedtest.Engine, n int) {
	for range n {
		e.Now += int64(10 * time.Millisecond)
		for _, line := range e.Step() {
			r.record(line, false)
		}
		r.saw(e)
	}
}

// A gateway with ClickHouse gets the trades from before its start.
func TestHistoryIsAdded(t *testing.T) {
	r, e := newRecorder(t), newEngine(1, idBase)
	r.connect(e, all)
	r.run(e, 300)
	from := len(r.events) - 1
	r.run(e, 300)
	start := func() (*State, *Symbol) {
		s := NewState(nil, Config{Source: source, Kafka: true, History: true})
		s.setPlace(place)
		if err := s.Restore(r.at(from)); err != nil {
			t.Fatal(err)
		}
		for _, ev := range r.events[from+1:] {
			s.Apply(ev)
		}
		return s, find(t, s, "BTCUSDT")
	}
	s, sym := start()
	trades, _ := r.recorded("BTC-USD", len(r.events)-1)
	last := r.at(from).LastTrade["BTC-USD"].TID
	at := slices.IndexFunc(trades, func(tr Trade) bool { return tr.ID == last }) + 1
	src, l, own, ok := s.Wanted(sym)
	if src != source || !ok || l != last || own != trades[at].ID {
		t.Fatalf("Wanted = %q, %d, %d, %v; want %d and %d", src, l, own, ok, last, trades[at].ID)
	}
	every := Range{Limit: all, FromID: 0, Start: -1, End: -1}
	check := func(what string, s *State, sym *Symbol, first int, older int64) {
		t.Helper()
		p, err := s.Trades(sym, every)
		if err != nil || p.Older != older || p.Source != source || len(p.Items) != len(trades)-first || p.Items[0].ID != trades[first].ID {
			t.Fatalf("%s: %d trades, older %d, %v; want %d, older %d", what, len(p.Items), p.Older, err, len(trades)-first, older)
		}
		a, err := s.AggTrades(sym, every)
		if n := len(a.Items); err != nil || a.Older != older || a.Items[0].FirstID != trades[first].ID || a.Items[n-1].LastID != trades[len(trades)-1].ID {
			t.Fatalf("%s: aggregates, older %d, %v", what, a.Older, err)
		}
		for i := 1; i < len(a.Items); i++ {
			if a.Items[i].ID <= a.Items[i-1].ID {
				t.Fatalf("%s: aggregate %+v after %+v", what, a.Items[i], a.Items[i-1])
			}
		}
	}
	check("before the restore", s, sym, at, last)
	begin := at / 2
	for trades[begin].AggID == trades[begin-1].AggID {
		begin++
	}
	older := trades[begin:at]
	if s.AddHistory(sym, last-1, older, older[0].Prev) {
		t.Fatal("a chain that ends elsewhere is accepted")
	}
	for range 2 { // the second time changes nothing
		if !s.AddHistory(sym, last, older, older[0].Prev) {
			t.Fatal("the chain is refused")
		}
		check("after the restore", s, sym, begin, older[0].Prev)
	}

	s, sym = start()
	if !s.AddHistory(sym, last, trades[:at], 0) {
		t.Fatal("the whole chain is refused")
	}
	check("with every trade of the source", s, sym, 0, 0)

	s, sym = start()
	if !s.AddHistory(sym, last, nil, last) {
		t.Fatal("the gap is refused")
	}
	check("with a gap at L", s, sym, at, last)
}

// The memory gives up whole aggregates, and what has left it is not denied.
func TestFullMemory(t *testing.T) {
	var m tape
	m.begin(0, 0)
	for id := int64(1); id <= MaxTrades+500; id++ {
		m.add(Trade{ID: id, AggID: 1 + (id-1)/3, Prev: id - 1, Time: id}, true)
	}
	first := m.trades[0]
	if len(m.trades) > MaxTrades || len(m.trades) < MaxTrades-2 || (first.ID-1)%3 != 0 || m.before != first.ID-1 || m.beforeAgg != first.AggID-1 {
		t.Fatalf("%d trades from %+v, before %d of %d", len(m.trades), first, m.before, m.beforeAgg)
	}
	if m.aggs[0].FirstID != first.ID || m.aggs[len(m.aggs)-1].LastID != MaxTrades+500 {
		t.Fatalf("aggregates from %+v to %+v", m.aggs[0], m.aggs[len(m.aggs)-1])
	}
	if _, complete := pick(m.trades, tradeKey, Range{Limit: 5, FromID: m.before, Start: -1, End: -1}, m.before, false); complete {
		t.Fatal("a trade that has left the memory counts as present")
	}
	if m.before == m.last || m.own != 1 {
		t.Fatalf("L is %d and the first own trade %d; the memory begins behind %d", m.last, m.own, m.before)
	}
}

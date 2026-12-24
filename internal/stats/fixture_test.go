package stats

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
	"github.com/JayChoi1736/liquiflow/internal/market"
)

const (
	source = "k5f0c91d27ab3e84"
	idBase = 1_798_000_000_000_000
)

func TestMain(m *testing.M) {
	slog.SetDefault(slog.New(slog.DiscardHandler))
	os.Exit(m.Run())
}

// ts reads a time in UTC and returns it in nanoseconds.
func ts(s string) int64 {
	t, err := time.Parse("2006-01-02T15:04:05.999999999", s)
	if err != nil {
		panic(err)
	}
	return t.UnixNano()
}

func text(t int64) string { return time.Unix(0, t).UTC().Format("2006-01-02T15:04:05.999999999") }

// exchange is an engine with the symbol BTC-USD (2 and 5 decimals), and the
// log that lfbridge would write.
type exchange struct {
	seq      uint64
	u        int64
	tid, aid int64
	prev     int64
	now      int64
	events   []feed.Event
	trades   []market.Trade // every recorded one
}

// fill is a trade. Fills of one action with the same price and side share an
// aggregate.
type fill struct {
	px, qty int64
	side    string // "buy" or "sell", that of the taker
}

func newExchange(now int64) *exchange {
	x := &exchange{u: idBase, tid: idBase, aid: idBase, now: now}
	x.event(`"type":"hello","symbols":["BTC-USD"],"run":"0000000000000001","id_base":%d,"last_id":%d,"unused":true,"source":%q,`+
		`"instruments":[{"sym":"BTC-USD","base":"BTC","quote":"USDT","px_dec":2,"qty_dec":5,"min_px":1,"px_step":1,"min_qty":10,"qty_step":10}]`,
		idBase, idBase, source)
	return x
}

func (x *exchange) event(format string, args ...any) {
	x.seq++
	x.add(fmt.Sprintf(`{"epoch":"01","seq":%d,"ts":%d,`, x.seq, x.now) + fmt.Sprintf(format, args...) + "}")
}

func (x *exchange) add(line string) {
	ev, err := feed.Parse([]byte(line))
	if err != nil {
		panic(err)
	}
	ev.Epoch, ev.LogSource = "01", source
	if ev.Type == feed.TypeTrade {
		ev.Prev, x.prev = x.prev, ev.TradeID
	}
	x.events = append(x.events, ev)
}

// at moves the time and executes an action with these fills.
func (x *exchange) at(t int64, fills ...fill) {
	x.now = t
	if len(fills) == 0 {
		x.event(`"type":"heartbeat"`)
		return
	}
	for i, f := range fills {
		x.tid++
		if i == 0 || f != (fill{fills[i-1].px, f.qty, fills[i-1].side}) {
			x.aid++
		}
		x.trades = append(x.trades, market.Trade{ID: x.tid, AggID: x.aid, Px: f.px, Qty: f.qty, Prev: x.prev, Time: t, BuyerMaker: f.side == "sell"})
		x.event(`"type":"trade","sym":"BTC-USD","px":%d,"qty":%d,"aggressor":%q,"taker":1,"maker":2,"tid":%d,"aid":%d`, f.px, f.qty, f.side, x.tid, x.aid)
	}
	x.level()
}

func (x *exchange) level() {
	x.u++
	x.event(`"type":"level","sym":"BTC-USD","u":%d,"bids":[[100,%d]],"asks":[]`, x.u, 10*(1+x.u%2))
}

// random executes n actions with gaps between nothing and two days.
func (x *exchange) random(rng *rand.Rand, n int) {
	px := int64(6_500_000)
	for range n {
		gap := rng.Int64N(second)
		switch p := rng.IntN(1000); {
		case p < 3:
			gap = rng.Int64N(2 * day)
		case p < 50:
			gap = rng.Int64N(hour)
		case p < 200:
			gap = rng.Int64N(5 * minute)
		}
		var fills []fill
		side := []string{"buy", "sell"}[rng.IntN(2)]
		for range rng.IntN(4) {
			px += rng.Int64N(3) * (rng.Int64N(201) - 100)
			fills = append(fills, fill{px, 10 * (1 + rng.Int64N(5000)), side})
		}
		x.at(x.now+gap, fills...)
	}
	// A gateway that starts here has no trade of its own.
	x.at(x.now)
	x.at(x.now + second)
}

// gateway is a Stats that has read the log.
type gateway struct {
	*Stats
	t   *testing.T
	sym *market.Symbol
}

// open starts a gateway from the checkpoint of the record at offset, or from the
// beginning of the log if it is negative, and lets it read n records.
func (x *exchange) open(t *testing.T, h History, offset, n int) *gateway {
	t.Helper()
	g := &gateway{t: t}
	g.Stats, _ = New(nil, market.Config{Source: market.SourceAny, Kafka: true}, h)
	if offset >= 0 {
		g.checkpoint(x, offset)
	}
	g.read(x.events[offset+1 : n])
	return g
}

func (g *gateway) checkpoint(x *exchange, offset int) {
	g.t.Helper()
	log := kafkalog.NewState()
	for i, ev := range x.events[:offset+1] {
		log.Apply(ev, int64(i))
	}
	if err := g.state.Restore(log.Checkpoint()); err != nil {
		g.t.Fatal(err)
	}
}

func (g *gateway) read(events []feed.Event) {
	for _, ev := range events {
		g.state.Apply(ev)
	}
	if syms := g.state.Symbols(); len(syms) > 0 {
		g.sym = syms[0]
	}
}

func (g *gateway) restored() {
	g.t.Helper()
	if done, err := g.restore(g.t.Context()); !done || err != nil {
		g.t.Fatalf("restore: %v, %v", done, err)
	}
}

// clickhouse is a History in memory. It groups the trades as the SQL does.
type clickhouse struct {
	mu      sync.Mutex
	trades  []market.Trade
	stored  bool // it has the bars of all minutes that are proven complete
	err     error
	queries int
}

func (c *clickhouse) set(trades []market.Trade) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.trades = slices.Clone(trades)
}

func (c *clickhouse) selected(r Recorded, match func(*market.Trade) bool) (out []market.Trade) {
	if r.Source != source || r.Sym != "BTC-USD" {
		return nil
	}
	for i := range c.trades {
		if t := &c.trades[i]; t.ID <= r.MaxID && match(t) {
			out = append(out, *t)
		}
	}
	return out
}

func (c *clickhouse) Trades(_ context.Context, q TradeQuery) ([]market.Trade, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.queries++
	out := c.selected(q.Recorded, func(t *market.Trade) bool {
		return t.ID >= q.MinID && t.AggID >= q.MinAggID && t.Time >= q.From && t.Time < q.To
	})
	if q.Newest {
		slices.Reverse(out)
	}
	return out[:min(len(out), q.Limit)], c.err
}

func (c *clickhouse) Runs(_ context.Context, q RunQuery) (out []Run, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.queries++
	step := int64(q.Step)
	var units []Run
	if q.Stored {
		if q.Step != time.Minute {
			return nil, errors.New("only the bars of minutes are stored")
		}
		for _, u := range c.minutes() {
			if u.T >= q.From && u.Last <= q.MaxID {
				units = append(units, u)
			}
		}
	} else {
		for _, t := range c.selected(q.Recorded, func(t *market.Trade) bool { return t.Time >= q.From && t.Time < q.To }) {
			units = append(units, Run{Bar: barOf(floor(t.Time, step), &t), Prev: t.Prev})
		}
	}
	last := int64(0)
	for _, u := range units {
		newest := u.T
		if len(q.Opens) > 0 {
			u.T = q.Opens[max(0, sort.Search(len(q.Opens), func(i int) bool { return q.Opens[i] > u.T })-1)]
		}
		if n := len(out); n > 0 && out[n-1].T == u.T && u.Prev == last {
			out[n-1].add(&u.Bar)
		} else {
			out = append(out, u)
		}
		last = u.Last
		out[len(out)-1].End = newest + step
	}
	return out, c.err
}

// minutes returns the bars that the view of 01-schema.sql writes.
func (c *clickhouse) minutes() (out []Run) {
	if !c.stored {
		return nil
	}
	for i := 0; i < len(c.trades); {
		u, whole := Run{Prev: c.trades[i].Prev}, true
		start := floor(c.trades[i].Time, minute)
		u.T = start
		for ; i < len(c.trades) && floor(c.trades[i].Time, minute) == start; i++ {
			t := c.trades[i]
			b := barOf(start, &t)
			u.add(&b)
			before := int64(0)
			if i > 0 {
				before = c.trades[i-1].ID
			}
			whole = whole && t.Prev == before && i+1 < len(c.trades) && c.trades[i+1].Prev == t.ID
		}
		if whole {
			out = append(out, u)
		}
	}
	return out
}

// The expected values. They add up every trade again.

type oracle struct {
	trades []market.Trade
	now    int64
}

func (o oracle) bar(from, to int64) Bar {
	b := Bar{T: from}
	for i := sort.Search(len(o.trades), func(i int) bool { return o.trades[i].Time >= from }); i < len(o.trades) && o.trades[i].Time < to; i++ {
		t := &o.trades[i]
		if b.Count == 0 {
			b.First, b.Open, b.Low = t.ID, t.Px, t.Px
		}
		b.Last, b.Close, b.High, b.Low = t.ID, t.Px, max(b.High, t.Px), min(b.Low, t.Px)
		b.Volume += t.Qty
		b.Quote.Lo += uint64(t.Px * t.Qty)
		if !t.BuyerMaker {
			b.BuyVolume += t.Qty
			b.BuyQuote.Lo += uint64(t.Px * t.Qty)
		}
		b.Count++
	}
	return b
}

// before returns the price of the newest trade before t.
func (o oracle) before(t int64) int64 {
	n := sort.Search(len(o.trades), func(i int) bool { return o.trades[i].Time >= t })
	if n == 0 {
		return 0
	}
	return o.trades[n-1].Px
}

func (o oracle) klines(r KlineRange) []Kline {
	out := []Kline{}
	if len(o.trades) == 0 {
		return out
	}
	add := func(open int64) {
		k := Kline{Bar: o.bar(open, r.Interval.Next(open, r.Offset)), CloseTime: r.Interval.Next(open, r.Offset) - 1}
		if k.Count == 0 {
			px := o.before(open)
			k.First, k.Last, k.Open, k.High, k.Low, k.Close = -1, -1, px, px, px, px
		}
		k.Closed = k.CloseTime < o.now
		out = append(out, k)
	}
	first, last := r.Interval.Start(o.trades[0].Time, r.Offset), r.Interval.Start(o.now, r.Offset)
	in := func(open int64) bool {
		return open >= first && open <= last && open >= r.Start && (r.End < 0 || open <= r.End)
	}
	if r.Start >= 0 {
		open := r.Interval.Start(max(r.Start, o.trades[0].Time), r.Offset)
		if !in(open) {
			open = r.Interval.Next(open, r.Offset)
		}
		for ; in(open) && len(out) < r.Limit; open = r.Interval.Next(open, r.Offset) {
			add(open)
		}
		return out
	}
	open := last
	if r.End >= 0 {
		open = min(last, r.Interval.Start(r.End, r.Offset))
	}
	for ; in(open) && len(out) < r.Limit; open = r.Interval.Start(open-1, r.Offset) {
		add(open)
	}
	slices.Reverse(out)
	return out
}

func (o oracle) ticker(from, end int64) Ticker {
	t := Ticker{Bar: o.bar(from, math.MaxInt64), CloseTime: end, PrevClose: o.before(from)}
	if t.Count > 0 {
		t.LastQty = o.trades[len(o.trades)-1].Qty
	}
	return t
}

func pick[T any](items []T, key func(*T) (id, time int64), r market.Range) []T {
	out := []T{}
	for i := range items {
		id, time := key(&items[i])
		if id >= r.FromID && time >= r.Start && (r.End < 0 || time <= r.End) {
			out = append(out, items[i])
		}
	}
	if r.FromID < 0 && r.Start < 0 {
		return out[max(0, len(out)-r.Limit):]
	}
	return out[:min(len(out), r.Limit)]
}

// answer is a result of a gateway and the expected one.
type answer struct {
	what      string
	got, want any
	err       error
}

// ask asks g for everything that has no range, and for n random ranges.
func (o oracle) ask(g *gateway, rng *rand.Rand, n int) (out []answer) {
	add := func(got, want any, err error, format string, args ...any) {
		out = append(out, answer{fmt.Sprintf(format, args...), got, want, err})
	}
	offsets := []time.Duration{0, 8 * time.Hour, 345 * time.Minute, -12 * time.Hour, 14 * time.Hour}
	err := g.View(g.sym, func(v *View) {
		got, err := v.Day()
		add(got, o.ticker(floor(o.now-day, second), o.now), err, "24 hours")
		for _, size := range []string{"1m", "7m", "59m", "1h", "4h", "23h", "1d", "7d"} {
			d, _ := ParseWindow(size)
			got, err := v.Window(d)
			add(got, o.ticker(floor(o.now-int64(d), minute), o.now), err, "window %s", size)
		}
		for _, off := range offsets {
			start := floor(o.now+int64(off), day) - int64(off)
			got, err := v.TradingDay(off)
			add(got, o.ticker(start, start+day-1), err, "trading day %s", off)
			for _, i := range Intervals() {
				ks := o.klines(KlineRange{Interval: i, Offset: off, Start: -1, End: -1, Limit: 1})
				k, ok, err := v.Kline(i, off, o.now)
				if err == nil && !ok {
					err = errors.New("there is no bar")
				}
				add(k, ks[0], err, "current %s %s", i, off)
			}
		}
		last := o.trades[len(o.trades)-1]
		b := o.bar(floor(o.now-5*minute, second), math.MaxInt64)
		if b.Count == 0 {
			b.Volume, b.Quote.Lo = 1, uint64(last.Px)
		}
		avg, err := v.AvgPrice(g.sym)
		add(avg, Average{5, int64(math.Round(float64(b.Quote.Lo) / float64(b.Volume) * 1e6)), last.Time}, err, "average price")
	})
	if err != nil {
		g.t.Fatal(err)
	}
	aggs := market.Aggregate(o.trades)
	first := o.trades[0].Time - hour
	at := func() int64 { return first + rng.Int64N(o.now-first+hour) }
	when := func(r *market.Range) {
		switch rng.IntN(4) {
		case 0:
			r.Start = at()
		case 1:
			r.End = at()
		case 2:
			r.Start = at()
			r.End = r.Start + rng.Int64N(3*day)
		}
	}
	for range n {
		var r market.Range
		k := KlineRange{Interval: Interval(rng.IntN(len(intervals))), Offset: offsets[rng.IntN(len(offsets))], Limit: 1 + rng.IntN(1000)}
		r = market.Range{Start: -1, End: -1, FromID: -1}
		when(&r)
		k.Start, k.End = r.Start, r.End
		got, err := g.Klines(g.t.Context(), g.sym, k)
		add(got, o.klines(k), err, "klines %s %s from %s to %s, limit %d", k.Interval, k.Offset, text(k.Start), text(k.End), k.Limit)

		r = market.Range{Start: -1, End: -1, FromID: -1, Limit: 1 + rng.IntN(1000)}
		if when(&r); r.Start < 0 && r.End < 0 && rng.IntN(2) == 0 {
			r.FromID = o.trades[rng.IntN(len(o.trades))].ID
		}
		trades, err := g.Trades(g.t.Context(), g.sym, r)
		add(trades, pick(o.trades, func(t *market.Trade) (int64, int64) { return t.ID, t.Time }, r), err, "trades %+v", r)
		if r.FromID >= 0 {
			r.FromID = aggs[rng.IntN(len(aggs))].ID
		}
		found, err := g.AggTrades(g.t.Context(), g.sym, r)
		add(found, pick(aggs, func(a *market.AggTrade) (int64, int64) { return a.ID, a.Time }, r), err, "aggregates %+v", r)
	}
	return out
}

// equal fails unless every answer is the expected one. If gaps is set, an
// answer may be market.ErrTrades. It returns how many were not.
func equal(t *testing.T, who string, answers []answer, gaps bool) (right int) {
	t.Helper()
	for _, a := range answers {
		if gaps && errors.Is(a.err, market.ErrTrades) {
			continue
		}
		if got, want := fmt.Sprintf("%+v", a.got), fmt.Sprintf("%+v", a.want); a.err != nil || got != want {
			t.Fatalf("%s: %s: %v\n got %.1500s\nwant %.1500s", who, a.what, a.err, got, want)
		}
		right++
	}
	return right
}

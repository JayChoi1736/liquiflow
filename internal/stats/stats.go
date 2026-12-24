// Package stats computes klines, the 24 hour ticker, rolling windows, the
// trading day and the average price from the trades of a market.State, and
// answers requests for older trades and klines with the help of ClickHouse.
//
// The rules are in docs/spot-api-architecture.md, section 4 and gateway rules
// 10 and 11. A value is either complete or an error (market.ErrTrades), never
// too low without a sign. Nothing here knows the formats of the spot API.
package stats

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/market"
)

const (
	keepSeconds = day + minute // the 24 hour ticker begins at a second
	// keepMinutes has room for the longest month.
	keepMinutes = 32 * day
	// avgMinutes is the length of the window of the average price.
	avgMinutes = 5

	pollEvery = 500 * time.Millisecond
	// patience is how long a gateway that restores is not ready.
	patience = 60 * time.Second
)

// errRestoring says that the trades from before the start are not here yet.
var errRestoring = errors.New("older trades have not been restored yet")

// Stats has the bars of every symbol of a State. It is the listener of the
// State and passes the events on.
type Stats struct {
	next    market.Listener
	state   *market.State
	history History // nil if nothing can supply older trades

	// restoring is when the restore has begun, in Unix nanoseconds, 0 if
	// nothing is left to restore.
	restoring atomic.Int64

	mu      sync.Mutex
	symbols map[*market.Symbol]*symbol
}

// symbol is the state of a symbol. Its newest trades form an unbroken chain.
type symbol struct {
	mu   sync.Mutex
	time int64 // feed time of the symbol, 0 if it is not known

	known bool         // start is known
	start int64        // the trade before the first one that this gateway has received itself
	own   int64        // this first one, 0 if there is none yet
	last  market.Trade // the newest trade; only its ID is known before the first own trade

	restored         bool // the bars from before start have been added
	seconds, minutes series
}

// New returns the Stats and the State whose events they follow. next gets the
// events as well and may be nil. h supplies the trades from before the start.
// It needs Kafka and may be nil.
func New(next market.Listener, c market.Config, h History) (*Stats, *market.State) {
	if !c.Kafka {
		h = nil
	}
	c.History = h != nil
	s := &Stats{next: next, history: h, symbols: map[*market.Symbol]*symbol{}}
	if h != nil {
		s.restoring.Store(time.Now().UnixNano())
	}
	s.state = market.NewState(s, c)
	return s, s.state
}

func (s *Stats) symbol(sym *market.Symbol) *symbol {
	s.mu.Lock()
	defer s.mu.Unlock()
	sy := s.symbols[sym]
	if sy == nil {
		sy = &symbol{}
		s.symbols[sym] = sy
	}
	return sy
}

// OnUpdate implements market.Listener. next comes first, so that no query shows
// a trade before its stream has it.
func (s *Stats) OnUpdate(u *market.Update) {
	if s.next != nil {
		s.next.OnUpdate(u)
	}
	sy := s.symbol(u.Sym)
	sy.mu.Lock()
	defer sy.mu.Unlock()
	for i := range u.Trades {
		sy.add(&u.Trades[i], s.history == nil)
	}
	sy.time = max(sy.time, u.Time)
}

// OnTime implements market.Listener. next comes last, so that it can publish
// the bars that have ended.
func (s *Stats) OnTime(sym *market.Symbol, ts int64) {
	sy := s.symbol(sym)
	sy.mu.Lock()
	s.follow(sym, sy) // first, because it can forget the time
	sy.time = max(sy.time, ts)
	sy.mu.Unlock()
	if s.next != nil {
		s.next.OnTime(sym, ts)
	}
}

// OnBatchEnd implements market.Listener.
func (s *Stats) OnBatchEnd(window time.Duration) {
	if s.next != nil {
		s.next.OnBatchEnd(window)
	}
}

// OnRemoved implements market.Listener.
func (s *Stats) OnRemoved(sym *market.Symbol) {
	s.mu.Lock()
	delete(s.symbols, sym)
	s.mu.Unlock()
	if s.next != nil {
		s.next.OnRemoved(sym)
	}
}

// OnRestart implements market.Listener. The bars stay, because follow finds out
// whether trades are missing.
func (s *Stats) OnRestart() {
	if s.next != nil {
		s.next.OnRestart()
	}
}

// begin forgets everything. The next trade follows last.
func (sy *symbol) begin(last int64, alone bool) {
	if sy.known {
		sy.time = 0 // another engine can have another time
	}
	sy.known, sy.start, sy.own, sy.last = true, last, 0, market.Trade{ID: last}
	sy.restored = alone || last == 0
	sy.seconds.step, sy.seconds.keep = second, keepSeconds
	sy.minutes.step, sy.minutes.keep = minute, keepMinutes
	sy.seconds.begin(last, alone)
	sy.minutes.begin(last, alone)
}

func (sy *symbol) add(t *market.Trade, alone bool) {
	if sy.known && t.ID <= sy.last.ID {
		return // delivered twice, or read again after a restart of the State
	}
	if !sy.known || t.Prev != sy.last.ID || t.Time < sy.last.Time {
		sy.begin(t.Prev, alone)
	}
	if sy.own == 0 {
		sy.own = t.ID
	}
	sy.last, sy.time = *t, max(sy.time, t.Time)
	sy.seconds.add(t)
	sy.minutes.add(t)
}

// follow begins again if the State knows that trades are missing here. The
// caller holds sy.mu. ok is false while the State knows nothing about trades.
func (s *Stats) follow(sym *market.Symbol, sy *symbol) (source string, last, own int64, ok bool) {
	source, last, own, ok = s.state.Wanted(sym)
	if ok && (!sy.known || last > sy.last.ID) {
		sy.begin(last, s.history == nil)
	}
	return source, last, own, ok
}

// Run restores the trades and bars from before the start, and again after every
// loss, until ctx ends.
func (s *Stats) Run(ctx context.Context) {
	tick := time.NewTicker(pollEvery)
	defer tick.Stop()
	reported := ""
	for {
		done, err := s.restore(ctx)
		switch {
		case done:
			s.restoring.Store(0)
			reported = ""
		case s.restoring.Load() == 0:
			s.restoring.Store(time.Now().UnixNano())
		}
		if err != nil && ctx.Err() == nil && err.Error() != reported {
			reported = err.Error()
			slog.Warn("older trades of the spot API are missing until ClickHouse answers", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// Err returns why a load balancer should prefer another gateway: this one still
// restores, and has done so for less than a minute.
func (s *Stats) Err() error {
	if since := s.restoring.Load(); since != 0 && time.Since(time.Unix(0, since)) < patience {
		return errRestoring
	}
	return nil
}

// View has the values of one symbol at one moment.
type View struct{ sy *symbol }

// View calls f with the values of sym, which stay as they are until f returns.
// A timed stream publishes them within f, so that it never shows less than a
// client can know (gateway rule 6). f must not call Stats.
func (s *Stats) View(sym *market.Symbol, f func(*View)) error {
	return s.view(sym, func(sy *symbol, _ string) error { f(&View{sy}); return nil })
}

func (s *Stats) view(sym *market.Symbol, f func(sy *symbol, source string) error) error {
	if !slices.Contains(s.state.Symbols(), sym) {
		return market.ErrUnknownSymbol
	}
	sy := s.symbol(sym)
	sy.mu.Lock()
	defer sy.mu.Unlock()
	source, _, _, ok := s.follow(sym, sy)
	if err := s.state.Err(); err != nil {
		return err
	}
	if !ok || sy.time == 0 {
		return market.ErrTrades
	}
	return f(sy, source)
}

// Time returns the feed time of the symbol, with which every window ends.
func (v *View) Time() int64 { return v.sy.time }

// Moment is a feed time of a symbol and its newest trade at that time.
type Moment struct{ time, last int64 }

// Now returns the moment of the last OnTime or trade of sym, also while View
// fails.
func (s *Stats) Now(sym *market.Symbol) Moment {
	sy := s.symbol(sym)
	sy.mu.Lock()
	defer sy.mu.Unlock()
	return Moment{sy.time, sy.last.ID}
}

// DayAt returns what the trades in the window of Day added up to at m. It fails
// if the memory begins later, or if m lies between two trades of one second.
func (v *View) DayAt(m Moment) (Bar, error) {
	bars, end := v.sy.seconds.bars, int64(never)
	if i := sort.Search(len(bars), func(i int) bool { return bars[i].Last > m.last }); i < len(bars) {
		if end = bars[i].T; bars[i].First <= m.last {
			return Bar{}, market.ErrTrades
		}
	}
	return v.sy.sum(floor(m.time-day, second), end)
}

// DayChanged reports whether a trade has entered or left the window of Day
// since m. It needs a view for which Day succeeds.
func (v *View) DayChanged(m Moment) bool { return v.changed(m, &v.sy.seconds, day) }

// WindowChanged is DayChanged for the window of Window.
func (v *View) WindowChanged(size time.Duration, m Moment) bool {
	return v.changed(m, &v.sy.minutes, int64(size))
}

// changed looks for the trades that have left the window in the bars of ser. If
// the memory begins after the window of m did, it does not know the first ones.
func (v *View) changed(m Moment, ser *series, size int64) bool {
	bars := ser.from(floor(m.time-size, ser.step))
	return v.sy.last.ID != m.last || len(bars) > 0 && bars[0].T < floor(v.sy.time-size, ser.step)
}

// Restored reports whether the restore of older trades has ended. A value that
// fails with market.ErrTrades after that needs trades that will never arrive.
func (v *View) Restored() bool { return v.sy.restored }

// Ticker is the statistics of a window. T is its start. Without trades, Count
// and all prices are 0.
type Ticker struct {
	Bar
	CloseTime int64 // last nanosecond of the window
	PrevClose int64 // price of the newest trade before the window, 0 if there is none
	LastQty   int64 // quantity of the last trade
}

// Day returns the statistics of the last 24 hours. The window begins at a
// second, so it is up to 999 ms longer.
func (v *View) Day() (Ticker, error) {
	return v.ticker(floor(v.sy.time-day, second), v.sy.time)
}

// Window returns the statistics of a rolling window. It begins at a minute, so
// it is up to 59,999 ms longer than size.
func (v *View) Window(size time.Duration) (Ticker, error) {
	return v.ticker(floor(v.sy.time-int64(size), minute), v.sy.time)
}

// TradingDay returns the statistics of the present day in the time zone.
func (v *View) TradingDay(offset time.Duration) (Ticker, error) {
	start := Interval1d.Start(v.sy.time, offset)
	return v.ticker(start, Interval1d.Next(start, offset)-1)
}

func (v *View) ticker(from, end int64) (Ticker, error) {
	b, err := v.sy.sum(from, never)
	if err != nil {
		return Ticker{}, err
	}
	t := Ticker{Bar: b, CloseTime: end, PrevClose: v.sy.seconds.priceBefore(from)}
	if from < v.sy.seconds.since {
		t.PrevClose = v.sy.minutes.priceBefore(from)
	}
	if t.Count > 0 {
		t.LastQty = v.sy.last.Qty
	}
	return t, nil
}

// sum adds up the trades from the start of a second until end, which is the
// start of another one or never.
func (sy *symbol) sum(from, end int64) (Bar, error) {
	b := Bar{T: from}
	if sy.counts() != nil {
		return b, market.ErrTrades
	}
	whole := min(floor(from+minute-1, minute), end)
	tail := max(whole, floor(end, minute))
	for _, part := range []struct {
		*series
		start, end int64
	}{{&sy.seconds, from, whole}, {&sy.minutes, whole, tail}, {&sy.seconds, tail, end}} {
		if part.start == part.end {
			continue
		}
		if part.start < part.since {
			return b, market.ErrTrades
		}
		bars := part.from(part.start)
		for i := range bars {
			if bars[i].T >= part.end {
				break
			}
			b.add(&bars[i])
		}
	}
	return b, nil
}

// counts fails while there is an older trade, nobody can supply it and no own
// trade has begun the count.
func (sy *symbol) counts() error {
	if sy.minutes.since == always && len(sy.minutes.bars) == 0 && sy.start != 0 {
		return market.ErrTrades
	}
	return nil
}

// Average is the average price of the last minutes, weighted by quantity.
type Average struct {
	Minutes int
	Price   int64 // in units of 10^-8; 0 if the symbol has never traded
	Time    int64 // of the newest trade, also if it is older than the window
}

// AvgPrice returns the average price of the last 5 minutes. The window begins at
// a second. If nobody has traded in it, the average is the last price.
func (v *View) AvgPrice(sym *market.Symbol) (Average, error) {
	a := Average{Minutes: avgMinutes, Time: v.sy.last.Time}
	b, err := v.sy.sum(floor(v.sy.time-avgMinutes*minute, second), never)
	switch {
	case err != nil:
		return Average{}, err
	case b.Count > 0:
		a.Price = b.AvgPrice(sym)
	case v.sy.last.Px != 0:
		last := Bar{Volume: 1, Quote: product(v.sy.last.Px, 1)}
		a.Price = last.AvgPrice(sym)
	case v.sy.last.ID != 0:
		return Average{}, market.ErrTrades
	}
	return a, nil
}

// Kline is one bar of an interval. T is when it opens. A bar in which nobody
// has traded has the price of the trade before it, Count 0, and First and Last
// -1.
type Kline struct {
	Bar
	CloseTime int64 // last nanosecond of the bar
	Closed    bool  // no trade can follow in it
}

// Kline returns the bar that contains t. ok is false if there is none, because t
// is in the future or before the first trade.
func (v *View) Kline(i Interval, offset time.Duration, t int64) (k Kline, ok bool, err error) {
	open := i.Start(t, offset)
	if open > v.sy.time {
		return Kline{}, false, nil
	}
	ser := v.sy.series(i)
	if v.sy.counts() != nil || open < ser.since {
		return Kline{}, false, market.ErrTrades
	}
	opens, end := []int64{open}, i.Next(open, offset)
	ks := klines(opens, end, gather(nil, opens, end, ser.from(open)), ser.priceBefore(open), v.sy.time)
	if len(ks) == 0 {
		return Kline{}, false, nil
	}
	return ks[0], true, nil
}

func (sy *symbol) series(i Interval) *series {
	if i == Interval1s {
		return &sy.seconds
	}
	return &sy.minutes
}

// gather appends to dst one bar for each of opens in which there are trades.
// bars are in the order of time, none is before the first of opens, and those
// from end on are left out. The last bar of dst may go on.
func gather(dst []Bar, opens []int64, end int64, bars []Bar) []Bar {
	i := 0
	for b := range bars {
		if bars[b].T >= end {
			break
		}
		for i+1 < len(opens) && opens[i+1] <= bars[b].T {
			i++
		}
		if n := len(dst); n == 0 || dst[n-1].T != opens[i] {
			dst = append(dst, Bar{T: opens[i]})
		}
		dst[len(dst)-1].add(&bars[b])
	}
	return dst
}

// klines returns the bars that begin at opens, the last of which ends at end.
// px is the price of the newest trade before them, 0 if there is none. There is
// no bar before the first trade.
func klines(opens []int64, end int64, bars []Bar, px, now int64) []Kline {
	out := make([]Kline, 0, len(opens))
	for i, open := range opens {
		next := end
		if i+1 < len(opens) {
			next = opens[i+1]
		}
		b := Bar{T: open, First: -1, Last: -1, Open: px, High: px, Low: px, Close: px}
		if len(bars) > 0 && bars[0].T == open {
			b, bars = bars[0], bars[1:]
		} else if px == 0 {
			continue
		}
		px = b.Close
		out = append(out, Kline{Bar: b, CloseTime: next - 1, Closed: now >= next})
	}
	return out
}

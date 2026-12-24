package stats

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/market"
)

// History reads what ClickHouse has recorded. Its answers contain no trade
// twice, but trades can be missing. Stats finds that out, because each trade
// names the one before it.
type History interface {
	// Trades returns trades in the order of their IDs.
	Trades(ctx context.Context, q TradeQuery) ([]market.Trade, error)
	// Runs returns bars in the order of their trades.
	Runs(ctx context.Context, q RunQuery) ([]Run, error)
}

// Recorded names the trades of one symbol in one log, up to the trade MaxID.
// The gateway has published nothing above it, so its action may go on.
type Recorded struct {
	Source, Sym string
	MaxID       int64
}

// TradeQuery selects trades by all of its fields.
type TradeQuery struct {
	Recorded
	MinID, MinAggID int64
	From, To        int64 // engine ts in nanoseconds, without To
	Newest          bool  // the newest ones, and in descending order
	Limit           int
}

// RunQuery selects the trades from From on and before To (engine ts in
// nanoseconds) and adds them up.
type RunQuery struct {
	Recorded
	From, To int64
	Step     time.Duration // a second or a minute
	// Stored reads the bars of a minute that ClickHouse has already, and only
	// those. Else it adds up the trades.
	Stored bool
	// Opens are the starts of the bars, the first one not after From. If it is
	// empty, each bar has the length Step.
	Opens []int64
}

// Run is the part of a bar in which each trade names the one before it. A bar
// has several if trades are missing between them.
type Run struct {
	Bar
	Prev int64 // the trade that the first one names, 0 for none
	End  int64 // end of the last second or minute that has trades
}

// reader reads a chain of trades from its new end to its old one.
type reader struct {
	context.Context
	h History
	Recorded
}

// missing says that ClickHouse does not have what an answer needs.
func missing(err error) error {
	if err == nil {
		return market.ErrTrades
	}
	return fmt.Errorf("%w: %w", market.ErrTrades, err)
}

func (r reader) trades(q TradeQuery) ([]market.Trade, error) {
	if q.Recorded = r.Recorded; q.To == 0 {
		q.To = math.MaxInt64
	}
	rows, err := r.h.Trades(r, q)
	if err != nil {
		return nil, missing(err)
	}
	return rows, nil
}

func (r reader) one(q TradeQuery) (t market.Trade, ok bool, err error) {
	q.Limit = 1
	rows, err := r.trades(q)
	if err != nil || len(rows) == 0 {
		return t, false, err
	}
	return rows[0], true, nil
}

// trade returns the trade with this ID.
func (r reader) trade(id int64) (t market.Trade, ok bool, err error) {
	r.MaxID = id
	return r.one(TradeQuery{MinID: id})
}

// walked is a chain of trades, added up.
type walked struct {
	from   int64
	bars   []Bar
	before market.Trade // the newest trade before from; zero if the source has none
	// missing is a trade that ClickHouse lacks. The chain begins after it, so
	// the first bar is not complete.
	missing int64
}

// manyTrades is what ClickHouse adds up in well under a second.
const manyTrades = 100_000

// walk adds up the trades from q.From to r.MaxID. It goes back from each trade
// to the one that it names, and in bars over the ones that ClickHouse has.
func (r reader) walk(q RunQuery) (w walked, err error) {
	w.from, q.Recorded = q.From, r.Recorded
	q.To = math.MaxInt64
	var stored []Run
	if q.Step == time.Minute {
		q.Stored = true
		if stored, err = r.h.Runs(r, q); err != nil {
			return w, missing(err)
		}
		q.Stored = false
	}
	add := func(b Bar) { // the newest comes first
		if n := len(w.bars); n > 0 && w.bars[n-1].T == b.T {
			b.add(&w.bars[n-1])
			w.bars[n-1] = b
			return
		}
		w.bars = append(w.bars, b)
	}
	defer func() { slices.Reverse(w.bars) }()
	span := hour // of the trades to add up at once
	for id := r.MaxID; id != 0; {
		n := len(stored)
		if n > 0 && stored[n-1].Last == id {
			add(stored[n-1].Bar)
			id, stored = stored[n-1].Prev, stored[:n-1]
			continue
		}
		t, ok, err := r.trade(id)
		if err != nil {
			return w, err
		}
		if !ok {
			w.missing = id
			return w, nil
		}
		if t.Time < q.From {
			w.before = t
			return w, nil
		}
		// None that a bar has.
		q.MaxID, q.To = id, t.Time+1
		from := q.From
		q.From = max(from, floor(t.Time, hour)-span+hour)
		if n > 0 {
			q.From = max(q.From, stored[n-1].End)
		}
		runs, err := r.h.Runs(r, q)
		if err != nil {
			return w, missing(err)
		}
		q.From = from
		if len(runs) == 0 || runs[len(runs)-1].Last != id {
			w.missing = id
			return w, nil
		}
		trades := int64(0)
		for _, run := range slices.Backward(runs) {
			if run.Last != id {
				break
			}
			add(run.Bar)
			id = run.Prev
			trades += run.Count
		}
		if trades < manyTrades {
			span = min(2*span, 512*day)
		}
	}
	return w, nil
}

// recent returns the newest trades up to r.MaxID, at most limit, without a gap
// and beginning with a whole aggregate, and the trade that the first one names.
func (r reader) recent(limit int) (rows []market.Trade, next int64, err error) {
	rows, err = r.trades(TradeQuery{Newest: true, Limit: limit + 1})
	if err != nil {
		return nil, 0, err
	}
	n := 0
	for id := r.MaxID; n < len(rows) && rows[n].ID == id; n++ {
		id = rows[n].Prev
	}
	rows = rows[:n]
	slices.Reverse(rows)
	if n == 0 {
		return nil, 0, missing(nil)
	}
	if rows[0].Prev == 0 {
		return rows, 0, nil
	}
	// The first aggregate can lack trades.
	agg := rows[0].AggID
	for len(rows) > 0 && rows[0].AggID == agg {
		next, rows = rows[0].ID, rows[1:]
	}
	return rows, next, nil
}

// restore continues the restore of all symbols. done says that nothing is left.
func (s *Stats) restore(ctx context.Context) (done bool, err error) {
	syms := s.state.Symbols()
	done = len(syms) > 0
	for _, sym := range syms {
		ok, e := s.restoreSymbol(ctx, sym)
		done = done && ok
		err = errors.Join(err, e)
	}
	return done, err
}

func (s *Stats) restoreSymbol(ctx context.Context, sym *market.Symbol) (done bool, err error) {
	sy := s.symbol(sym)
	sy.mu.Lock()
	source, last, own, ok := s.follow(sym, sy)
	start, first, now, restored := sy.start, sy.own, sy.time, sy.restored
	sy.mu.Unlock()
	tape := last == 0 || s.state.Restored(sym)
	switch {
	case !ok:
		return false, nil
	case s.history == nil || restored && tape:
		return true, nil
	case now == 0:
		return false, nil
	}
	read := func(newest int64) reader { return reader{ctx, s.history, Recorded{source, sym.Feed, newest}} }

	if !tape {
		_, gap, err := read(last).arrived(own)
		if err != nil {
			return false, err
		}
		var older []market.Trade
		next := last
		if !gap {
			if older, next, err = read(last).recent(market.MaxTrades); err != nil {
				return false, err
			}
		}
		if !s.state.AddHistory(sym, last, older, next) {
			return false, nil
		}
	}
	if restored {
		return true, nil
	}
	newest, gap, err := read(start).arrived(first)
	if err != nil {
		return false, err
	}
	var seconds, minutes walked
	if !gap {
		from := floor(now, minute)
		if minutes, err = read(start).walk(RunQuery{Step: time.Minute, From: from - keepMinutes}); err != nil {
			return false, err
		}
		if seconds, err = read(start).walk(RunQuery{Step: time.Second, From: from - keepSeconds}); err != nil {
			return false, err
		}
		if minutes.missing == start || seconds.missing == start {
			return false, market.ErrTrades // it was here before
		}
	}
	sy.mu.Lock()
	defer sy.mu.Unlock()
	if sy.start != start || sy.restored {
		return false, nil
	}
	if !gap {
		sy.minutes.restore(&minutes, start)
		sy.seconds.restore(&seconds, start)
		if sy.last.ID == start {
			sy.last = newest
		}
	}
	sy.restored = true
	return true, nil
}

// arrived returns the trade r.MaxID, or an error while it can still arrive. gap
// says that it never will: ClickHouse reads the log in order and already has
// own, a later trade (0 for none).
func (r reader) arrived(own int64) (t market.Trade, gap bool, err error) {
	if own != 0 { // first, or both could arrive in between
		if _, gap, err = r.trade(own); err != nil {
			return t, false, err
		}
	}
	t, ok, err := r.trade(r.MaxID)
	if err != nil || ok {
		return t, false, err
	}
	if !gap {
		return t, false, fmt.Errorf("%w: ClickHouse does not have trade %d of %s yet", market.ErrTrades, r.MaxID, r.Sym)
	}
	return t, true, nil
}

// Trades returns the trades that r selects, the oldest first. It fails with
// market.ErrTrades if one of them can be missing.
func (s *Stats) Trades(ctx context.Context, sym *market.Symbol, r market.Range) ([]market.Trade, error) {
	p, err := s.state.Trades(sym, r)
	if err != nil || p.Older == 0 {
		return p.Items, err
	}
	older, err := s.older(ctx, sym, p.Source, p.Older, r, len(p.Items), false)
	if err != nil {
		return nil, err
	}
	return join(older, p.Items, r.Limit), nil
}

// AggTrades is Trades for aggregate trades. FromID is the ID of an aggregate,
// and a time selects aggregates by the time of their first trade.
func (s *Stats) AggTrades(ctx context.Context, sym *market.Symbol, r market.Range) ([]market.AggTrade, error) {
	p, err := s.state.AggTrades(sym, r)
	if err != nil || p.Older == 0 {
		return p.Items, err
	}
	older, err := s.older(ctx, sym, p.Source, p.Older, r, len(p.Items), true)
	if err != nil {
		return nil, err
	}
	return join(market.Aggregate(older), p.Items, r.Limit), nil
}

// join returns the first limit items of both. If the newest ones were asked
// for, there are not more.
func join[T any](older, newer []T, limit int) []T {
	all := append(older, newer...)
	return all[:min(limit, len(all))]
}

// older returns the trades of the part of rg that is not in memory: have items
// are, and newest is the newest trade that is not. aggs says that the items are
// aggregates and not trades.
func (s *Stats) older(ctx context.Context, sym *market.Symbol, source string, newest int64, rg market.Range, have int, aggs bool) ([]market.Trade, error) {
	r := pager{reader{ctx, s.history, Recorded{source, sym.Feed, newest}}, aggs, 2*rg.Limit + 2}
	if rg.FromID < 0 && rg.Start < 0 {
		if have == 0 && rg.End >= 0 {
			if err := r.endAt(rg.End); err != nil {
				return nil, err
			}
		}
		return r.newest(rg.Limit - have)
	}
	return r.first(rg)
}

type pager struct {
	reader
	aggs bool
	rows int // how many to read at once
}

// item returns the ID of the item that has the trade t.
func (r pager) item(t *market.Trade) int64 {
	if r.aggs {
		return t.AggID
	}
	return t.ID
}

// after returns a query for the items behind the one of t.
func (r pager) after(t *market.Trade) TradeQuery {
	q := TradeQuery{MinID: t.ID + 1}
	if r.aggs {
		q.MinAggID = t.AggID + 1
	}
	return q
}

// endAt sets MaxID to the last trade of the last item that begins at end or
// before, 0 if there is none.
func (r *pager) endAt(end int64) error {
	end = min(end, math.MaxInt64-1)
	q := TradeQuery{From: end + 1}
	last, ok, err := r.one(TradeQuery{To: end + 1, Newest: true})
	if err != nil {
		return err
	}
	if ok {
		q = r.after(&last)
	}
	next, ok, err := r.one(q)
	if err != nil {
		return err
	}
	if ok {
		r.MaxID = next.Prev
	}
	return nil
}

// newest returns the last n items up to MaxID. The trade before them must be
// there as well, or nothing would show that the first item is whole.
func (r pager) newest(n int) ([]market.Trade, error) {
	var out []market.Trade // the newest first
	items, id := 0, r.MaxID
	for id != 0 {
		r.MaxID = id
		rows, err := r.trades(TradeQuery{Newest: true, Limit: r.rows})
		if err != nil {
			return nil, err
		}
		if len(rows) == 0 || rows[0].ID != id {
			return nil, missing(nil)
		}
		for i := range rows {
			t := &rows[i]
			if t.ID != id {
				break
			}
			if len(out) == 0 || r.item(t) != r.item(&out[len(out)-1]) {
				if items == n {
					slices.Reverse(out)
					return out, nil
				}
				items++
			}
			out, id = append(out, *t), t.Prev
		}
	}
	slices.Reverse(out)
	return out, nil
}

// first returns the first items of rg up to MaxID, at most rg.Limit.
func (r pager) first(rg market.Range) ([]market.Trade, error) {
	q := TradeQuery{From: max(rg.Start, 0), Limit: r.rows}
	if r.aggs {
		q.MinAggID = rg.FromID
	} else {
		q.MinID = rg.FromID
	}
	rows, err := r.trades(q)
	if err != nil {
		return nil, err
	}
	// The trade before the range proves that nothing is missing at its start.
	id := r.MaxID
	if len(rows) > 0 {
		id = rows[0].Prev
	}
	var before market.Trade
	if id != 0 {
		var ok bool
		if before, ok, err = r.trade(id); err != nil {
			return nil, err
		}
		if !ok || r.item(&before) >= rg.FromID && before.Time >= rg.Start {
			return nil, missing(nil)
		}
	}
	var out []market.Trade
	items, last := 0, before
	for last.ID != r.MaxID {
		if len(rows) == 0 {
			return nil, missing(nil)
		}
		for i := range rows {
			t := &rows[i]
			if t.Prev != last.ID {
				return nil, missing(nil)
			}
			last = *t
			if before.ID != 0 && r.item(t) == r.item(&before) {
				continue // its item begins before the range
			}
			if len(out) == 0 || r.item(t) != r.item(&out[len(out)-1]) {
				if items == rg.Limit || rg.End >= 0 && t.Time > rg.End {
					return out, nil
				}
				items++
			}
			out = append(out, *t)
		}
		if rows, err = r.trades(TradeQuery{MinID: last.ID + 1, Limit: r.rows}); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// KlineRange selects klines by when they open. A field that the client did not
// send is -1. Without Start, the newest Limit bars up to End are selected, else
// the first ones.
type KlineRange struct {
	Interval   Interval
	Offset     time.Duration // of the time zone
	Start, End int64         // engine ts; End is the last nanosecond that is included
	Limit      int
}

// Klines returns the klines that rg selects, the oldest first. The present one
// is not closed. It fails with market.ErrTrades if a trade can be missing.
func (s *Stats) Klines(ctx context.Context, sym *market.Symbol, rg KlineRange) ([]Kline, error) {
	r := reader{ctx, s.history, Recorded{Sym: sym.Feed}}
	start, err := s.begins(r, sym, rg)
	if err != nil {
		return nil, err
	}
	var (
		opens    []int64
		end, now int64
		px       int64 // price before the bars
		mem      []Bar // the bars that are in memory
		since    int64 // where they begin
	)
	i := rg.Interval
	err = s.view(sym, func(sy *symbol, source string) error {
		now = sy.time
		if start > now {
			return nil
		}
		last := i.Start(now, rg.Offset)
		if rg.End >= 0 {
			last = min(last, i.Start(rg.End, rg.Offset))
		}
		ser := sy.series(i)
		if sy.start != 0 && ser.since == always && (len(ser.bars) == 0 || s.history == nil && ser.bars[0].T >= i.Next(last, rg.Offset)) {
			return market.ErrTrades // nothing says what was before the first own trade
		}
		if rg.Start >= 0 {
			if o := i.Start(start, rg.Offset); o < start {
				start = i.Next(o, rg.Offset)
			}
			opens = i.opens(start, last, rg.Offset, rg.Limit)
		} else {
			for o := last; len(opens) < rg.Limit; o = i.Start(o-1, rg.Offset) {
				opens = append(opens, o)
			}
			slices.Reverse(opens)
		}
		if len(opens) == 0 {
			return nil
		}
		end = i.Next(opens[len(opens)-1], rg.Offset)
		since = max(ser.since, opens[0])
		mem = gather(nil, opens, end, ser.from(since))
		if since == opens[0] {
			px = ser.priceBefore(since)
			return nil
		}
		r.Source, r.MaxID = source, ser.edge().id
		return nil
	})
	if err != nil || len(opens) == 0 {
		return []Kline{}, err
	}
	if since > opens[0] {
		if s.history == nil {
			return nil, missing(nil)
		}
		if end <= since { // the range can end before the memory begins
			next, ok, err := r.one(TradeQuery{From: end})
			if err != nil {
				return nil, err
			}
			if ok {
				r.MaxID = next.Prev
			}
		}
		step := time.Minute
		if i == Interval1s {
			step = time.Second
		}
		w, err := r.walk(RunQuery{Step: step, From: opens[0], Opens: opens})
		if err != nil {
			return nil, err
		}
		if w.missing != 0 {
			return nil, missing(nil)
		}
		px = w.before.Px
		mem = gather(gather(nil, opens, end, w.bars), opens, end, mem)
	}
	return klines(opens, end, mem, px, now), nil
}

// begins returns rg.Start, or the start of the first bar of the source if this
// is later.
func (s *Stats) begins(r reader, sym *market.Symbol, rg KlineRange) (int64, error) {
	if rg.Start < 0 {
		return rg.Start, nil
	}
	ask, first := false, int64(0)
	err := s.view(sym, func(sy *symbol, source string) error {
		ser := sy.series(rg.Interval)
		r.Source, r.MaxID = source, ser.edge().id
		ask = rg.Start < ser.since
		if ser.since == always && len(ser.bars) > 0 {
			first = ser.bars[0].T
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	if ask {
		if s.history == nil {
			return 0, missing(nil)
		}
		_, older, err := r.one(TradeQuery{To: max(rg.Start, 1), Newest: true})
		if err != nil {
			return 0, err
		}
		if older {
			return rg.Start, nil
		}
		t, ok, err := r.one(TradeQuery{From: rg.Start})
		if err != nil {
			return 0, err
		}
		if !ok || t.Prev != 0 {
			return 0, missing(nil)
		}
		first = t.Time
	}
	return max(rg.Start, rg.Interval.Start(first, rg.Offset)), nil
}

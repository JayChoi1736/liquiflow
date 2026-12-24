package market

import (
	"errors"
	"slices"
	"sort"
)

// MaxTrades is how many trades of a symbol stay in memory.
const MaxTrades = 10_000

// ErrTrades says that this gateway cannot give all trades that an answer
// needs. The answer is then an error, never a shorter list.
var ErrTrades = errors.New("trades are missing on this gateway")

// tape holds the newest published trades of a symbol without a gap. It gives
// up whole aggregates only, so its first aggregate is complete.
type tape struct {
	trades []Trade
	aggs   []AggTrade
	// known says that before is known: the newest recorded trade that is not
	// in trades, 0 if there is none. No aggregate up to beforeAgg is here.
	known             bool
	before, beforeAgg int64

	// last is the trade before the first one that this gateway has received
	// itself (L in gateway rule 10), and own that first one, 0 if there is
	// none yet.
	last, own int64
	filled    bool  // AddHistory has added what there is before own
	cut       int64 // an aggregate that lacks its first trades; it is left out
}

// begin forgets everything. The next trade follows last, whose aggregate is
// lastAgg.
func (t *tape) begin(last, lastAgg int64) {
	*t = tape{known: true, before: last, beforeAgg: lastAgg, last: last}
}

// newest returns the newest published trade, 0 if there is none or if it is
// not known.
func (t *tape) newest() int64 {
	if n := len(t.trades); n > 0 {
		return t.trades[n-1].ID
	}
	return t.before
}

// add adds a trade that has been published. If it names another trade than
// the newest one here, one is missing in the log. whole says that no trade of
// the same aggregate can then be missing.
func (t *tape) add(tr Trade, whole bool) {
	if !t.known || tr.Prev != t.newest() {
		t.begin(tr.Prev, tr.AggID-1)
		if !whole && tr.Prev != 0 {
			t.cut = tr.AggID
		}
	}
	if tr.AggID == t.cut {
		cut := t.cut
		t.begin(tr.ID, tr.AggID)
		t.cut = cut
		return
	}
	if t.own == 0 {
		t.own = tr.ID
	}
	t.trades = append(t.trades, tr)
	t.aggs = tr.addTo(t.aggs)
	t.trim()
}

func (t *tape) trim() {
	for len(t.trades) > MaxTrades && len(t.aggs) > 1 {
		first := t.aggs[0]
		n := 0
		for t.trades[n].AggID == first.ID {
			n++
		}
		t.trades, t.aggs = t.trades[n:], t.aggs[1:]
		t.before, t.beforeAgg = first.LastID, first.ID
	}
}

// prepend adds older trades that end at last. next is the trade before them.
func (t *tape) prepend(older []Trade, next int64) {
	t.trades = slices.Concat(older, t.trades)
	t.aggs = Aggregate(t.trades)
	t.before, t.beforeAgg = next, older[0].AggID-1
	t.trim()
}

// Range selects trades by count, by ID or by time. A field that the client did
// not send is -1, because 0 is a valid ID and a valid time. Without FromID and
// Start, the newest Limit trades up to End are selected, else the first ones.
type Range struct {
	Limit      int
	FromID     int64 // of a trade or an aggregate trade
	Start, End int64 // engine ts; End is the last nanosecond that is included
}

// Page is the part of an answer that is in memory, copied in one step. If
// Older is not 0, the range also needs trades up to this trade ID. Only
// ClickHouse has them, under Source, and its rows must form a chain from this
// trade to before the range.
type Page[T Trade | AggTrade] struct {
	Items  []T
	Older  int64
	Source string
}

// pick returns the part of r that is in items, and whether nothing older is
// needed. Items up to the ID edge may be missing; none says that none is.
func pick[T Trade | AggTrade](items []T, key func(*T) (id, time int64), r Range, edge int64, none bool) (part []T, complete bool) {
	first := func(match func(id, time int64) bool) int {
		return sort.Search(len(items), func(i int) bool { return match(key(&items[i])) })
	}
	to := len(items)
	if r.End >= 0 {
		to = first(func(_, time int64) bool { return time > r.End })
	}
	if r.FromID < 0 && r.Start < 0 {
		from := max(0, to-r.Limit)
		return slices.Clone(items[from:to]), none || to >= r.Limit
	}
	from := first(func(id, time int64) bool { return id >= r.FromID && time >= r.Start })
	complete = none || r.FromID > edge
	if len(items) > 0 {
		// A trade that is not here can have the same time as the first one.
		_, oldest := key(&items[0])
		complete = complete || r.Start > oldest
	}
	return slices.Clone(items[min(from, to):min(from+r.Limit, to)]), complete
}

func tradeKey(t *Trade) (id, time int64)  { return t.ID, t.Time }
func aggKey(a *AggTrade) (id, time int64) { return a.ID, a.Time }

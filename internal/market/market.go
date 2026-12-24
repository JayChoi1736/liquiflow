// Package market holds what a gateway knows about the market: the full book,
// the recent trades and aggregate trades, the best prices and the last price
// of each symbol. It copies every ID from the engine and proves, before
// anyone gets an answer, that no other gateway has shown a newer state. The
// rules are in docs/spot-api-architecture.md, section 2, "Rules for a
// gateway".
//
// State follows the events of one engine connection or of the Kafka log. Log
// reads that log for a State. Nothing here knows the formats of the spot API.
package market

import (
	"errors"
	"fmt"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

// Decimals is the number of decimals of every price and quantity in the API.
const Decimals = 8

// Symbol describes a symbol. It never changes. A symbol whose description
// changes is removed and another one takes its place.
type Symbol struct {
	Feed, Name      string // "BTC-USD", "BTCUSDT"
	Base, Quote     string
	PxDec, QtyDec   int   // a price tick is 10^-PxDec, a quantity unit 10^-QtyDec
	MinPx, PxStep   int64 // ticks
	MinQty, QtyStep int64 // quantity units
}

// newSymbols returns the symbols that h describes, in its order.
func newSymbols(h feed.Hello) ([]Symbol, error) {
	var out []Symbol
	seen := map[string]bool{}
	for _, i := range h.Instruments {
		s := Symbol{
			Feed: i.Sym, Name: i.Base + i.Quote, Base: i.Base, Quote: i.Quote, PxDec: i.PxDec, QtyDec: i.QtyDec,
			MinPx: i.MinPx, PxStep: i.PxStep, MinQty: i.MinQty, QtyStep: i.QtyStep,
		}
		if s.PxDec < 0 || s.PxDec > Decimals || s.QtyDec < 0 || s.QtyDec > Decimals {
			return nil, fmt.Errorf("symbol %s has %d price and %d quantity decimals, want 0 to %d", s.Feed, s.PxDec, s.QtyDec, Decimals)
		}
		if s.Name == "" || seen[s.Name] {
			return nil, fmt.Errorf("symbol %s has the name %q, which is empty or taken", s.Feed, s.Name)
		}
		seen[s.Name] = true
		out = append(out, s)
	}
	if len(out) == 0 {
		return nil, errors.New("hello describes no symbols")
	}
	return out, nil
}

// Level is a price in ticks with the total quantity that rests there.
type Level struct{ Px, Qty int64 }

// Trade is a trade as the engine has reported it.
type Trade struct {
	ID, AggID, Px, Qty int64
	Prev               int64 // the recorded trade of the symbol before it, 0 for none
	Time               int64 // engine ts in nanoseconds
	BuyerMaker         bool
}

// AggTrade is the sum of the trades with one AggID: those of one taker order
// at one price. Time is that of the first one.
type AggTrade struct {
	ID, FirstID, LastID, Px, Qty, Time int64
	BuyerMaker                         bool
}

// addTo adds t to the aggregate at the end of aggs, or begins another one.
func (t Trade) addTo(aggs []AggTrade) []AggTrade {
	if n := len(aggs); n > 0 && aggs[n-1].ID == t.AggID {
		aggs[n-1].LastID = t.ID
		aggs[n-1].Qty += t.Qty
		return aggs
	}
	return append(aggs, AggTrade{
		ID: t.AggID, FirstID: t.ID, LastID: t.ID, Px: t.Px, Qty: t.Qty, Time: t.Time, BuyerMaker: t.BuyerMaker,
	})
}

// Aggregate returns the aggregates of trades, which are in the order of their IDs.
func Aggregate(trades []Trade) (aggs []AggTrade) {
	for _, t := range trades {
		aggs = t.addTo(aggs)
	}
	return aggs
}

// BBO is the best bid and ask. A zero Level is an empty side.
type BBO struct{ Bid, Ask Level }

// Update is the effect of one order action, or of a merge after a hole in the
// log.
type Update struct {
	Sym *Symbol
	// FirstID and LastID are the update IDs of the book that this update
	// covers. A depth batch must include them even if Bids and Asks are empty:
	// a merge can find the same levels under a higher ID. FirstID is 0 if the
	// book has not changed, because the update only has trades.
	FirstID, LastID int64
	Time            int64 // engine ts
	Trades          []Trade
	AggTrades       []AggTrade
	Bids, Asks      []Level // changed levels with their new totals; 0 removes one
	BBO             *BBO    // nil if unchanged
}

// Windows are the lengths of the depth batches, the shortest one first. Batches
// of one length end at the same records on every gateway. Those that are
// shorter than heartbeatGap also end on time if no record arrives.
var Windows = []time.Duration{10 * time.Millisecond, 50 * time.Millisecond, 100 * time.Millisecond, time.Second}

const (
	heartbeatGap = 100 * time.Millisecond // the engine is never silent for longer
	// maxDelay is how much later than others an event may arrive and still
	// be in the batch of its window.
	maxDelay = 5 * time.Millisecond
)

// Listener receives every change in order. The calls never overlap. They must
// not block, keep the slices, or call Sync or a method that changes the State.
type Listener interface {
	// OnUpdate is called when the queries for the book already show the
	// update. Those for trades show it after OnUpdate has returned, so a
	// client never gets a trade from a query before its stream has it.
	OnUpdate(*Update)
	// OnBatchEnd ends the depth batches of this window length: the engine ts
	// has entered a new window, a short window has ended without an event,
	// the log has a hole, or a merge was delivered.
	OnBatchEnd(window time.Duration)
	// OnTime says that the feed time of the symbol has entered a new second.
	// It comes after the trades of an action that was open at that moment.
	OnTime(sym *Symbol, ts int64)
	// OnRemoved closes the streams of a symbol that the engine has dropped.
	// Symbols already lacks it, and subscriptions must check that after they
	// have been added.
	OnRemoved(*Symbol)
	// OnRestart closes all streams, because nothing proves any more that they
	// are current. Err already says so, and subscriptions must check it after
	// they have been added. If the State itself starts again, OnBatchEnd and
	// a Trade.Prev that does not continue the trades before tell the rest.
	OnRestart()
}

type noListener struct{}

func (noListener) OnUpdate(*Update)         {}
func (noListener) OnBatchEnd(time.Duration) {}
func (noListener) OnTime(*Symbol, int64)    {}
func (noListener) OnRemoved(*Symbol)        {}
func (noListener) OnRestart()               {}

package spot

import (
	"errors"
	"log/slog"
	"math"
	"strings"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/fanout"
	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/sbe"
)

// sbePrefix begins the names of the SBE streams in the Registry. A JSON stream
// with the same name for clients has another speed and other messages, so the
// two are not variants of one stream. Clients never see the prefix.
const sbePrefix = "sbe:"

// sbeKinds are the SBE streams of each symbol, as kinds are the JSON streams.
var sbeKinds = map[string]fanout.Mode{
	"trade":      fanout.Ordered,
	"bestBidAsk": fanout.Latest,
	"depth":      fanout.Ordered,
	"depth20":    fanout.Latest,
}

const (
	sbeDiffWindow    = 10 * time.Millisecond
	sbePartialWindow = 50 * time.Millisecond
	sbePartialDepth  = 20
)

// sbeExponents make each mantissa the digits of the number in the JSON streams.
var sbeExponents = sbe.Exponents{PriceExponent: -market.Decimals, QtyExponent: -market.Decimals}

var errTooLarge = errors.New("a price or quantity needs more than 64 bits")

// sbeStreams has the SBE streams of one symbol. The slices are reused for each
// message.
type sbeStreams struct {
	sym                        *market.Symbol
	trade, best, diff, partial *fanout.Stream
	batch                      depthBatch // of the diff stream
	trades                     []sbe.StreamTrade
	bids, asks                 []sbe.Level
	pxMantissa, qtyMantissa    int64 // of one tick and of one quantity unit
	tooLarge                   bool  // a number of the message did not fit
}

func (s *Streams) sbeOf(sym *market.Symbol) *sbeStreams {
	mantissa := func(dec int) int64 { return int64(math.Pow10(market.Decimals - dec)) }
	return &sbeStreams{
		sym: sym, pxMantissa: mantissa(sym.PxDec), qtyMantissa: mantissa(sym.QtyDec),
		trade: s.sbeStream(sym, "trade"), best: s.sbeStream(sym, "bestBidAsk"),
		diff: s.sbeStream(sym, "depth"), partial: s.sbeStream(sym, "depth20"),
	}
}

func (s *Streams) sbeStream(sym *market.Symbol, kind string) *fanout.Stream {
	return s.Registry.Stream(sbePrefix+strings.ToLower(sym.Name)+"@"+kind, sbeKinds[kind])
}

// publishSBE sends one message. If the schema has no room for it, the stream
// ends, because its clients would otherwise miss the message without a sign.
func (s *Streams) publishSBE(y *sbeStreams, st *fanout.Stream, encode func(dst []byte) ([]byte, error)) {
	var err error
	st.Publish(func(fanout.Variant) *fanout.Frame {
		y.tooLarge = false
		s.buf, err = encode(s.buf[:0])
		if err == nil && y.tooLarge {
			err = errTooLarge
		}
		if err != nil {
			return nil
		}
		return fanout.NewFrame(true, s.buf)
	})
	if err != nil {
		slog.Error("SBE stream closed: a message does not fit the schema", "stream", st.Name(), "err", err)
		st.Close(statusRestart, restartReason)
	}
}

func (s *Streams) updateSBE(y *sbeStreams, up *market.Update) {
	// A message has one transactTime for all its trades.
	for trades := up.Trades; len(trades) > 0; {
		n := 1
		for n < len(trades) && sbeTime(trades[n].Time) == sbeTime(trades[0].Time) {
			n++
		}
		s.publishSBE(y, y.trade, func(dst []byte) ([]byte, error) { return y.appendTrades(dst, up.Time, trades[:n]) })
		trades = trades[n:]
	}
	if up.BBO != nil {
		s.publishSBE(y, y.best, func(dst []byte) ([]byte, error) { return y.appendBest(dst, up) })
	}
	if up.FirstID != 0 {
		y.batch.add(up)
	}
}

func (s *Streams) endBatchSBE(y *sbeStreams, window time.Duration) {
	switch window {
	case sbeDiffWindow:
		if y.batch.first != 0 {
			s.publishSBE(y, y.diff, y.appendDiff)
			y.batch.clear()
		}
	case sbePartialWindow:
		u, bids, asks, err := s.State.Depth(y.sym, sbePartialDepth)
		if err != nil {
			return
		}
		s.publishSBE(y, y.partial, func(dst []byte) ([]byte, error) {
			return sbe.DepthSnapshotStreamEvent{
				EventTime: sbeTime(s.State.Time()), BookUpdateID: u, Exponents: sbeExponents,
				Bids: y.levels(&y.bids, bids), Asks: y.levels(&y.asks, asks), Symbol: y.sym.Name,
			}.AppendSBE(dst)
		})
	}
}

func (y *sbeStreams) appendTrades(dst []byte, now int64, trades []market.Trade) ([]byte, error) {
	y.trades = y.trades[:0]
	for _, t := range trades {
		l := y.level(market.Level{Px: t.Px, Qty: t.Qty})
		y.trades = append(y.trades, sbe.StreamTrade{ID: t.ID, Price: l.Price, Qty: l.Qty, IsBuyerMaker: t.BuyerMaker})
	}
	return sbe.TradesStreamEvent{
		EventTime: sbeTime(now), TransactTime: sbeTime(trades[0].Time), Exponents: sbeExponents,
		Trades: y.trades, Symbol: y.sym.Name,
	}.AppendSBE(dst)
}

func (y *sbeStreams) appendBest(dst []byte, up *market.Update) ([]byte, error) {
	bid, ask := y.level(up.BBO.Bid), y.level(up.BBO.Ask)
	return sbe.BestBidAskStreamEvent{
		EventTime: sbeTime(up.Time), BookUpdateID: up.LastID, Exponents: sbeExponents,
		BidPrice: bid.Price, BidQty: bid.Qty, AskPrice: ask.Price, AskQty: ask.Qty, Symbol: y.sym.Name,
	}.AppendSBE(dst)
}

func (y *sbeStreams) appendDiff(dst []byte) ([]byte, error) {
	b := &y.batch
	return sbe.DepthDiffStreamEvent{
		EventTime: sbeTime(b.time), FirstBookUpdateID: b.first, LastBookUpdateID: b.last, Exponents: sbeExponents,
		Bids: y.levels(&y.bids, b.bids), Asks: y.levels(&y.asks, b.asks), Symbol: y.sym.Name,
	}.AppendSBE(dst)
}

// levels converts one side of a book into buf.
func (y *sbeStreams) levels(buf *[]sbe.Level, side []market.Level) []sbe.Level {
	*buf = (*buf)[:0]
	for _, l := range side {
		*buf = append(*buf, y.level(l))
	}
	return *buf
}

func (y *sbeStreams) level(l market.Level) sbe.Level {
	y.tooLarge = y.tooLarge || l.Px > math.MaxInt64/y.pxMantissa || l.Qty > math.MaxInt64/y.qtyMantissa
	return sbe.Level{Price: l.Px * y.pxMantissa, Qty: l.Qty * y.qtyMantissa}
}

func sbeTime(ts int64) sbe.Micros { return sbe.Micros(ts / int64(time.Microsecond)) }

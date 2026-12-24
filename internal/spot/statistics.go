package spot

import (
	"context"
	"fmt"
	"strconv"

	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/stats"
)

// view returns what f reads from the values of sym.
func view[T any](s *stats.Stats, sym *market.Symbol, f func(*stats.View) (T, error)) (value T, err error) {
	if e := s.View(sym, func(v *stats.View) { value, err = f(v) }); e != nil {
		return value, e
	}
	return value, err
}

func (a *API) avgPrice(p *params) (int, answer) {
	return 2, a.one(p.symbol(), func(_ context.Context, sym *market.Symbol) (Result, error) {
		avg, err := view(a.stats, sym, func(v *stats.View) (stats.Average, error) { return v.AvgPrice(sym) })
		return avgPrice(avg), err
	})
}

type avgPrice stats.Average

func (r avgPrice) AppendJSON(dst []byte, microseconds bool) []byte {
	dst = append(dst, `{"mins":`...)
	dst = strconv.AppendInt(dst, int64(r.Minutes), 10)
	dst = append(dst, `,"price":"`...)
	dst = market.AppendDecimal(dst, r.Price, market.Decimals)
	dst = append(dst, `","closeTime":`...)
	dst = appendTime(dst, r.Time, microseconds)
	return append(dst, '}')
}

func (a *API) ticker24h(p *params) (int, answer) {
	sel, mini := p.tickers()
	weight := 2
	switch n := len(sel.names); {
	case n == 0 || n > 100:
		weight = 80
	case n > 20:
		weight = 40
	}
	return weight, each(a, sel, tickersOf(true, mini), func(_ context.Context, sym *market.Symbol) (ticker, error) {
		t, err := view(a.stats, sym, (*stats.View).Day)
		r := ticker{sym: sym, Ticker: t, mini: mini}
		if err == nil && !mini {
			r.best = new(market.BBO)
			_, *r.best, err = a.market.BBO(sym)
		}
		return r, err
	})
}

func (a *API) tickerTradingDay(p *params) (int, answer) {
	zone := p.timeZone()
	return a.tickerOf(p, func(v *stats.View) (stats.Ticker, error) { return v.TradingDay(zone) })
}

func (a *API) tickerWindow(p *params) (int, answer) {
	size := p.windowSize()
	return a.tickerOf(p, func(v *stats.View) (stats.Ticker, error) { return v.Window(size) })
}

// tickerOf answers with the window that get reads. The request must name its
// symbols.
func (a *API) tickerOf(p *params, get func(*stats.View) (stats.Ticker, error)) (int, answer) {
	sel, mini := p.tickers()
	if sel.names == nil {
		p.fail(badRequest(codeMandatoryParam, "This path needs the parameter symbol or symbols."))
	}
	return 4 * min(max(len(sel.names), 1), 50), each(a, sel, tickersOf(false, mini), func(_ context.Context, sym *market.Symbol) (ticker, error) {
		t, err := view(a.stats, sym, get)
		return ticker{sym: sym, Ticker: t, mini: mini}, err
	})
}

// ticker is the statistics of a window.
type ticker struct {
	sym *market.Symbol
	stats.Ticker
	mini bool        // of the type MINI, which has less fields
	best *market.BBO // only in the full ticker of 24 hours, which has more
}

func (r ticker) AppendJSON(dst []byte, microseconds bool) []byte {
	number := func(name string, v int64, dec int) {
		dst = append(dst, `,"`...)
		dst = append(dst, name...)
		dst = append(dst, `":"`...)
		dst = market.AppendDecimal(dst, v, dec)
		dst = append(dst, '"')
	}
	pxDec, qtyDec := r.sym.PxDec, r.sym.QtyDec
	dst = append(dst, `{"symbol":`...)
	dst = appendString(dst, r.sym.Name)
	if !r.mini {
		number("priceChange", r.Change(), pxDec)
		dst = append(dst, `,"priceChangePercent":"`...)
		dst = appendPercent(dst, r.ChangePercent())
		dst = append(dst, '"')
		number("weightedAvgPrice", r.AvgPrice(r.sym), market.Decimals)
	}
	if r.best != nil {
		number("prevClosePrice", r.PrevClose, pxDec)
		number("lastPrice", r.Close, pxDec)
		number("lastQty", r.LastQty, qtyDec)
		number("bidPrice", r.best.Bid.Px, pxDec)
		number("bidQty", r.best.Bid.Qty, qtyDec)
		number("askPrice", r.best.Ask.Px, pxDec)
		number("askQty", r.best.Ask.Qty, qtyDec)
	}
	number("openPrice", r.Open, pxDec)
	number("highPrice", r.High, pxDec)
	number("lowPrice", r.Low, pxDec)
	if r.best == nil {
		number("lastPrice", r.Close, pxDec)
	}
	number("volume", r.Volume, qtyDec)
	dst = append(dst, `,"quoteVolume":"`...)
	dst = r.Quote.AppendDecimal(dst, pxDec+qtyDec)
	dst = append(dst, `","openTime":`...)
	dst = appendTime(dst, r.T, microseconds)
	dst = append(dst, `,"closeTime":`...)
	dst = appendTime(dst, r.CloseTime, microseconds)
	first, last := r.First, r.Last
	if r.Count == 0 {
		first, last = -1, -1 // 0 can be the ID of a trade
	}
	dst = append(dst, `,"firstId":`...)
	dst = strconv.AppendInt(dst, first, 10)
	dst = append(dst, `,"lastId":`...)
	dst = strconv.AppendInt(dst, last, 10)
	dst = append(dst, `,"count":`...)
	dst = strconv.AppendInt(dst, r.Count, 10)
	return append(dst, '}')
}

// appendPercent appends v, which is in thousandths of a percent, in percent with
// 3 decimals.
func appendPercent(dst []byte, v int64) []byte {
	if v < 0 {
		dst, v = append(dst, '-'), -v
	}
	return fmt.Appendf(dst, "%d.%03d", v/1000, v%1000)
}

package spot

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/sbe"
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

// AppendSBE always has the time. JSON shows 0 for a symbol that has never
// traded, and null would stand for -1.
func (r avgPrice) AppendSBE(dst []byte) ([]byte, error) {
	return sbe.AveragePriceResponse{
		Mins: int64(r.Minutes), PriceExponent: sbeExponents.PriceExponent,
		Price: when(r.Price != 0, r.Price), CloseTime: sbe.Some(sbeTime(r.Time)),
	}.AppendSBE(dst)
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
		r := ticker{sym: sym, Ticker: t, day: true, mini: mini}
		if err == nil && !mini {
			r.best = new(market.BBO)
			_, *r.best, err = a.market.BBO(sym)
		}
		return r, err
	})
}

// tickerTradingDay returns the plan for the statistics of a day. needs is that
// of tickerOf.
func tickerTradingDay(needs ...string) func(*API, *params) (int, answer) {
	return func(a *API, p *params) (int, answer) {
		zone := p.timeZone()
		return a.tickerOf(p, needs, func(v *stats.View) (stats.Ticker, error) { return v.TradingDay(zone) })
	}
}

// tickerWindow is like tickerTradingDay for a window that ends now.
func tickerWindow(needs ...string) func(*API, *params) (int, answer) {
	return func(a *API, p *params) (int, answer) {
		size := p.windowSize()
		return a.tickerOf(p, needs, func(v *stats.View) (stats.Ticker, error) { return v.Window(size) })
	}
}

// tickerOf answers with the window that get reads. The request must have one of
// the parameters in needs, if there are any. Without symbol and symbols, it is
// about all symbols.
func (a *API) tickerOf(p *params, needs []string, get func(*stats.View) (stats.Ticker, error)) (int, answer) {
	sel, mini := p.tickers()
	requested := len(sel.names)
	switch {
	case needs != nil && !slices.ContainsFunc(needs, p.has):
		p.fail(badRequest(codeMandatoryParam, "This path needs the parameter %s.", strings.Join(needs, " or ")))
	case sel.names == nil:
		requested = len(a.market.Symbols())
	}
	return 4 * min(max(requested, 1), 50), each(a, sel, tickersOf(false, mini), func(_ context.Context, sym *market.Symbol) (ticker, error) {
		t, err := view(a.stats, sym, get)
		return ticker{sym: sym, Ticker: t, mini: mini}, err
	})
}

// ticker is the statistics of a window.
type ticker struct {
	sym *market.Symbol
	stats.Ticker
	day  bool        // of ticker/24hr, which has its own SBE messages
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

func (r ticker) AppendSBE(dst []byte) ([]byte, error) {
	var f fixed
	var m sbe.Message
	switch {
	case r.day && r.mini:
		m = sbe.Ticker24hSymbolMiniResponse(r.miniSBE(&f))
	case r.day:
		m = sbe.Ticker24hSymbolFullResponse(r.daySBE(&f))
	case r.mini:
		m = sbe.TickerSymbolMiniResponse(r.miniSBE(&f))
	default:
		m = sbe.TickerSymbolFullResponse(r.fullSBE(&f))
	}
	return f.encode(dst, m)
}

// tickersOf returns the message for several tickers of one kind.
func tickersOf(day, mini bool) group[ticker] {
	return func(f *fixed, items []ticker) sbe.Message {
		switch {
		case day && mini:
			return sbe.Ticker24hMiniResponse{Tickers: convert(f, items, ticker.miniSBE)}
		case day:
			return sbe.Ticker24hFullResponse{Tickers: convert(f, items, ticker.daySBE)}
		case mini:
			return sbe.TickerMiniResponse{Tickers: convert(f, items, ticker.miniSBE)}
		}
		return sbe.TickerFullResponse{Tickers: convert(f, items, ticker.fullSBE)}
	}
}

func (r ticker) miniSBE(f *fixed) sbe.TickerMini {
	traded := r.Count != 0
	return sbe.TickerMini{
		Exponents: sbeExponents, Symbol: r.sym.Name,
		OpenPrice: when(traded, f.price(r.sym, r.Open)), HighPrice: when(traded, f.price(r.sym, r.High)),
		LowPrice: when(traded, f.price(r.sym, r.Low)), LastPrice: when(traded, f.price(r.sym, r.Close)),
		Volume: f.volume(r.sym, r.Volume), QuoteVolume: f.quote(r.sym, r.Quote),
		OpenTime: sbeTime(r.T), CloseTime: sbeTime(r.CloseTime),
		FirstID: when(traded, r.First), LastID: when(traded, r.Last), NumTrades: r.Count,
	}
}

func (r ticker) fullSBE(f *fixed) sbe.TickerFull {
	t, traded := r.miniSBE(f), r.Count != 0
	return sbe.TickerFull{
		Exponents: t.Exponents, Symbol: t.Symbol,
		PriceChange:        when(traded, f.price(r.sym, r.Change())),
		PriceChangePercent: when(traded, float32(r.ChangePercent())/1000),
		WeightedAvgPrice:   when(traded, r.AvgPrice(r.sym)),
		OpenPrice:          t.OpenPrice, HighPrice: t.HighPrice, LowPrice: t.LowPrice, LastPrice: t.LastPrice,
		Volume: t.Volume, QuoteVolume: t.QuoteVolume, OpenTime: t.OpenTime, CloseTime: t.CloseTime,
		FirstID: t.FirstID, LastID: t.LastID, NumTrades: t.NumTrades,
	}
}

func (r ticker) daySBE(f *fixed) sbe.Ticker24hFull {
	t, best := r.fullSBE(f), bookTicker{r.sym, *r.best}.sbe(f)
	return sbe.Ticker24hFull{
		Exponents: t.Exponents, Symbol: t.Symbol,
		PriceChange: t.PriceChange, PriceChangePercent: t.PriceChangePercent, WeightedAvgPrice: t.WeightedAvgPrice,
		PrevClosePrice: when(r.PrevClose != 0, f.price(r.sym, r.PrevClose)), LastQty: f.volume(r.sym, r.LastQty),
		BidPrice: best.BidPrice, BidQty: best.BidQty, AskPrice: best.AskPrice, AskQty: best.AskQty,
		OpenPrice: t.OpenPrice, HighPrice: t.HighPrice, LowPrice: t.LowPrice, LastPrice: t.LastPrice,
		Volume: t.Volume, QuoteVolume: t.QuoteVolume, OpenTime: t.OpenTime, CloseTime: t.CloseTime,
		FirstID: t.FirstID, LastID: t.LastID, NumTrades: t.NumTrades,
	}
}

// appendPercent appends v, which is in thousandths of a percent, in percent with
// 3 decimals.
func appendPercent(dst []byte, v int64) []byte {
	if v < 0 {
		dst, v = append(dst, '-'), -v
	}
	return fmt.Appendf(dst, "%d.%03d", v/1000, v%1000)
}

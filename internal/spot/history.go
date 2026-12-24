package spot

import (
	"context"
	"strconv"

	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/stats"
)

func (a *API) historicalTrades(p *params) (int, answer) {
	sel := p.symbol()
	r := market.Range{Limit: p.limit(500, 1000), FromID: p.number("fromId", 64, -1), Start: -1, End: -1}
	return 25, a.each(sel, func(ctx context.Context, sym *market.Symbol) (Result, error) {
		items, err := a.stats.Trades(ctx, sym, r)
		return trades{sym, items}, err
	})
}

func (a *API) aggTrades(p *params) (int, answer) {
	sel := p.symbol()
	r := market.Range{Limit: p.limit(500, 1000), FromID: p.number("fromId", 64, -1)}
	r.Start, r.End = p.period()
	if p.has("fromId") && (p.has("startTime") || p.has("endTime")) {
		p.fail(badRequest(codeBadCombination, "Use either fromId or a time range, not both."))
	}
	return 4, a.each(sel, func(ctx context.Context, sym *market.Symbol) (Result, error) {
		items, err := a.stats.AggTrades(ctx, sym, r)
		return aggTrades{sym, items}, err
	})
}

type aggTrades struct {
	sym   *market.Symbol
	items []market.AggTrade // oldest first
}

func (r aggTrades) AppendJSON(dst []byte, microseconds bool) []byte {
	dst = append(dst, '[')
	for i, t := range r.items {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, `{"a":`...)
		dst = strconv.AppendInt(dst, t.ID, 10)
		dst = append(dst, `,"p":"`...)
		dst = market.AppendDecimal(dst, t.Px, r.sym.PxDec)
		dst = append(dst, `","q":"`...)
		dst = market.AppendDecimal(dst, t.Qty, r.sym.QtyDec)
		dst = append(dst, `","f":`...)
		dst = strconv.AppendInt(dst, t.FirstID, 10)
		dst = append(dst, `,"l":`...)
		dst = strconv.AppendInt(dst, t.LastID, 10)
		dst = append(dst, `,"T":`...)
		dst = appendTime(dst, t.Time, microseconds)
		dst = append(dst, `,"m":`...)
		dst = strconv.AppendBool(dst, t.BuyerMaker)
		dst = append(dst, `,"M":true}`...) // the engine has one book
	}
	return append(dst, ']')
}

// klines answers klines and uiKlines. The documentation does not say how
// Binance changes the latter for charts, so both have the same bars here.
func (a *API) klines(p *params) (int, answer) {
	sel := p.symbol()
	r := stats.KlineRange{Interval: p.interval(), Offset: p.timeZone(), Limit: p.limit(500, 1000)}
	r.Start, r.End = p.period()
	return 2, a.each(sel, func(ctx context.Context, sym *market.Symbol) (Result, error) {
		items, err := a.stats.Klines(ctx, sym, r)
		return klines{sym, items}, err
	})
}

type klines struct {
	sym   *market.Symbol
	items []stats.Kline // oldest first
}

func (r klines) AppendJSON(dst []byte, microseconds bool) []byte {
	dst = append(dst, '[')
	for i := range r.items {
		k := &r.items[i]
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, '[')
		dst = appendTime(dst, k.T, microseconds)
		for _, px := range [...]int64{k.Open, k.High, k.Low, k.Close} {
			dst = append(dst, `,"`...)
			dst = market.AppendDecimal(dst, px, r.sym.PxDec)
			dst = append(dst, '"')
		}
		dst = append(dst, `,"`...)
		dst = market.AppendDecimal(dst, k.Volume, r.sym.QtyDec)
		dst = append(dst, `",`...)
		dst = appendTime(dst, k.CloseTime, microseconds)
		dst = append(dst, `,"`...)
		dst = k.Quote.AppendDecimal(dst, r.sym.PxDec+r.sym.QtyDec)
		dst = append(dst, `",`...)
		dst = strconv.AppendInt(dst, k.Count, 10)
		dst = append(dst, `,"`...)
		dst = market.AppendDecimal(dst, k.BuyVolume, r.sym.QtyDec)
		dst = append(dst, `","`...)
		dst = k.BuyQuote.AppendDecimal(dst, r.sym.PxDec+r.sym.QtyDec)
		dst = append(dst, `","0"]`...) // the last element has no meaning
	}
	return append(dst, ']')
}

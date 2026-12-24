package spot

import (
	"context"
	"strconv"

	"github.com/JayChoi1736/liquiflow/internal/market"
)

func (a *API) depth(p *params) (int, answer) {
	sel, limit := p.symbol(), p.limit(100, 7500)
	weight := 500
	switch {
	case limit <= 100:
		weight = 5
	case limit <= 500:
		weight = 25
	case limit <= 1000:
		weight = 50
	case limit <= 5000:
		weight = 250
	}
	return weight, a.one(sel, func(_ context.Context, sym *market.Symbol) (Result, error) {
		u, bids, asks, err := a.market.Depth(sym, limit)
		return depth{sym, u, bids, asks}, err
	})
}

type depth struct {
	sym          *market.Symbol
	lastUpdateID int64
	bids, asks   []market.Level // best first
}

func (r depth) AppendJSON(dst []byte, _ bool) []byte {
	dst = append(dst, `{"lastUpdateId":`...)
	dst = strconv.AppendInt(dst, r.lastUpdateID, 10)
	dst = append(dst, `,"bids":`...)
	dst = appendLevels(dst, r.sym, r.bids)
	dst = append(dst, `,"asks":`...)
	dst = appendLevels(dst, r.sym, r.asks)
	return append(dst, '}')
}

// appendLevels appends each level as [price, quantity].
func appendLevels(dst []byte, sym *market.Symbol, levels []market.Level) []byte {
	dst = append(dst, '[')
	for i, l := range levels {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, `["`...)
		dst = market.AppendDecimal(dst, l.Px, sym.PxDec)
		dst = append(dst, `","`...)
		dst = market.AppendDecimal(dst, l.Qty, sym.QtyDec)
		dst = append(dst, `"]`...)
	}
	return append(dst, ']')
}

func (a *API) trades(p *params) (int, answer) {
	sel, limit := p.symbol(), p.limit(500, 1000)
	return 25, a.one(sel, func(_ context.Context, sym *market.Symbol) (Result, error) {
		page, err := a.market.Trades(sym, market.Range{Limit: limit, FromID: -1, Start: -1, End: -1})
		if err == nil && page.Older != 0 {
			err = market.ErrTrades // a shorter list would deny trades that exist
		}
		return trades{sym, page.Items}, err
	})
}

type trades struct {
	sym   *market.Symbol
	items []market.Trade // oldest first
}

func (r trades) AppendJSON(dst []byte, microseconds bool) []byte {
	dst = append(dst, '[')
	for i, t := range r.items {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, `{"id":`...)
		dst = strconv.AppendInt(dst, t.ID, 10)
		dst = append(dst, `,"price":"`...)
		dst = market.AppendDecimal(dst, t.Px, r.sym.PxDec)
		dst = append(dst, `","qty":"`...)
		dst = market.AppendDecimal(dst, t.Qty, r.sym.QtyDec)
		dst = append(dst, `","quoteQty":"`...)
		dst = r.sym.AppendNotional(dst, t.Px, t.Qty)
		dst = append(dst, `","time":`...)
		dst = appendTime(dst, t.Time, microseconds)
		dst = append(dst, `,"isBuyerMaker":`...)
		dst = strconv.AppendBool(dst, t.BuyerMaker)
		dst = append(dst, `,"isBestMatch":true}`...) // the engine has one book
	}
	return append(dst, ']')
}

// tickerWeight is the weight of the tickers for the last and the best prices.
func tickerWeight(sel selection) int {
	if sel.single {
		return 2
	}
	return 4
}

func (a *API) tickerPrice(p *params) (int, answer) {
	sel := p.symbols()
	return tickerWeight(sel), each(a, sel, priceTickers, func(_ context.Context, sym *market.Symbol) (priceTicker, error) {
		last, _, err := a.market.LastTrade(sym) // a price of 0 says that there was no trade
		return priceTicker{sym, last.Px}, err
	})
}

type priceTicker struct {
	sym *market.Symbol
	px  int64
}

func (r priceTicker) AppendJSON(dst []byte, _ bool) []byte {
	dst = append(dst, `{"symbol":`...)
	dst = appendString(dst, r.sym.Name)
	dst = append(dst, `,"price":"`...)
	dst = market.AppendDecimal(dst, r.px, r.sym.PxDec)
	return append(dst, `"}`...)
}

func (a *API) tickerBook(p *params) (int, answer) {
	sel := p.symbols()
	return tickerWeight(sel), each(a, sel, bookTickers, func(_ context.Context, sym *market.Symbol) (bookTicker, error) {
		_, best, err := a.market.BBO(sym)
		return bookTicker{sym, best}, err
	})
}

type bookTicker struct {
	sym  *market.Symbol
	best market.BBO // an empty side has the price and the quantity 0
}

func (r bookTicker) AppendJSON(dst []byte, _ bool) []byte {
	dst = append(dst, `{"symbol":`...)
	dst = appendString(dst, r.sym.Name)
	dst = append(dst, `,"bidPrice":"`...)
	dst = market.AppendDecimal(dst, r.best.Bid.Px, r.sym.PxDec)
	dst = append(dst, `","bidQty":"`...)
	dst = market.AppendDecimal(dst, r.best.Bid.Qty, r.sym.QtyDec)
	dst = append(dst, `","askPrice":"`...)
	dst = market.AppendDecimal(dst, r.best.Ask.Px, r.sym.PxDec)
	dst = append(dst, `","askQty":"`...)
	dst = market.AppendDecimal(dst, r.best.Ask.Qty, r.sym.QtyDec)
	return append(dst, `"}`...)
}

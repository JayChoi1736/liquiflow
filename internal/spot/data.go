package spot

import (
	"context"
	"strconv"

	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/sbe"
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

func (r depth) AppendSBE(dst []byte) ([]byte, error) {
	var f fixed
	return f.encode(dst, sbe.DepthResponse{
		LastUpdateID: r.lastUpdateID, Exponents: sbeExponents,
		Bids: f.levels(r.sym, r.bids), Asks: f.levels(r.sym, r.asks),
	})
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

func (r trades) AppendSBE(dst []byte) ([]byte, error) {
	var f fixed
	return f.encode(dst, sbe.TradesResponse{Exponents: sbeExponents, Trades: convert(&f, r.items, r.trade)})
}

func (r trades) trade(t market.Trade, f *fixed) sbe.Trade {
	return sbe.Trade{
		ID: t.ID, Price: f.price(r.sym, t.Px), Qty: f.qty(r.sym, t.Qty), QuoteQty: f.notional(r.sym, t.Px, t.Qty),
		Time: sbeTime(t.Time), IsBuyerMaker: t.BuyerMaker,
	}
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

func (r priceTicker) AppendSBE(dst []byte) ([]byte, error) {
	var f fixed
	return f.encode(dst, sbe.PriceTickerSymbolResponse(r.sbe(&f)))
}

func (r priceTicker) sbe(f *fixed) sbe.PriceTicker {
	return sbe.PriceTicker{
		PriceExponent: sbeExponents.PriceExponent, Price: when(r.px != 0, f.price(r.sym, r.px)), Symbol: r.sym.Name,
	}
}

func priceTickers(f *fixed, items []priceTicker) sbe.Message {
	return sbe.PriceTickerResponse{Tickers: convert(f, items, priceTicker.sbe)}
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

func (r bookTicker) AppendSBE(dst []byte) ([]byte, error) {
	var f fixed
	return f.encode(dst, sbe.BookTickerSymbolResponse(r.sbe(&f)))
}

func (r bookTicker) sbe(f *fixed) sbe.BookTicker {
	bid, ask := r.best.Bid, r.best.Ask
	return sbe.BookTicker{
		Exponents: sbeExponents, Symbol: r.sym.Name,
		BidPrice: when(bid.Qty != 0, f.price(r.sym, bid.Px)), BidQty: f.qty(r.sym, bid.Qty),
		AskPrice: when(ask.Qty != 0, f.price(r.sym, ask.Px)), AskQty: f.qty(r.sym, ask.Qty),
	}
}

func bookTickers(f *fixed, items []bookTicker) sbe.Message {
	return sbe.BookTickerResponse{Tickers: convert(f, items, bookTicker.sbe)}
}

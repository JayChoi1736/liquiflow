package sbe

// The schema has two messages per ticker: one with a single ticker for the
// parameter symbol, and one with a group of tickers for the other requests.

// Ticker24hFull holds the statistics of ticker/24hr. Fields without a value,
// because there was no trade or one side of the book is empty, are null.
type Ticker24hFull struct {
	Exponents
	PriceChange        Opt[int64]
	PriceChangePercent Opt[float32] // in percent, as in JSON
	WeightedAvgPrice   Opt[int64]
	PrevClosePrice     Opt[int64]
	LastPrice          Opt[int64]
	LastQty            Int128
	BidPrice           Opt[int64]
	BidQty             int64
	AskPrice           Opt[int64]
	AskQty             int64
	OpenPrice          Opt[int64]
	HighPrice          Opt[int64]
	LowPrice           Opt[int64]
	Volume             Int128
	QuoteVolume        Int128
	OpenTime           Micros
	CloseTime          Micros
	FirstID            Opt[int64]
	LastID             Opt[int64]
	NumTrades          int64
	Symbol             string
}

const ticker24hFullBlock = 182

func (w *writer) ticker24hFull(t *Ticker24hFull) {
	w.exp(t.Exponents)
	w.optI64(t.PriceChange)
	w.optF32(t.PriceChangePercent)
	w.optI64(t.WeightedAvgPrice)
	w.optI64(t.PrevClosePrice)
	w.optI64(t.LastPrice)
	w.i128(t.LastQty)
	w.optI64(t.BidPrice)
	w.i64(t.BidQty)
	w.optI64(t.AskPrice)
	w.i64(t.AskQty)
	w.optI64(t.OpenPrice)
	w.optI64(t.HighPrice)
	w.optI64(t.LowPrice)
	w.i128(t.Volume)
	w.i128(t.QuoteVolume)
	w.time(t.OpenTime)
	w.time(t.CloseTime)
	w.optI64(t.FirstID)
	w.optI64(t.LastID)
	w.i64(t.NumTrades)
	w.str8("symbol", t.Symbol)
}

// Ticker24hSymbolFullResponse answers ticker/24hr with symbol and type FULL.
type Ticker24hSymbolFullResponse Ticker24hFull

// AppendSBE implements Message.
func (m Ticker24hSymbolFullResponse) AppendSBE(dst []byte) ([]byte, error) {
	w := newSpot(dst, 205, ticker24hFullBlock)
	w.ticker24hFull((*Ticker24hFull)(&m))
	return w.end()
}

// Ticker24hFullResponse answers ticker/24hr with type FULL.
type Ticker24hFullResponse struct{ Tickers []Ticker24hFull }

// AppendSBE implements Message.
func (m Ticker24hFullResponse) AppendSBE(dst []byte) ([]byte, error) {
	w := newSpot(dst, 206, 0)
	w.group(ticker24hFullBlock, len(m.Tickers))
	for i := range m.Tickers {
		w.ticker24hFull(&m.Tickers[i])
	}
	return w.end()
}

// TickerMini holds the statistics of type MINI, for all windows.
type TickerMini struct {
	Exponents
	OpenPrice   Opt[int64]
	HighPrice   Opt[int64]
	LowPrice    Opt[int64]
	LastPrice   Opt[int64]
	Volume      Int128
	QuoteVolume Int128
	OpenTime    Micros
	CloseTime   Micros
	FirstID     Opt[int64]
	LastID      Opt[int64]
	NumTrades   int64
	Symbol      string
}

const tickerMiniBlock = 106

func (w *writer) tickerMini(t *TickerMini) {
	w.exp(t.Exponents)
	w.optI64(t.OpenPrice)
	w.optI64(t.HighPrice)
	w.optI64(t.LowPrice)
	w.optI64(t.LastPrice)
	w.i128(t.Volume)
	w.i128(t.QuoteVolume)
	w.time(t.OpenTime)
	w.time(t.CloseTime)
	w.optI64(t.FirstID)
	w.optI64(t.LastID)
	w.i64(t.NumTrades)
	w.str8("symbol", t.Symbol)
}

func appendTickerMini(dst []byte, templateID uint16, t *TickerMini) ([]byte, error) {
	w := newSpot(dst, templateID, tickerMiniBlock)
	w.tickerMini(t)
	return w.end()
}

func appendTickerMinis(dst []byte, templateID uint16, ts []TickerMini) ([]byte, error) {
	w := newSpot(dst, templateID, 0)
	w.group(tickerMiniBlock, len(ts))
	for i := range ts {
		w.tickerMini(&ts[i])
	}
	return w.end()
}

// Ticker24hSymbolMiniResponse answers ticker/24hr with symbol and type MINI.
type Ticker24hSymbolMiniResponse TickerMini

// AppendSBE implements Message.
func (m Ticker24hSymbolMiniResponse) AppendSBE(dst []byte) ([]byte, error) {
	return appendTickerMini(dst, 207, (*TickerMini)(&m))
}

// Ticker24hMiniResponse answers ticker/24hr with type MINI.
type Ticker24hMiniResponse struct{ Tickers []TickerMini }

// AppendSBE implements Message.
func (m Ticker24hMiniResponse) AppendSBE(dst []byte) ([]byte, error) {
	return appendTickerMinis(dst, 208, m.Tickers)
}

// PriceTicker is the last price of a symbol.
type PriceTicker struct {
	PriceExponent int8
	Price         Opt[int64]
	Symbol        string
}

const priceTickerBlock = 9

func (w *writer) priceTicker(t *PriceTicker) {
	w.i8(t.PriceExponent)
	w.optI64(t.Price)
	w.str8("symbol", t.Symbol)
}

// PriceTickerSymbolResponse answers ticker/price with symbol.
type PriceTickerSymbolResponse PriceTicker

// AppendSBE implements Message.
func (m PriceTickerSymbolResponse) AppendSBE(dst []byte) ([]byte, error) {
	w := newSpot(dst, 209, priceTickerBlock)
	w.priceTicker((*PriceTicker)(&m))
	return w.end()
}

// PriceTickerResponse answers ticker/price without symbol.
type PriceTickerResponse struct{ Tickers []PriceTicker }

// AppendSBE implements Message.
func (m PriceTickerResponse) AppendSBE(dst []byte) ([]byte, error) {
	w := newSpot(dst, 210, 0)
	w.group(priceTickerBlock, len(m.Tickers))
	for i := range m.Tickers {
		w.priceTicker(&m.Tickers[i])
	}
	return w.end()
}

// BookTicker is the best bid and ask of a symbol. The price of an empty side is
// null and its quantity 0.
type BookTicker struct {
	Exponents
	BidPrice Opt[int64]
	BidQty   int64
	AskPrice Opt[int64]
	AskQty   int64
	Symbol   string
}

const bookTickerBlock = 34

func (w *writer) bookTicker(t *BookTicker) {
	w.exp(t.Exponents)
	w.optI64(t.BidPrice)
	w.i64(t.BidQty)
	w.optI64(t.AskPrice)
	w.i64(t.AskQty)
	w.str8("symbol", t.Symbol)
}

// BookTickerSymbolResponse answers ticker/bookTicker with symbol.
type BookTickerSymbolResponse BookTicker

// AppendSBE implements Message.
func (m BookTickerSymbolResponse) AppendSBE(dst []byte) ([]byte, error) {
	w := newSpot(dst, 211, bookTickerBlock)
	w.bookTicker((*BookTicker)(&m))
	return w.end()
}

// BookTickerResponse answers ticker/bookTicker without symbol.
type BookTickerResponse struct{ Tickers []BookTicker }

// AppendSBE implements Message.
func (m BookTickerResponse) AppendSBE(dst []byte) ([]byte, error) {
	w := newSpot(dst, 212, 0)
	w.group(bookTickerBlock, len(m.Tickers))
	for i := range m.Tickers {
		w.bookTicker(&m.Tickers[i])
	}
	return w.end()
}

// TickerFull holds the statistics of ticker and ticker/tradingDay. Fields
// without a value, because there was no trade, are null.
type TickerFull struct {
	Exponents
	PriceChange        Opt[int64]
	PriceChangePercent Opt[float32] // in percent, as in JSON
	WeightedAvgPrice   Opt[int64]
	OpenPrice          Opt[int64]
	HighPrice          Opt[int64]
	LowPrice           Opt[int64]
	LastPrice          Opt[int64]
	Volume             Int128
	QuoteVolume        Int128
	OpenTime           Micros
	CloseTime          Micros
	FirstID            Opt[int64]
	LastID             Opt[int64]
	NumTrades          int64
	Symbol             string
}

const tickerFullBlock = 126

func (w *writer) tickerFull(t *TickerFull) {
	w.exp(t.Exponents)
	w.optI64(t.PriceChange)
	w.optF32(t.PriceChangePercent)
	w.optI64(t.WeightedAvgPrice)
	w.optI64(t.OpenPrice)
	w.optI64(t.HighPrice)
	w.optI64(t.LowPrice)
	w.optI64(t.LastPrice)
	w.i128(t.Volume)
	w.i128(t.QuoteVolume)
	w.time(t.OpenTime)
	w.time(t.CloseTime)
	w.optI64(t.FirstID)
	w.optI64(t.LastID)
	w.i64(t.NumTrades)
	w.str8("symbol", t.Symbol)
}

// TickerSymbolFullResponse answers ticker and ticker/tradingDay with symbol and
// type FULL.
type TickerSymbolFullResponse TickerFull

// AppendSBE implements Message.
func (m TickerSymbolFullResponse) AppendSBE(dst []byte) ([]byte, error) {
	w := newSpot(dst, 213, tickerFullBlock)
	w.tickerFull((*TickerFull)(&m))
	return w.end()
}

// TickerFullResponse answers ticker and ticker/tradingDay with symbols and type
// FULL.
type TickerFullResponse struct{ Tickers []TickerFull }

// AppendSBE implements Message.
func (m TickerFullResponse) AppendSBE(dst []byte) ([]byte, error) {
	w := newSpot(dst, 214, 0)
	w.group(tickerFullBlock, len(m.Tickers))
	for i := range m.Tickers {
		w.tickerFull(&m.Tickers[i])
	}
	return w.end()
}

// TickerSymbolMiniResponse answers ticker and ticker/tradingDay with symbol and
// type MINI.
type TickerSymbolMiniResponse TickerMini

// AppendSBE implements Message.
func (m TickerSymbolMiniResponse) AppendSBE(dst []byte) ([]byte, error) {
	return appendTickerMini(dst, 215, (*TickerMini)(&m))
}

// TickerMiniResponse answers ticker and ticker/tradingDay with symbols and type
// MINI.
type TickerMiniResponse struct{ Tickers []TickerMini }

// AppendSBE implements Message.
func (m TickerMiniResponse) AppendSBE(dst []byte) ([]byte, error) {
	return appendTickerMinis(dst, 216, m.Tickers)
}

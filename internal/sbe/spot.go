package sbe

import "encoding/binary"

// WebSocketResponse wraps each response of the WebSocket API, errors included.
type WebSocketResponse struct {
	SBESchemaIDVersionDeprecated bool
	Status                       uint16
	RateLimits                   []RateLimitUsage
	ID                           string  // the request ID as a string, "" for null
	Result                       Message // required, an ErrorResponse for a failed request
}

// RateLimit is a limit in ExchangeInfoResponse.
type RateLimit struct {
	RateLimitType RateLimitType
	Interval      RateLimitInterval
	IntervalNum   uint8
	RateLimit     int64
}

// RateLimitUsage is a limit and its present count in WebSocketResponse.
type RateLimitUsage struct {
	RateLimit
	Current int64
}

// RateLimitType is the enum rateLimitType.
type RateLimitType uint8

// Values of RateLimitType.
const (
	RateLimitRawRequests RateLimitType = iota
	RateLimitConnections
	RateLimitRequestWeight
	RateLimitOrders
)

// RateLimitInterval is the enum rateLimitInterval.
type RateLimitInterval uint8

// Values of RateLimitInterval.
const (
	IntervalSecond RateLimitInterval = iota
	IntervalMinute
	IntervalHour
	IntervalDay
)

func (w *writer) rateLimit(l RateLimit) {
	w.u8(uint8(l.RateLimitType))
	w.u8(uint8(l.Interval))
	w.u8(l.IntervalNum)
	w.i64(l.RateLimit)
}

// AppendSBE implements Message.
func (m WebSocketResponse) AppendSBE(dst []byte) ([]byte, error) {
	w := newSpot(dst, 50, 3)
	w.bool(m.SBESchemaIDVersionDeprecated)
	w.u16(m.Status)
	w.group16("rateLimits", 19, len(m.RateLimits))
	for _, l := range m.RateLimits {
		w.rateLimit(l.RateLimit)
		w.i64(l.Current)
	}
	w.str8("id", m.ID)
	at := len(w.b)
	w.u32(0)
	n := w.message(m.Result)
	binary.LittleEndian.PutUint32(w.b[at:], uint32(n))
	return w.end()
}

// ErrorResponse is an error with a code of errors.md.
type ErrorResponse struct {
	Code       int16
	ServerTime Opt[Micros]
	RetryAfter Opt[Micros]
	Msg        string
}

// AppendSBE implements Message.
func (m ErrorResponse) AppendSBE(dst []byte) ([]byte, error) {
	w := newSpot(dst, 100, 18)
	w.u16(uint16(m.Code))
	w.optTime(m.ServerTime)
	w.optTime(m.RetryAfter)
	w.str16("msg", m.Msg)
	w.u32(0) // data: only an order response has it
	return w.end()
}

// PingResponse answers ping.
type PingResponse struct{}

// AppendSBE implements Message.
func (PingResponse) AppendSBE(dst []byte) ([]byte, error) {
	w := newSpot(dst, 101, 0)
	return w.end()
}

// ServerTimeResponse answers time.
type ServerTimeResponse struct{ ServerTime Micros }

// AppendSBE implements Message.
func (m ServerTimeResponse) AppendSBE(dst []byte) ([]byte, error) {
	w := newSpot(dst, 102, 8)
	w.time(m.ServerTime)
	return w.end()
}

// ServerShutdownEvent tells an SBE session of the WebSocket API that the server
// will stop. Schema 3:5 has no field for the time of the stop.
type ServerShutdownEvent struct{ EventTime Micros }

// AppendSBE implements Message.
func (m ServerShutdownEvent) AppendSBE(dst []byte) ([]byte, error) {
	w := newSpot(dst, 610, 8)
	w.time(m.EventTime)
	return w.end()
}

// DepthResponse answers depth.
type DepthResponse struct {
	LastUpdateID int64
	Exponents
	Bids, Asks []Level
}

// AppendSBE implements Message.
func (m DepthResponse) AppendSBE(dst []byte) ([]byte, error) {
	w := newSpot(dst, 200, 10)
	w.i64(m.LastUpdateID)
	w.exp(m.Exponents)
	w.group(levelBlock, len(m.Bids))
	w.levels(m.Bids)
	w.group(levelBlock, len(m.Asks))
	w.levels(m.Asks)
	return w.end()
}

// The engine matches at the best price of the book only.
const isBestMatch = true

// TradesResponse answers trades and historicalTrades.
type TradesResponse struct {
	Exponents
	Trades []Trade
}

// Trade is one trade of a TradesResponse.
type Trade struct {
	ID           int64
	Price        int64
	Qty          int64
	QuoteQty     int64
	Time         Micros
	IsBuyerMaker bool
}

// AppendSBE implements Message.
func (m TradesResponse) AppendSBE(dst []byte) ([]byte, error) {
	w := newSpot(dst, 201, 2)
	w.exp(m.Exponents)
	w.group(42, len(m.Trades))
	for i := range m.Trades {
		t := &m.Trades[i]
		w.i64(t.ID)
		w.i64(t.Price)
		w.i64(t.Qty)
		w.i64(t.QuoteQty)
		w.time(t.Time)
		w.bool(t.IsBuyerMaker)
		w.bool(isBestMatch)
	}
	return w.end()
}

// AggTradesResponse answers aggTrades.
type AggTradesResponse struct {
	Exponents
	AggTrades []AggTrade
}

// AggTrade is one aggregate trade of an AggTradesResponse.
type AggTrade struct {
	AggTradeID   int64
	Price        int64
	Qty          int64
	FirstTradeID int64
	LastTradeID  int64
	Time         Micros
	IsBuyerMaker bool
}

// AppendSBE implements Message.
func (m AggTradesResponse) AppendSBE(dst []byte) ([]byte, error) {
	w := newSpot(dst, 202, 2)
	w.exp(m.Exponents)
	w.group(50, len(m.AggTrades))
	for i := range m.AggTrades {
		t := &m.AggTrades[i]
		w.i64(t.AggTradeID)
		w.i64(t.Price)
		w.i64(t.Qty)
		w.i64(t.FirstTradeID)
		w.i64(t.LastTradeID)
		w.time(t.Time)
		w.bool(t.IsBuyerMaker)
		w.bool(isBestMatch)
	}
	return w.end()
}

// KlinesResponse answers klines and uiKlines.
type KlinesResponse struct {
	Exponents
	Klines []Kline
}

// Kline is one bar of a KlinesResponse.
type Kline struct {
	OpenTime            Micros
	OpenPrice           int64
	HighPrice           int64
	LowPrice            int64
	ClosePrice          int64
	Volume              Int128
	CloseTime           Micros
	QuoteVolume         Int128
	NumTrades           int64
	TakerBuyBaseVolume  Int128
	TakerBuyQuoteVolume Int128
}

// AppendSBE implements Message.
func (m KlinesResponse) AppendSBE(dst []byte) ([]byte, error) {
	w := newSpot(dst, 203, 2)
	w.exp(m.Exponents)
	w.group(120, len(m.Klines))
	for i := range m.Klines {
		k := &m.Klines[i]
		w.time(k.OpenTime)
		w.i64(k.OpenPrice)
		w.i64(k.HighPrice)
		w.i64(k.LowPrice)
		w.i64(k.ClosePrice)
		w.i128(k.Volume)
		w.time(k.CloseTime)
		w.i128(k.QuoteVolume)
		w.i64(k.NumTrades)
		w.i128(k.TakerBuyBaseVolume)
		w.i128(k.TakerBuyQuoteVolume)
	}
	return w.end()
}

// AveragePriceResponse answers avgPrice.
type AveragePriceResponse struct {
	Mins          int64
	PriceExponent int8
	Price         Opt[int64]
	CloseTime     Opt[Micros]
}

// AppendSBE implements Message.
func (m AveragePriceResponse) AppendSBE(dst []byte) ([]byte, error) {
	w := newSpot(dst, 204, 25)
	w.i64(m.Mins)
	w.i8(m.PriceExponent)
	w.optI64(m.Price)
	w.optTime(m.CloseTime)
	return w.end()
}

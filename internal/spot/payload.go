package spot

import (
	"fmt"
	"strconv"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/fanout"
	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/stats"
)

// The payloads of the JSON streams. The names and the order of the fields are
// those of web-socket-streams.md in the documentation of the API.

// payload appends a message with its times in this unit.
type payload = func(dst []byte, unit time.Duration) []byte

const shutdownHead = `{"stream":"!serverShutdown","data":`

// appendVariant appends the payload that encode writes in the form v. head is
// the beginning of the combined form.
func appendVariant(dst []byte, v fanout.Variant, head string, encode func(dst []byte, unit time.Duration) []byte) []byte {
	unit := time.Millisecond
	if v&micros != 0 {
		unit = time.Microsecond
	}
	if v&combined == 0 {
		return encode(dst, unit)
	}
	return append(encode(append(dst, head...), unit), '}')
}

func (y *symbolStreams) appendTrade(dst []byte, now int64, t *market.Trade, unit time.Duration) []byte {
	dst = y.appendEvent(dst, "trade", now, unit)
	dst = appendInt(dst, `,"t":`, t.ID)
	dst = y.appendPxQty(dst, t.Px, t.Qty)
	return appendTradeEnd(dst, t.Time, t.BuyerMaker, unit)
}

func (y *symbolStreams) appendAggTrade(dst []byte, now int64, t *market.AggTrade, unit time.Duration) []byte {
	dst = y.appendEvent(dst, "aggTrade", now, unit)
	dst = appendInt(dst, `,"a":`, t.ID)
	dst = y.appendPxQty(dst, t.Px, t.Qty)
	dst = appendInt(dst, `,"f":`, t.FirstID)
	dst = appendInt(dst, `,"l":`, t.LastID)
	return appendTradeEnd(dst, t.Time, t.BuyerMaker, unit)
}

func (y *symbolStreams) appendBookTicker(dst []byte, u int64, best *market.BBO) []byte {
	dst = appendInt(dst, `{"u":`, u)
	dst = append(append(dst, `,"s":`...), y.quoted...)
	dst = y.appendPx(dst, `,"b":"`, best.Bid.Px)
	dst = y.appendQty(dst, `,"B":"`, best.Bid.Qty)
	dst = y.appendPx(dst, `,"a":"`, best.Ask.Px)
	dst = y.appendQty(dst, `,"A":"`, best.Ask.Qty)
	return append(dst, '}')
}

func (y *symbolStreams) appendDepthUpdate(dst []byte, b *depthBatch, unit time.Duration) []byte {
	dst = y.appendEvent(dst, "depthUpdate", b.time, unit)
	dst = appendInt(dst, `,"U":`, b.first)
	dst = appendInt(dst, `,"u":`, b.last)
	dst = appendLevels(append(dst, `,"b":`...), y.sym, b.bids)
	dst = appendLevels(append(dst, `,"a":`...), y.sym, b.asks)
	return append(dst, '}')
}

func (y *symbolStreams) appendKline(dst []byte, now int64, i stats.Interval, k *stats.Kline, unit time.Duration) []byte {
	dst = y.appendEvent(dst, "kline", now, unit)
	dst = appendInt(dst, `,"k":{"t":`, k.T/int64(unit))
	dst = appendInt(dst, `,"T":`, k.CloseTime/int64(unit))
	dst = append(append(dst, `,"s":`...), y.quoted...)
	dst = append(append(append(dst, `,"i":"`...), i.String()...), '"')
	dst = appendInt(dst, `,"f":`, k.First)
	dst = appendInt(dst, `,"L":`, k.Last)
	dst = y.appendPx(dst, `,"o":"`, k.Open)
	dst = y.appendPx(dst, `,"c":"`, k.Close)
	dst = y.appendPx(dst, `,"h":"`, k.High)
	dst = y.appendPx(dst, `,"l":"`, k.Low)
	dst = y.appendQty(dst, `,"v":"`, k.Volume)
	dst = appendInt(dst, `,"n":`, k.Count)
	dst = strconv.AppendBool(append(dst, `,"x":`...), k.Closed)
	dst = y.appendValue(dst, `,"q":"`, k.Quote)
	dst = y.appendQty(dst, `,"V":"`, k.BuyVolume)
	dst = y.appendValue(dst, `,"Q":"`, k.BuyQuote)
	return append(dst, `,"B":"0"}}`...) // B has no meaning
}

func (y *symbolStreams) appendMiniTicker(dst []byte, now int64, t *stats.Ticker, unit time.Duration) []byte {
	dst = y.appendEvent(dst, "24hrMiniTicker", now, unit)
	dst = y.appendPx(dst, `,"c":"`, t.Close)
	dst = y.appendPx(dst, `,"o":"`, t.Open)
	dst = y.appendPx(dst, `,"h":"`, t.High)
	dst = y.appendPx(dst, `,"l":"`, t.Low)
	dst = y.appendQty(dst, `,"v":"`, t.Volume)
	return append(y.appendValue(dst, `,"q":"`, t.Quote), '}')
}

func (y *symbolStreams) appendTicker(dst []byte, now int64, t *stats.Ticker, best *market.BBO, unit time.Duration) []byte {
	dst = y.appendEvent(dst, "24hrTicker", now, unit)
	dst = y.appendChange(dst, &t.Bar)
	dst = y.appendAverage(dst, t.AvgPrice(y.sym))
	dst = y.appendPx(dst, `,"x":"`, t.PrevClose)
	dst = y.appendPx(dst, `,"c":"`, t.Close)
	dst = y.appendQty(dst, `,"Q":"`, t.LastQty)
	dst = y.appendPx(dst, `,"b":"`, best.Bid.Px)
	dst = y.appendQty(dst, `,"B":"`, best.Bid.Qty)
	dst = y.appendPx(dst, `,"a":"`, best.Ask.Px)
	dst = y.appendQty(dst, `,"A":"`, best.Ask.Qty)
	dst = y.appendPx(dst, `,"o":"`, t.Open)
	dst = y.appendPx(dst, `,"h":"`, t.High)
	dst = y.appendPx(dst, `,"l":"`, t.Low)
	return y.appendWindow(dst, t, unit)
}

func (y *symbolStreams) appendRollingTicker(dst []byte, now int64, window string, t *stats.Ticker, unit time.Duration) []byte {
	dst = y.appendEvent(dst, window+"Ticker", now, unit)
	dst = y.appendChange(dst, &t.Bar)
	dst = y.appendPx(dst, `,"o":"`, t.Open)
	dst = y.appendPx(dst, `,"h":"`, t.High)
	dst = y.appendPx(dst, `,"l":"`, t.Low)
	dst = y.appendPx(dst, `,"c":"`, t.Close)
	dst = y.appendAverage(dst, t.AvgPrice(y.sym))
	return y.appendWindow(dst, t, unit)
}

func (y *symbolStreams) appendAvgPrice(dst []byte, now int64, a *stats.Average, unit time.Duration) []byte {
	dst = y.appendEvent(dst, "avgPrice", now, unit)
	dst = appendInt(dst, `,"i":"`, int64(a.Minutes))
	dst = y.appendAverage(append(dst, `m"`...), a.Price)
	return append(appendInt(dst, `,"T":`, a.Time/int64(unit)), '}')
}

// appendArray appends the message of a stream of all symbols.
func appendArray(dst []byte, items []payload, unit time.Duration) []byte {
	dst = append(dst, '[')
	for i, encode := range items {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = encode(dst, unit)
	}
	return append(dst, ']')
}

// appendChange appends how far the price has moved, in ticks and in percent.
func (y *symbolStreams) appendChange(dst []byte, b *stats.Bar) []byte {
	dst = y.appendPx(dst, `,"p":"`, b.Change())
	return append(appendPercent(append(dst, `,"P":"`...), b.ChangePercent()), '"')
}

// appendWindow appends the last fields of the tickers.
func (y *symbolStreams) appendWindow(dst []byte, t *stats.Ticker, unit time.Duration) []byte {
	first, last := t.First, t.Last
	if t.Count == 0 {
		first, last = -1, -1 // 0 can be the ID of a trade
	}
	dst = y.appendQty(dst, `,"v":"`, t.Volume)
	dst = y.appendValue(dst, `,"q":"`, t.Quote)
	dst = appendInt(dst, `,"O":`, t.T/int64(unit))
	dst = appendInt(dst, `,"C":`, t.CloseTime/int64(unit))
	dst = appendInt(dst, `,"F":`, first)
	dst = appendInt(dst, `,"L":`, last)
	return append(appendInt(dst, `,"n":`, t.Count), '}')
}

// appendPercent appends v, which is in thousandths of a percent, in percent with
// 3 decimals.
func appendPercent(dst []byte, v int64) []byte {
	if v < 0 {
		dst, v = append(dst, '-'), -v
	}
	return fmt.Appendf(dst, "%d.%03d", v/1000, v%1000)
}

func (y *symbolStreams) appendPx(dst []byte, before string, px int64) []byte {
	return append(market.AppendDecimal(append(dst, before...), px, y.sym.PxDec), '"')
}

func (y *symbolStreams) appendQty(dst []byte, before string, qty int64) []byte {
	return append(market.AppendDecimal(append(dst, before...), qty, y.sym.QtyDec), '"')
}

func (y *symbolStreams) appendValue(dst []byte, before string, quote stats.Sum) []byte {
	return append(quote.AppendDecimal(append(dst, before...), y.sym.PxDec+y.sym.QtyDec), '"')
}

func (y *symbolStreams) appendAverage(dst []byte, px int64) []byte {
	return append(market.AppendDecimal(append(dst, `,"w":"`...), px, market.Decimals), '"')
}

func appendShutdown(dst []byte, now, end int64, unit time.Duration) []byte {
	dst = appendInt(dst, `{"e":"serverShutdown","E":`, now/int64(unit))
	dst = appendInt(dst, `,"T":`, end/int64(unit))
	return append(dst, '}')
}

// appendEvent begins an event of this type with its time and symbol.
func (y *symbolStreams) appendEvent(dst []byte, typ string, now int64, unit time.Duration) []byte {
	dst = append(append(append(dst, `{"e":"`...), typ...), '"')
	dst = appendInt(dst, `,"E":`, now/int64(unit))
	return append(append(dst, `,"s":`...), y.quoted...)
}

// appendTradeEnd appends the last fields of both kinds of trades. M means
// nothing, and the documentation shows it as true.
func appendTradeEnd(dst []byte, ts int64, buyerMaker bool, unit time.Duration) []byte {
	dst = appendInt(dst, `,"T":`, ts/int64(unit))
	dst = strconv.AppendBool(append(dst, `,"m":`...), buyerMaker)
	return append(dst, `,"M":true}`...)
}

func (y *symbolStreams) appendPxQty(dst []byte, px, qty int64) []byte {
	return y.appendQty(y.appendPx(dst, `,"p":"`, px), `,"q":"`, qty)
}

func appendInt(dst []byte, before string, v int64) []byte {
	return strconv.AppendInt(append(dst, before...), v, 10)
}

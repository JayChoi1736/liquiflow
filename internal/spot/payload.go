package spot

import (
	"strconv"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/fanout"
	"github.com/JayChoi1736/liquiflow/internal/market"
)

// The payloads of the JSON streams. The names and the order of the fields are
// those of web-socket-streams.md in the documentation of the API.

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
	dst = y.appendDecimals(dst, `,"b":"`, best.Bid.Px, `","B":"`, best.Bid.Qty)
	dst = y.appendDecimals(dst, `","a":"`, best.Ask.Px, `","A":"`, best.Ask.Qty)
	return append(dst, `"}`...)
}

func (y *symbolStreams) appendDepthUpdate(dst []byte, b *depthBatch, unit time.Duration) []byte {
	dst = y.appendEvent(dst, "depthUpdate", b.time, unit)
	dst = appendInt(dst, `,"U":`, b.first)
	dst = appendInt(dst, `,"u":`, b.last)
	dst = y.appendLevels(append(dst, `,"b":`...), b.bids)
	dst = y.appendLevels(append(dst, `,"a":`...), b.asks)
	return append(dst, '}')
}

func (y *symbolStreams) appendPartialDepth(dst []byte, u int64, bids, asks []market.Level) []byte {
	dst = appendInt(dst, `{"lastUpdateId":`, u)
	dst = y.appendLevels(append(dst, `,"bids":`...), bids)
	dst = y.appendLevels(append(dst, `,"asks":`...), asks)
	return append(dst, '}')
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
	return append(y.appendDecimals(dst, `,"p":"`, px, `","q":"`, qty), '"')
}

func (y *symbolStreams) appendLevels(dst []byte, levels []market.Level) []byte {
	dst = append(dst, '[')
	for i, l := range levels {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = append(y.appendDecimals(dst, `["`, l.Px, `","`, l.Qty), `"]`...)
	}
	return append(dst, ']')
}

func (y *symbolStreams) appendDecimals(dst []byte, beforePx string, px int64, beforeQty string, qty int64) []byte {
	dst = market.AppendDecimal(append(dst, beforePx...), px, y.sym.PxDec)
	return market.AppendDecimal(append(dst, beforeQty...), qty, y.sym.QtyDec)
}

func appendInt(dst []byte, before string, v int64) []byte {
	return strconv.AppendInt(append(dst, before...), v, 10)
}

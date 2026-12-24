package spot

import (
	"testing"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/fanout"
	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/stats"
)

// BenchmarkFrame encodes one message of each kind into a finished frame. The
// walk over the receivers is a benchmark of internal/fanout.
func BenchmarkFrame(b *testing.B) {
	s := &Streams{Registry: fanout.New(fanout.DefaultOptions())}
	y := s.of(&market.Symbol{Name: "BTCUSDT", PxDec: 2, QtyDec: 5})
	const id = 1_798_074_011_526_000
	levels := func(n int) (out []market.Level) {
		for i := range n {
			out = append(out, market.Level{Px: 6_500_000 + int64(i), Qty: 1230})
		}
		return out
	}
	batch := &depthBatch{first: id, last: id + 16, time: second, bids: levels(5), asks: levels(5)}
	best := &market.BBO{Bid: levels(1)[0], Ask: levels(1)[0]}
	full := levels(20)
	day := &stats.Ticker{LastQty: 1230, PrevClose: 6_500_000, CloseTime: second, Bar: stats.Bar{
		T: second, First: id, Last: id, Open: 6_500_000, High: 6_500_000, Low: 6_500_000, Close: 6_500_000,
		Volume: 1_230_000_000, BuyVolume: 1_230_000_000, Quote: stats.Sum{Lo: 7_995_000_000_000_000}, BuyQuote: stats.Sum{Lo: 7_995_000_000_000_000}, Count: 5_000_000,
	}}
	kline := &stats.Kline{Bar: day.Bar, CloseTime: second}
	for _, bb := range []struct {
		name   string
		stream *stream
		encode func(dst []byte, unit time.Duration) []byte
	}{
		{"trade", y.trade, func(dst []byte, unit time.Duration) []byte {
			return y.appendTrade(dst, second, &market.Trade{ID: id, Px: 6_500_000, Qty: 1230, Time: second}, unit)
		}},
		{"aggTrade", y.agg, func(dst []byte, unit time.Duration) []byte {
			return y.appendAggTrade(dst, second, &market.AggTrade{ID: id, FirstID: id, LastID: id, Px: 6_500_000, Qty: 1230, Time: second}, unit)
		}},
		{"bookTicker", y.ticker, func(dst []byte, _ time.Duration) []byte { return y.appendBookTicker(dst, id, best) }},
		{"depth of 10 levels", y.batches[0].diff, func(dst []byte, unit time.Duration) []byte { return y.appendDepthUpdate(dst, batch, unit) }},
		{"depth20", y.batches[0].partial[2], func(dst []byte, _ time.Duration) []byte { return depth{y.sym, id, full, full}.AppendJSON(dst, false) }},
		{"kline", y.klines[0].stream, func(dst []byte, unit time.Duration) []byte {
			return y.appendKline(dst, second, stats.Interval1d, kline, unit)
		}},
		{"miniTicker", y.mini, func(dst []byte, unit time.Duration) []byte { return y.appendMiniTicker(dst, second, day, unit) }},
		{"ticker", y.day, func(dst []byte, unit time.Duration) []byte { return y.appendTicker(dst, second, day, best, unit) }},
		{"ticker_1h", y.rolling[0], func(dst []byte, unit time.Duration) []byte {
			return y.appendRollingTicker(dst, second, "1h", day, unit)
		}},
	} {
		b.Run(bb.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				s.frame(bb.stream, combined|micros, bb.encode)
			}
			b.ReportMetric(float64(len(s.buf)), "payload-bytes")
		})
	}
}

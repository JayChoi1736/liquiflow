package stats

import (
	"math"
	"math/big"
	"math/bits"
	"sort"

	"github.com/JayChoi1736/liquiflow/internal/market"
)

// Bar is what the trades of a time span add up to. Without trades, Count is 0.
type Bar struct {
	T                      int64 // start of the span, engine ts in nanoseconds
	First, Last            int64 // trade IDs
	Open, High, Low, Close int64 // ticks
	Volume, BuyVolume      int64 // quantity units; Buy counts the trades whose taker has bought
	Count                  int64
	Quote, BuyQuote        Sum // ticks × quantity units
}

func barOf(start int64, t *market.Trade) Bar {
	b := Bar{
		T: start, First: t.ID, Last: t.ID, Open: t.Px, High: t.Px, Low: t.Px, Close: t.Px,
		Volume: t.Qty, Quote: product(t.Px, t.Qty), Count: 1,
	}
	if !t.BuyerMaker {
		b.BuyVolume, b.BuyQuote = b.Volume, b.Quote
	}
	return b
}

// add adds the trades of next, which are later than those of b.
func (b *Bar) add(next *Bar) {
	if b.Count == 0 {
		start := b.T
		*b = *next
		b.T = start
		return
	}
	if next.Count == 0 {
		return
	}
	b.Last, b.Close = next.Last, next.Close
	b.High, b.Low = max(b.High, next.High), min(b.Low, next.Low)
	b.Volume += next.Volume
	b.BuyVolume += next.BuyVolume
	b.Count += next.Count
	b.Quote = b.Quote.plus(next.Quote)
	b.BuyQuote = b.BuyQuote.plus(next.BuyQuote)
}

// AvgPrice returns Quote / Volume in units of 10^-8, rounded to the nearest
// one, and 0 without trades.
func (b *Bar) AvgPrice(sym *market.Symbol) int64 {
	if b.Volume == 0 {
		return 0
	}
	v := b.Quote.big()
	v.Mul(v, pow10(market.Decimals-sym.PxDec))
	return quotient(v, big.NewInt(b.Volume))
}

// Change returns Close - Open in ticks.
func (b *Bar) Change() int64 { return b.Close - b.Open }

// ChangePercent returns Change in thousandths of a percent of Open, rounded to
// the nearest one, and 0 without trades.
func (b *Bar) ChangePercent() int64 {
	if b.Open == 0 {
		return 0
	}
	v := big.NewInt(b.Change())
	return quotient(v.Mul(v, big.NewInt(100_000)), big.NewInt(b.Open))
}

// quotient returns a / b, rounded to the nearest integer and halves away from
// zero. b is positive.
func quotient(a, b *big.Int) int64 {
	half := new(big.Int).Mul(b, big.NewInt(int64(a.Sign())))
	a = new(big.Int).Add(new(big.Int).Lsh(a, 1), half)
	return a.Quo(a, new(big.Int).Lsh(b, 1)).Int64()
}

func pow10(n int) *big.Int { return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n)), nil) }

// Sum is an unsigned number of 128 bits. The value of a month of trades in
// ticks × quantity units does not fit in 64.
type Sum struct{ Hi, Lo uint64 }

func product(a, b int64) Sum {
	hi, lo := bits.Mul64(uint64(a), uint64(b))
	return Sum{hi, lo}
}

func (s Sum) plus(o Sum) Sum {
	lo, carry := bits.Add64(s.Lo, o.Lo, 0)
	hi, _ := bits.Add64(s.Hi, o.Hi, carry)
	return Sum{hi, lo}
}

func (s Sum) big() *big.Int {
	v := new(big.Int).SetUint64(s.Hi)
	return v.Lsh(v, 64).Or(v, new(big.Int).SetUint64(s.Lo))
}

func sumOf(v *big.Int) Sum {
	return Sum{new(big.Int).Rsh(v, 64).Uint64(), new(big.Int).And(v, new(big.Int).SetUint64(math.MaxUint64)).Uint64()}
}

// UnmarshalJSON reads a number of ClickHouse.
func (s *Sum) UnmarshalJSON(b []byte) error {
	v := new(big.Int)
	if err := v.UnmarshalJSON(b); err != nil {
		return err
	}
	*s = sumOf(v)
	return nil
}

// Fixed returns s × 10^-dec in units of 10^-8, as SBE has it. dec is the sum of
// the decimals of the price and the quantity. Digits after the eighth decimal
// are cut off.
func (s Sum) Fixed(dec int) Sum { return sumOf(s.fixed(dec)) }

func (s Sum) fixed(dec int) *big.Int {
	v := s.big()
	if dec <= market.Decimals {
		return v.Mul(v, pow10(market.Decimals-dec))
	}
	return v.Quo(v, pow10(dec-market.Decimals))
}

// AppendDecimal appends s × 10^-dec with exactly 8 decimals.
func (s Sum) AppendDecimal(dst []byte, dec int) []byte {
	whole, part := new(big.Int).QuoRem(s.fixed(dec), pow10(market.Decimals), new(big.Int))
	digits := part.Text(10)
	dst = append(whole.Append(dst, 10), '.')
	dst = append(dst, "00000000"[len(digits):]...)
	return append(dst, digits...)
}

const (
	always = math.MinInt64
	never  = math.MaxInt64
)

// series holds the bars of one length, without those that have no trades.
type series struct {
	step, keep int64 // length of a bar, and how long bars are kept

	// Every trade from since on is in bars. If the first bar begins earlier,
	// it can lack its first trades, and only it can.
	since int64
	bars  []Bar
	// before is the newest trade before the first bar. Its ID is 0 if there
	// is none, and its price 0 while only the ID is known.
	before mark
}

type mark struct{ id, px int64 }

// begin forgets everything. The next trade follows last. If alone is set,
// nobody can supply older trades, and the bars count from here on.
func (s *series) begin(last int64, alone bool) {
	s.bars, s.before, s.since = nil, mark{id: last}, never
	if alone || last == 0 {
		s.since = always
	}
}

func (s *series) add(t *market.Trade) {
	b := barOf(floor(t.Time, s.step), t)
	if n := len(s.bars); n > 0 && s.bars[n-1].T == b.T {
		s.bars[n-1].add(&b)
		return
	}
	if s.since == never {
		s.since = b.T + s.step
	}
	s.bars = append(s.bars, b)
	for s.bars[0].T < b.T-s.keep {
		first := &s.bars[0]
		s.since, s.before = max(s.since, first.T+s.step), mark{first.Last, first.Close}
		s.bars = s.bars[1:]
	}
}

// restore puts the older bars of w before those of the gateway's own trades,
// which follow the trade last.
func (s *series) restore(w *walked, last int64) {
	if s.before.id != last {
		return // own trades fill the memory
	}
	bars := w.bars
	if n := len(bars); n > 0 && len(s.bars) > 0 && bars[n-1].T == s.bars[0].T {
		bars[n-1].add(&s.bars[0])
		s.bars = s.bars[1:]
	}
	s.bars = append(bars, s.bars...)
	s.before = mark{w.before.ID, w.before.Px}
	switch {
	case w.missing != 0:
		s.since = s.bars[0].T + s.step
	case w.before.ID != 0:
		s.since = w.from
	default:
		s.since = always
	}
}

// edge returns the newest trade before since. A bar that lacks trades does not
// count, so ClickHouse must supply everything up to this one.
func (s *series) edge() mark {
	if len(s.bars) > 0 && s.bars[0].T < s.since {
		return mark{s.bars[0].Last, s.bars[0].Close}
	}
	return s.before
}

// from returns the bars that begin at t or later.
func (s *series) from(t int64) []Bar {
	return s.bars[sort.Search(len(s.bars), func(i int) bool { return s.bars[i].T >= t }):]
}

// priceBefore returns the price of the newest trade before t, which is the
// start of a bar and not before since. It is 0 if there is none.
func (s *series) priceBefore(t int64) int64 {
	if n := len(s.bars) - len(s.from(t)); n > 0 {
		return s.bars[n-1].Close
	}
	return s.before.px
}

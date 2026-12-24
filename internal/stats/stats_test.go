package stats

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"sort"
	"testing"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/market"
)

func TestIntervals(t *testing.T) {
	const at = "2027-01-01T03:04:05.6" // a Friday
	for _, c := range []struct {
		interval, zone string
		at             string
		start, next    string
	}{
		{"1s", "0", at, "2027-01-01T03:04:05", "2027-01-01T03:04:06"},
		{"1m", "0", at, "2027-01-01T03:04:00", "2027-01-01T03:05:00"},
		{"3m", "0", at, "2027-01-01T03:03:00", "2027-01-01T03:06:00"},
		{"5m", "0", at, "2027-01-01T03:00:00", "2027-01-01T03:05:00"},
		{"15m", "0", at, "2027-01-01T03:00:00", "2027-01-01T03:15:00"},
		{"30m", "0", at, "2027-01-01T03:00:00", "2027-01-01T03:30:00"},
		{"1h", "0", at, "2027-01-01T03:00:00", "2027-01-01T04:00:00"},
		{"2h", "0", at, "2027-01-01T02:00:00", "2027-01-01T04:00:00"},
		{"4h", "0", at, "2027-01-01T00:00:00", "2027-01-01T04:00:00"},
		{"6h", "0", at, "2027-01-01T00:00:00", "2027-01-01T06:00:00"},
		{"8h", "0", at, "2027-01-01T00:00:00", "2027-01-01T08:00:00"},
		{"12h", "0", at, "2027-01-01T00:00:00", "2027-01-01T12:00:00"},
		{"1d", "0", at, "2027-01-01T00:00:00", "2027-01-02T00:00:00"},
		// 2027-01-01 is day 20,819 since 1970, and 20,817 is a multiple of 3.
		{"3d", "0", at, "2026-12-30T00:00:00", "2027-01-02T00:00:00"},
		{"1w", "0", at, "2026-12-28T00:00:00", "2027-01-04T00:00:00"},
		{"1M", "0", at, "2027-01-01T00:00:00", "2027-02-01T00:00:00"},

		// It is 11:04 there.
		{"1h", "+08:00", at, "2027-01-01T03:00:00", "2027-01-01T04:00:00"},
		{"6h", "+08:00", at, "2026-12-31T22:00:00", "2027-01-01T04:00:00"},
		{"12h", "+08:00", at, "2026-12-31T16:00:00", "2027-01-01T04:00:00"},
		{"1d", "+08:00", at, "2026-12-31T16:00:00", "2027-01-01T16:00:00"},
		{"3d", "+08:00", at, "2026-12-29T16:00:00", "2027-01-01T16:00:00"},
		{"1w", "+08:00", at, "2026-12-27T16:00:00", "2027-01-03T16:00:00"},
		{"1M", "+08:00", at, "2026-12-31T16:00:00", "2027-01-31T16:00:00"},
		// It is still 2026 there.
		{"1M", "-12:00", at, "2026-12-01T12:00:00", "2027-01-01T12:00:00"},
		{"1h", "05:45", at, "2027-01-01T02:15:00", "2027-01-01T03:15:00"},
		{"1d", "14", at, "2026-12-31T10:00:00", "2027-01-01T10:00:00"},

		// Borders belong to the bar that begins.
		{"1w", "0", "2027-01-04T00:00:00", "2027-01-04T00:00:00", "2027-01-11T00:00:00"},
		{"1w", "0", "2027-01-03T23:59:59.999999999", "2026-12-28T00:00:00", "2027-01-04T00:00:00"},
		{"1w", "+08:00", "2027-01-03T16:00:00", "2027-01-03T16:00:00", "2027-01-10T16:00:00"},
		{"1M", "0", "2028-02-29T23:59:59.999999999", "2028-02-01T00:00:00", "2028-03-01T00:00:00"},
		{"1M", "0", "2028-03-01T00:00:00", "2028-03-01T00:00:00", "2028-04-01T00:00:00"},
		{"1M", "+08:00", "2026-11-30T16:00:00", "2026-11-30T16:00:00", "2026-12-31T16:00:00"},
		{"1M", "+08:00", "2026-11-30T15:59:59.999999999", "2026-10-31T16:00:00", "2026-11-30T16:00:00"},
	} {
		i, ok := ParseInterval(c.interval)
		offset, err := ParseOffset(c.zone)
		if !ok || err != nil || i.String() != c.interval {
			t.Fatalf("%s %s: %v, %v", c.interval, c.zone, ok, err)
		}
		start := i.Start(ts(c.at), offset)
		if next := i.Next(start, offset); text(start) != c.start || text(next) != c.next || i.Start(next, offset) != next || i.Start(next-1, offset) != start {
			t.Errorf("%s in %s at %s: %s to %s, want %s to %s", c.interval, c.zone, c.at, text(start), text(next), c.start, c.next)
		}
	}
	if _, ok := ParseInterval("1W"); ok || len(Intervals()) != 16 {
		t.Error("1W is an interval, or there are not 16")
	}
}

func TestOffsetsAndWindows(t *testing.T) {
	for s, want := range map[string]time.Duration{
		"0": 0, "8": 8 * time.Hour, "-1:00": -time.Hour, "05:45": 345 * time.Minute, "+08:00": 8 * time.Hour,
		"-12:00": -12 * time.Hour, "14:00": 14 * time.Hour, "-0:30": -30 * time.Minute,
	} {
		if d, err := ParseOffset(s); err != nil || d != want {
			t.Errorf("ParseOffset(%q) = %v, %v", s, d, err)
		}
	}
	for _, s := range []string{"", "-12:01", "14:01", "15", "1:60", "1:5", "a", "8:", ":30", "008", "8 ", "--1", "UTC"} {
		if d, err := ParseOffset(s); err == nil {
			t.Errorf("ParseOffset(%q) = %v", s, d)
		}
	}
	for s, want := range map[string]time.Duration{"1m": time.Minute, "59m": 59 * time.Minute, "23h": 23 * time.Hour, "1d": 24 * time.Hour, "7d": 168 * time.Hour} {
		if d, ok := ParseWindow(s); !ok || d != want {
			t.Errorf("ParseWindow(%q) = %v, %v", s, d, ok)
		}
	}
	for _, s := range []string{"", "m", "0m", "60m", "24h", "8d", "1w", "1d2h", "01m", "+1m", "1.5h", "1M", "300m"} {
		if d, ok := ParseWindow(s); ok {
			t.Errorf("ParseWindow(%q) = %v", s, d)
		}
	}
}

func TestDecimals(t *testing.T) {
	sym := &market.Symbol{PxDec: 2, QtyDec: 5}
	// 65,000.00 × 0.00010 + 65,000.01 × 0.00020 = 19.5 + 0.000002
	b := Bar{Open: 6_500_000, Close: 6_500_001, Volume: 30, Quote: product(6_500_000, 10).plus(product(6_500_001, 20)), Count: 2}
	if s := string(b.Quote.AppendDecimal(nil, 7)); s != "19.50000200" {
		t.Errorf("quote %s", s)
	}
	if v := b.Quote.Fixed(7); v != (Sum{0, 1_950_000_200}) {
		t.Errorf("quote %v", v)
	}
	// 65,000.00666... rounds up.
	if v := b.AvgPrice(sym); v != 6_500_000_666_667 {
		t.Errorf("average %d", v)
	}
	for _, c := range []struct{ open, close, want int64 }{
		{2_082_527, 2_067_114, -740}, // -0.7401 %
		{21_000, 21_260, 1238},       // 1.23809 %
		{200_000, 200_001, 1},        // 0.0005 % is a half
		{200_000, 199_999, -1},
		{10, 200, 1_900_000},
		{0, 0, 0},
	} {
		b := Bar{Open: c.open, Close: c.close}
		if got := b.ChangePercent(); got != c.want {
			t.Errorf("from %d to %d: %d, want %d", c.open, c.close, got, c.want)
		}
	}
	// 2^64 + 1 units of 10^-7, and more than 8 decimals.
	if s := string(Sum{1, 1}.AppendDecimal(nil, 7)); s != "1844674407370.95516170" {
		t.Errorf("large sum %s", s)
	}
	if s := string(Sum{0, 123_456_789}.AppendDecimal(nil, 10)); s != "0.01234567" {
		t.Errorf("sum with 10 decimals %s", s)
	}
	var s Sum
	if err := s.UnmarshalJSON([]byte("18446744073709551617")); err != nil || s != (Sum{1, 1}) {
		t.Errorf("%v, %v", s, err)
	}
}

func bar(k Kline) string {
	return fmt.Sprintf("%s o%d h%d l%d c%d v%d q%d n%d V%d Q%d ids %d-%d closed %v", text(k.T), k.Open, k.High, k.Low, k.Close,
		k.Volume, k.Quote.Lo, k.Count, k.BuyVolume, k.BuyQuote.Lo, k.First-idBase, k.Last-idBase, k.Closed)
}

// The values are calculated by hand. The log crosses a week and, in UTC+8, a
// month, and some seconds have no trades.
func TestValues(t *testing.T) {
	x := newExchange(ts("2026-11-29T23:59:00")) // a Sunday
	x.at(ts("2026-11-29T23:59:59.999999999"), fill{100, 10, "buy"}, fill{100, 20, "buy"})
	x.at(ts("2026-11-30T00:00:00"), fill{110, 30, "sell"}) // the week begins
	x.at(ts("2026-11-30T00:00:02.5"), fill{90, 10, "buy"})
	x.at(ts("2026-11-30T15:59:59"), fill{120, 10, "buy"})
	x.at(ts("2026-11-30T16:00:00"), fill{130, 20, "sell"}) // December begins in UTC+8
	x.at(ts("2026-11-30T16:03:10.2"))
	// The ID of an empty bar is -1.
	const none = -1 - idBase
	g := x.open(t, nil, -1, len(x.events))
	for _, c := range []struct {
		interval, zone string
		start, end     string
		limit          int
		want           []string
	}{
		{"1s", "0", "2026-11-29T23:59:59", "2026-11-30T00:00:02.999", 1000, []string{
			"2026-11-29T23:59:59 o100 h100 l100 c100 v30 q3000 n2 V30 Q3000 ids 1-2 closed true",
			"2026-11-30T00:00:00 o110 h110 l110 c110 v30 q3300 n1 V0 Q0 ids 3-3 closed true",
			fmt.Sprintf("2026-11-30T00:00:01 o110 h110 l110 c110 v0 q0 n0 V0 Q0 ids %d-%d closed true", none, none),
			"2026-11-30T00:00:02 o90 h90 l90 c90 v10 q900 n1 V10 Q900 ids 4-4 closed true",
		}},
		{"1w", "0", "", "", 1000, []string{
			"2026-11-23T00:00:00 o100 h100 l100 c100 v30 q3000 n2 V30 Q3000 ids 1-2 closed true",
			"2026-11-30T00:00:00 o110 h130 l90 c130 v70 q8000 n4 V20 Q2100 ids 3-6 closed false",
		}},
		{"1M", "0", "", "", 1000, []string{
			"2026-11-01T00:00:00 o100 h130 l90 c130 v100 q11000 n6 V50 Q5100 ids 1-6 closed false",
		}},
		{"1M", "+08:00", "", "", 1000, []string{
			"2026-10-31T16:00:00 o100 h120 l90 c120 v80 q8400 n5 V50 Q5100 ids 1-5 closed true",
			"2026-11-30T16:00:00 o130 h130 l130 c130 v20 q2600 n1 V0 Q0 ids 6-6 closed false",
		}},
		// The first bar must open at startTime or later, the last one at
		// endTime or earlier.
		{"1d", "0", "2026-11-29T00:00:00.001", "", 1000, []string{
			"2026-11-30T00:00:00 o110 h130 l90 c130 v70 q8000 n4 V20 Q2100 ids 3-6 closed false",
		}},
		{"1d", "0", "", "2026-11-30T00:00:00", 1, []string{
			"2026-11-30T00:00:00 o110 h130 l90 c130 v70 q8000 n4 V20 Q2100 ids 3-6 closed false",
		}},
		{"1d", "0", "", "2026-11-29T23:59:59.999", 1, []string{
			"2026-11-29T00:00:00 o100 h100 l100 c100 v30 q3000 n2 V30 Q3000 ids 1-2 closed true",
		}},
		// Before the first trade there is no bar, so the first one is the
		// oldest from startTime on.
		{"1m", "0", "2020-01-01T00:00:00", "", 2, []string{
			"2026-11-29T23:59:00 o100 h100 l100 c100 v30 q3000 n2 V30 Q3000 ids 1-2 closed true",
			"2026-11-30T00:00:00 o110 h110 l90 c90 v40 q4200 n2 V10 Q900 ids 3-4 closed true",
		}},
		{"1m", "0", "", "", 2, []string{
			fmt.Sprintf("2026-11-30T16:02:00 o130 h130 l130 c130 v0 q0 n0 V0 Q0 ids %d-%d closed true", none, none),
			fmt.Sprintf("2026-11-30T16:03:00 o130 h130 l130 c130 v0 q0 n0 V0 Q0 ids %d-%d closed false", none, none),
		}},
		{"1d", "0", "", "2026-11-28T00:00:00", 5, nil},
		{"1d", "0", "2026-12-24T00:00:00", "", 5, nil},
	} {
		r := KlineRange{Start: -1, End: -1, Limit: c.limit}
		r.Interval, _ = ParseInterval(c.interval)
		r.Offset, _ = ParseOffset(c.zone)
		if c.start != "" {
			r.Start = ts(c.start)
		}
		if c.end != "" {
			r.End = ts(c.end)
		}
		ks, err := g.Klines(t.Context(), g.sym, r)
		var got []string
		for _, k := range ks {
			got = append(got, bar(k))
			if k.CloseTime != r.Interval.Next(k.T, r.Offset)-1 {
				t.Errorf("%s closes at %s", bar(k), text(k.CloseTime))
			}
		}
		if err != nil || !slices.Equal(got, c.want) {
			t.Errorf("%s %s from %q to %q: %v\n got %q\nwant %q", c.interval, c.zone, c.start, c.end, err, got, c.want)
		}
	}

	ticker := func(tk Ticker, err error) string {
		return fmt.Sprintf("%s to %s o%d h%d l%d c%d Q%d v%d q%d n%d ids %d-%d before %d, %v", text(tk.T), text(tk.CloseTime), tk.Open, tk.High, tk.Low,
			tk.Close, tk.LastQty, tk.Volume, tk.Quote.Lo, tk.Count, tk.First-idBase, tk.Last-idBase, tk.PrevClose, err)
	}
	if err := g.View(g.sym, func(v *View) {
		for _, c := range []struct{ what, got, want string }{
			{"24 hours", ticker(v.Day()), "2026-11-29T16:03:10 to 2026-11-30T16:03:10.2 o100 h130 l90 c130 Q20 v100 q11000 n6 ids 1-6 before 0, <nil>"},
			{"16h", ticker(v.Window(16 * time.Hour)), "2026-11-30T00:03:00 to 2026-11-30T16:03:10.2 o120 h130 l120 c130 Q20 v30 q3800 n2 ids 5-6 before 90, <nil>"},
			{"3m", ticker(v.Window(3 * time.Minute)), "2026-11-30T16:00:00 to 2026-11-30T16:03:10.2 o130 h130 l130 c130 Q20 v20 q2600 n1 ids 6-6 before 120, <nil>"},
			{"1m", ticker(v.Window(time.Minute)), fmt.Sprintf("2026-11-30T16:02:00 to 2026-11-30T16:03:10.2 o0 h0 l0 c0 Q0 v0 q0 n0 ids %d-%d before 130, <nil>", -idBase, -idBase)},
			{"day", ticker(v.TradingDay(0)), "2026-11-30T00:00:00 to 2026-11-30T23:59:59.999999999 o110 h130 l90 c130 Q20 v70 q8000 n4 ids 3-6 before 100, <nil>"},
			{"day in UTC+8", ticker(v.TradingDay(8 * time.Hour)), "2026-11-30T16:00:00 to 2026-12-01T15:59:59.999999999 o130 h130 l130 c130 Q20 v20 q2600 n1 ids 6-6 before 120, <nil>"},
		} {
			if c.got != c.want {
				t.Errorf("%s:\n got %s\nwant %s", c.what, c.got, c.want)
			}
		}
		// 1.20 × 0.0001 and 1.30 × 0.0002: 0.00038 / 0.0003 = 1.26666667
		a, err := v.AvgPrice(g.sym)
		if want := (Average{5, 126_666_667, ts("2026-11-30T16:00:00")}); err != nil || a != want {
			t.Errorf("average %+v, %v; want %+v", a, err, want)
		}
	}); err != nil {
		t.Fatal(err)
	}
	// 10 minutes later nobody has traded for 5 minutes.
	x.at(ts("2026-11-30T16:13:00"))
	g.read(x.events[len(x.events)-1:])
	_ = g.View(g.sym, func(v *View) {
		if a, err := v.AvgPrice(g.sym); err != nil || a != (Average{5, 130_000_000, ts("2026-11-30T16:00:00")}) {
			t.Errorf("average without trades %+v, %v", a, err)
		}
	})
}

// The windows of two examples in the public documentation begin where they do
// there.
func TestWindowStart(t *testing.T) {
	for _, c := range []struct{ now, size, open int64 }{
		{1641287867099, 1, 1641201420000},
		{1660184865291, 7, 1659580020000},
	} {
		now := c.now * int64(time.Millisecond)
		x := newExchange(now - 8*day)
		x.at(now-8*day, fill{100, 10, "buy"})
		x.at(now)
		g := x.open(t, nil, -1, len(x.events))
		if err := g.View(g.sym, func(v *View) {
			tk, err := v.Window(time.Duration(c.size * day))
			if err != nil || tk.T != c.open*int64(time.Millisecond) || tk.CloseTime != now {
				t.Errorf("%d days until %d begin at %d, %v", c.size, c.now, tk.T, err)
			}
		}); err != nil {
			t.Error(err)
		}
	}
}

// A gateway that has always run, one that starts from a checkpoint and one whose
// ClickHouse has no bars yet give the answers that adding up all trades gives.
func TestRestartChangesNothing(t *testing.T) {
	for seed := range uint64(2) {
		rng := rand.New(rand.NewPCG(seed, 1))
		x := newExchange(ts("2026-11-20T10:00:00"))
		x.random(rng, 11_000)
		if n := len(x.trades); n < market.MaxTrades+1000 {
			t.Fatalf("%d trades fit in memory", n)
		}
		o := oracle{x.trades, x.now}
		h := &clickhouse{trades: x.trades, stored: true}
		all := len(x.events)
		who := map[string]*gateway{"always on": x.open(t, h, -1, all)}
		for _, back := range []int{2, 30, 5000} {
			g := x.open(t, h, all-1-back, all)
			g.restored()
			who[fmt.Sprintf("restarted %d records before the end", back)] = g
		}
		late := x.open(t, &clickhouse{trades: x.trades}, all-1000, all)
		late.restored()
		who["without bars in ClickHouse"] = late
		for name, g := range who {
			equal(t, name, o.ask(g, rng, 25), false)
		}
	}
}

// If ClickHouse lacks a trade, each answer is right or an error.
func TestMissingTrades(t *testing.T) {
	rng := rand.New(rand.NewPCG(9, 1))
	x := newExchange(ts("2026-11-20T10:00:00"))
	x.random(rng, 9000)
	o, all := oracle{x.trades, x.now}, len(x.events)
	total, right := 0, 0
	for range 10 {
		h := &clickhouse{stored: rng.IntN(2) == 0}
		at := rng.IntN(len(x.trades) - 600)
		h.trades = slices.Delete(slices.Clone(x.trades), at, at+1+rng.IntN(3))
		g := x.open(t, h, all-1-rng.IntN(500), all)
		g.restored()
		answers := o.ask(g, rng, 25)
		total += len(answers)
		right += equal(t, fmt.Sprintf("without trade %d of %d", at, len(x.trades)), answers, true)
	}
	if right < total/4 || right == total {
		t.Fatalf("%d of %d answers are not errors", right, total)
	}
	t.Logf("%d of %d answers are right, the others are errors", right, total)
}

func (g *gateway) day() (Ticker, error) {
	var tk Ticker
	err := market.ErrTrades
	if e := g.View(g.sym, func(v *View) { tk, err = v.Day() }); e != nil {
		return tk, e
	}
	return tk, err
}

// While ClickHouse is behind or does not answer, a gateway refuses what it
// cannot have, and serves what its own trades cover.
func TestRestoreWaits(t *testing.T) {
	x := newExchange(ts("2026-11-30T10:00:00"))
	for i := range int64(100) {
		x.at(ts("2026-11-30T10:00:00")+i*10*second, fill{100 + i, 10, "buy"})
	}
	checkpoint := len(x.events) - 1
	h := &clickhouse{err: errors.New("no connection")}
	g := x.open(t, h, checkpoint, len(x.events))
	refuses := func(when string) {
		t.Helper()
		if tk, err := g.day(); !errors.Is(err, market.ErrTrades) {
			t.Fatalf("%s: 24 hours %+v, %v", when, tk, err)
		}
		if ks, err := g.Klines(t.Context(), g.sym, KlineRange{Interval: Interval1h, Start: -1, End: -1, Limit: 1}); !errors.Is(err, market.ErrTrades) {
			t.Fatalf("%s: klines %+v, %v", when, ks, err)
		}
		if tr, err := g.Trades(t.Context(), g.sym, market.Range{Limit: 5, FromID: -1, Start: -1, End: -1}); !errors.Is(err, market.ErrTrades) {
			t.Fatalf("%s: trades %+v, %v", when, tr, err)
		}
		if done, err := g.restore(t.Context()); done || err == nil {
			t.Fatalf("%s: the restore ends: %v", when, err)
		}
	}
	x.at(x.now)
	x.at(x.now+second, fill{300, 10, "sell"})
	g.read(x.events[checkpoint+1:])
	refuses("ClickHouse does not answer")
	h.err = nil
	h.set(x.trades[:90])
	refuses("ClickHouse is behind")
	if g.Err() == nil {
		t.Fatal("the gateway is ready before the restore")
	}

	// The minute after the first own trade is complete without ClickHouse.
	from := len(x.events)
	x.at(x.now+2*minute, fill{310, 10, "sell"})
	x.at(x.now + second)
	g.read(x.events[from:])
	ks, err := g.Klines(t.Context(), g.sym, KlineRange{Interval: Interval1m, Start: -1, End: -1, Limit: 2})
	if err != nil || len(ks) != 2 || ks[0].Count != 0 || ks[0].Close != 300 || ks[1].Close != 310 {
		t.Fatalf("own minutes %+v, %v", ks, err)
	}

	h.set(x.trades[:100])
	g.restored()
	if tk, err := g.day(); err != nil || tk.Count != 102 || tk.Open != 100 || tk.Close != 310 {
		t.Fatalf("24 hours after the restore %+v, %v", tk, err)
	}
	equal(t, "after the restore", oracle{x.trades, x.now}.ask(g, rand.New(rand.NewPCG(1, 1)), 30), false)
}

// If ClickHouse has the first own trade but not the one before it, the gap does
// not close. The gateway goes on with its own trades.
func TestGapAtTheStart(t *testing.T) {
	x := newExchange(ts("2026-11-30T10:00:00"))
	for i := range int64(50) {
		x.at(x.now+i*second, fill{100 + i, 10, "buy"})
	}
	n := len(x.events)
	x.at(x.now)
	x.at(x.now+second, fill{200, 10, "buy"})
	x.at(x.now+25*hour, fill{210, 10, "buy"})
	h := &clickhouse{trades: slices.Delete(slices.Clone(x.trades), 49, 50)}
	g := x.open(t, h, n-1, n+3)
	g.restored()
	if tk, err := g.day(); !errors.Is(err, market.ErrTrades) {
		t.Fatalf("24 hours over a gap: %+v, %v", tk, err)
	}
	g.read(x.events[n+3:])
	if tk, err := g.day(); err != nil || tk.Count != 1 || tk.PrevClose != 200 {
		t.Fatalf("24 hours later: %+v, %v", tk, err)
	}
	// The part before the gap is in ClickHouse, with a trade after it.
	ks, err := g.Klines(t.Context(), g.sym, KlineRange{Interval: Interval1s, Start: 0, End: x.trades[40].Time, Limit: 1000})
	if err != nil || ks[len(ks)-1].Close != 140 {
		t.Fatalf("klines before the gap: %v", err)
	}
}

// Without ClickHouse the values count from the start of the gateway on.
func TestWithoutHistory(t *testing.T) {
	x := newExchange(ts("2026-11-30T10:00:00"))
	x.at(x.now, fill{100, 10, "buy"})
	n := len(x.events)
	x.at(x.now + minute)
	x.at(x.now + minute)
	g := x.open(t, nil, n-1, n+2)
	hourly := KlineRange{Interval: Interval1h, Start: -1, End: -1, Limit: 10}
	if _, err := g.day(); !errors.Is(err, market.ErrTrades) {
		t.Fatalf("24 hours before the first trade: %v", err)
	}
	if ks, err := g.Klines(t.Context(), g.sym, hourly); !errors.Is(err, market.ErrTrades) {
		t.Fatalf("klines before the first trade: %+v, %v", ks, err)
	}
	x.at(x.now+hour, fill{120, 20, "buy"})
	g.read(x.events[n+2:])
	if tk, err := g.day(); err != nil || tk.Count != 1 || tk.Open != 120 || tk.PrevClose != 0 {
		t.Fatalf("24 hours %+v, %v", tk, err)
	}
	if ks, err := g.Klines(t.Context(), g.sym, hourly); err != nil || len(ks) != 1 || ks[0].Volume != 20 {
		t.Fatalf("klines %+v, %v", ks, err)
	}
	hourly.End = x.now - hour
	if ks, err := g.Klines(t.Context(), g.sym, hourly); !errors.Is(err, market.ErrTrades) {
		t.Fatalf("klines before the first own trade: %+v, %v", ks, err)
	}
	hourly.Start = 0
	if ks, err := g.Klines(t.Context(), g.sym, hourly); !errors.Is(err, market.ErrTrades) {
		t.Fatalf("klines from 1970 until before the first own trade: %+v, %v", ks, err)
	}
	if done, err := g.restore(t.Context()); !done || err != nil || g.Err() != nil {
		t.Fatalf("restore without ClickHouse: %v, %v, %v", done, err, g.Err())
	}
}

// A source without trades has complete, empty answers.
func TestNoTrades(t *testing.T) {
	x := newExchange(ts("2026-11-30T10:00:00"))
	x.at(x.now + second)
	x.at(x.now + second)
	for name, h := range map[string]History{"with ClickHouse": &clickhouse{}, "without": nil} {
		g := x.open(t, h, 0, len(x.events))
		g.restored()
		tk, err := g.day()
		if err != nil || tk.Count != 0 {
			t.Fatalf("%s: 24 hours %+v, %v", name, tk, err)
		}
		if ks, err := g.Klines(t.Context(), g.sym, KlineRange{Interval: Interval1d, Start: 0, End: -1, Limit: 10}); err != nil || len(ks) != 0 {
			t.Fatalf("%s: klines %+v, %v", name, ks, err)
		}
		if err := g.View(g.sym, func(v *View) {
			if a, err := v.AvgPrice(g.sym); err != nil || a.Price != 0 {
				t.Fatalf("%s: average %+v, %v", name, a, err)
			}
			if k, ok, err := v.Kline(Interval1m, 0, v.Time()); ok || err != nil {
				t.Fatalf("%s: kline %+v, %v", name, k, err)
			}
		}); err != nil {
			t.Fatal(err)
		}
	}
}

// A gateway that has to start again from a checkpoint keeps its bars if it has
// every trade before it, and restores them if not. Trades that it reads twice
// count once.
func TestStateStartsAgain(t *testing.T) {
	rng := rand.New(rand.NewPCG(4, 1))
	x := newExchange(ts("2026-11-20T10:00:00"))
	x.random(rng, 3000)
	all := len(x.events)
	cut := all - 400 // the first record of an action
	for x.events[cut-1].Time == x.events[cut].Time {
		cut++
	}
	h := &clickhouse{trades: x.trades, stored: true}
	g := x.open(t, h, -1, all-500)
	g.checkpoint(x, all-900) // the records after it come again
	g.read(x.events[all-899 : cut])
	g.restored()
	now := x.events[cut-1].Time
	seen := oracle{slices.DeleteFunc(slices.Clone(x.trades), func(tr market.Trade) bool { return tr.Time > now }), now}
	equal(t, "read again", seen.ask(g, rng, 20), false)

	g.checkpoint(x, all-100) // 300 records are missing
	g.read(x.events[all-99:])
	if tk, err := g.day(); !errors.Is(err, market.ErrTrades) {
		t.Fatalf("24 hours without the missed trades: %+v, %v", tk, err)
	}
	g.restored()
	equal(t, "after missed records", oracle{x.trades, x.now}.ask(g, rng, 20), false)
}

// next sees each trade before a query can, and the end of a bar after it.
type next struct {
	market.Listener
	g      *gateway
	counts []int64
	closed []string
}

func (n *next) OnUpdate(u *market.Update) {
	if len(u.Trades) > 0 {
		b := n.g.symbol(u.Sym)
		b.mu.Lock()
		defer b.mu.Unlock()
		n.counts = append(n.counts, u.Trades[0].ID-b.last.ID)
	}
}

func (n *next) OnTime(sym *market.Symbol, now int64) {
	_ = n.g.View(sym, func(v *View) {
		if k, ok, err := v.Kline(Interval1s, 0, now-second); err == nil && ok {
			n.closed = append(n.closed, fmt.Sprintf("%s n%d %v", text(k.T)[17:], k.Count, k.Closed))
		}
	})
}

func (n *next) OnBatchEnd(time.Duration) {}
func (n *next) OnRemoved(*market.Symbol) {}
func (n *next) OnRestart()               {}

func TestListenerOrder(t *testing.T) {
	x := newExchange(ts("2026-11-30T10:00:00"))
	x.at(ts("2026-11-30T10:00:01.2"), fill{100, 10, "buy"})
	x.at(ts("2026-11-30T10:00:01.9"), fill{100, 10, "buy"}, fill{101, 10, "buy"})
	x.at(ts("2026-11-30T10:00:03.1"))
	x.at(ts("2026-11-30T10:00:04"))
	l := &next{g: &gateway{t: t}}
	l.g.Stats, _ = New(l, market.Config{Source: market.SourceAny, Kafka: true}, nil)
	l.g.read(x.events)
	// The first trade is one ahead of a state that knows nothing yet.
	if want := []int64{idBase + 1, 1}; !slices.Equal(l.counts, want) {
		t.Errorf("trades come %v after those of the bars, want %v", l.counts, want)
	}
	if want := []string{"02 n0 true", "03 n0 true"}; !slices.Equal(l.closed, want) {
		t.Errorf("ended bars %q, want %q", l.closed, want)
	}
}

// moments calls check with the present view and an earlier moment, at most a
// minute ago.
type moments struct {
	next
	rng   *rand.Rand
	past  []Moment
	check func(v *View, m Moment)
}

func (n *moments) OnTime(sym *market.Symbol, now int64) {
	n.past = slices.DeleteFunc(append(n.past, n.g.Now(sym)), func(m Moment) bool { return m.time < now-minute })
	_ = n.g.View(sym, func(v *View) { n.check(v, n.past[n.rng.IntN(len(n.past))]) })
}

// DayAt returns what Day returned at the moment, also if the gateway did not
// have the older trades then.
func TestDayAt(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 1))
	x := newExchange(ts("2026-11-20T10:00:00"))
	x.random(rng, 5000)
	for _, back := range []int{len(x.events), 3000, 200, 20} {
		right, between := 0, 0
		l := &moments{next: next{g: &gateway{t: t}}, rng: rng}
		l.check = func(v *View, m Moment) {
			if _, err := v.Day(); err != nil {
				return
			}
			n := sort.Search(len(x.trades), func(i int) bool { return x.trades[i].ID > m.last })
			got, err := v.DayAt(m)
			if errors.Is(err, market.ErrTrades) && n > 0 && n < len(x.trades) && x.trades[n].Time/second == x.trades[n-1].Time/second {
				between++
				return
			}
			want := oracle{trades: x.trades[:n]}.bar(floor(m.time-day, second), math.MaxInt64)
			if err != nil || got != want {
				t.Fatalf("%d records before the end, at %s: %v\n got %+v\nwant %+v", back, text(m.time), err, got, want)
			}
			right++
		}
		l.g.Stats, _ = New(l, market.Config{Source: market.SourceAny, Kafka: true}, &clickhouse{trades: x.trades})
		start := len(x.events) - 1 - back
		if start >= 0 {
			l.g.checkpoint(x, start)
		}
		l.g.read(x.events[start+1:][:back/2])
		l.g.restored()
		l.g.read(x.events[start+1:][back/2:])
		if right == 0 || between > right {
			t.Errorf("%d records before the end: %d right, %d between two trades of a second", back, right, between)
		}
	}
}

// Run restores by itself and ends with its context.
func TestRun(t *testing.T) {
	x := newExchange(ts("2026-11-30T10:00:00"))
	x.at(x.now, fill{100, 10, "buy"})
	x.at(x.now + second)
	g := x.open(t, &clickhouse{trades: x.trades}, len(x.events)-3, len(x.events))
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); g.Run(ctx) }()
	for deadline := time.Now().Add(20 * time.Second); g.Err() != nil; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the restore does not end")
		}
	}
	if tk, err := g.day(); err != nil || tk.Count != 1 {
		t.Errorf("24 hours %+v, %v", tk, err)
	}
	stop()
	<-done
}

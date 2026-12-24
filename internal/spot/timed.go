package spot

import (
	"time"

	"github.com/JayChoi1736/liquiflow/internal/fanout"
	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/stats"
)

// The klines, the tickers and the average price are timed streams. They send
// when the feed time enters a new second, with the values that a query gets at
// that moment. The feed time is part of the log, so gateways with the same
// history send the same values at the same time.

const (
	// klinePeriod is the time between two messages of a kline stream, except
	// for klines of a second, which have one in each second.
	klinePeriod = 2 * time.Second
	// maxClosings is the number of closing messages that a kline stream sends
	// at once. After a long restore, thousands can be due, and they would
	// fill the queues of the connections.
	maxClosings = 20
)

// klineZones are the time zones of the kline streams.
var klineZones = []struct {
	suffix string
	offset time.Duration
}{{"", 0}, {"@+08:00", 8 * time.Hour}}

// rollingWindows are the windows of the tickers that begin at a minute.
var rollingWindows = []struct {
	name string
	size time.Duration
}{{"1h", time.Hour}, {"4h", 4 * time.Hour}, {"1d", 24 * time.Hour}}

// arrayNames are the streams of all symbols: the mini ticker, and then the
// tickers of rollingWindows.
var arrayNames = []string{"!miniTicker@arr"}

func init() {
	for _, w := range rollingWindows {
		kinds["ticker_"+w.name] = fanout.Latest
		arrayNames = append(arrayNames, "!ticker_"+w.name+"@arr")
	}
	for _, i := range stats.Intervals() {
		for _, z := range klineZones {
			kinds["kline_"+i.String()+z.suffix] = fanout.Ordered // the closing message must arrive
		}
	}
}

// timedStreams has the timed streams of one symbol.
type timedStreams struct {
	klines         []*klineStream
	mini, day, avg *stream
	rolling        []*stream // in the order of rollingWindows

	time  int64        // feed time of the last call of OnTime
	due   bool         // the tickers of this second have not been sent
	began stats.Moment // the last call of OnTime before the gateway began to serve
	shown []*stats.Bar // for each of arrayNames, the last numbers since then; nil if there are none
}

type klineStream struct {
	*stream
	interval stats.Interval
	offset   time.Duration
	open     int64 // the oldest bar whose closing message has not been sent
}

func newTimedStreams(open func(kind string) *stream) timedStreams {
	t := timedStreams{mini: open("miniTicker"), day: open("ticker"), avg: open("avgPrice"), shown: make([]*stats.Bar, len(arrayNames))}
	for _, w := range rollingWindows {
		t.rolling = append(t.rolling, open("ticker_"+w.name))
	}
	for _, i := range stats.Intervals() {
		for _, z := range klineZones {
			t.klines = append(t.klines, &klineStream{stream: open("kline_" + i.String() + z.suffix), interval: i, offset: z.offset})
		}
	}
	return t
}

// OnTime implements market.Listener. A symbol with an open action comes later
// than the others, and its klines do not hold up theirs. The tickers wait for
// all symbols, because one array has them all.
func (s *Streams) OnTime(sym *market.Symbol, ts int64) {
	y := s.of(sym)
	if s.serving = s.serving || s.State.Err() == nil; !s.serving {
		// Nobody has a stream, so what has happened until now is no change.
		y.began = s.Stats.Now(sym)
		clear(y.shown)
	}
	s.sendKlines(y, ts)
	y.time, y.due = ts, true
	symbols := s.State.Symbols()
	for _, sym := range symbols {
		if !s.of(sym).due {
			return
		}
	}
	for _, sym := range symbols {
		s.of(sym).due = false
	}
	s.sendTickers(symbols)
}

func (s *Streams) sendKlines(y *symbolStreams, now int64) {
	newPeriod := y.time/int64(klinePeriod) != now/int64(klinePeriod)
	var wanted []*klineStream
	for _, k := range y.klines {
		if !newPeriod && k.interval != stats.Interval1s {
			continue
		}
		subscribed := k.HasSubscribers()
		if !subscribed || k.open == 0 || k.open > now {
			k.open = k.interval.Start(now, k.offset)
		}
		if subscribed {
			wanted = append(wanted, k)
		}
	}
	if len(wanted) == 0 {
		return
	}
	// An error means that there is nothing to send yet.
	_ = s.Stats.View(y.sym, func(v *stats.View) {
		for _, k := range wanted {
			s.sendKline(y, k, v)
		}
	})
}

// sendKline sends the closing message of each bar that has ended since the last
// call, or else the present bar. While older trades are being restored, the
// stream waits for the bars that need them.
func (s *Streams) sendKline(y *symbolStreams, k *klineStream, v *stats.View) {
	publish := func(b stats.Kline) {
		s.publish(k.stream, func(dst []byte, unit time.Duration) []byte {
			return y.appendKline(dst, v.Time(), k.interval, &b, unit)
		})
	}
	closed := 0
	for present := k.interval.Start(v.Time(), k.offset); k.open < present && closed < maxClosings; {
		b, ok, err := v.Kline(k.interval, k.offset, k.open)
		if err != nil && !v.Restored() {
			return
		}
		if ok {
			publish(b)
			closed++
		}
		k.open = k.interval.Next(k.open, k.offset)
	}
	if closed > 0 {
		return
	}
	if b, ok, _ := v.Kline(k.interval, k.offset, k.open); ok {
		publish(b)
	}
}

// sendTickers sends the tickers and the average prices. An array has only the
// symbols whose numbers differ from those of the last second in which they were
// known, or else from those when the gateway began to serve.
func (s *Streams) sendTickers(symbols []*market.Symbol) {
	changed := make([][]payload, len(arrayNames))
	for _, sym := range symbols {
		y := s.of(sym)
		// As in sendKlines, an error means that there is nothing to send yet.
		_ = s.Stats.View(sym, func(v *stats.View) {
			now := v.Time()
			send := func(st *stream, array int, numbers stats.Bar, differ func(since stats.Moment) bool, encode payload) {
				s.publish(st, encode)
				last := y.shown[array]
				y.shown[array] = &numbers
				if last != nil && *last != numbers || last == nil && differ(y.began) {
					changed[array] = append(changed[array], encode)
				}
			}
			if t, err := v.Day(); err == nil {
				numbers := miniNumbers(&t.Bar)
				differ := func(since stats.Moment) bool {
					b, err := v.DayAt(since)
					if err != nil {
						return v.DayChanged(since)
					}
					return miniNumbers(&b) != numbers
				}
				send(y.mini, 0, numbers, differ, func(dst []byte, unit time.Duration) []byte { return y.appendMiniTicker(dst, now, &t, unit) })
				if _, best, err := s.State.BBO(sym); err == nil {
					s.publish(y.day, func(dst []byte, unit time.Duration) []byte { return y.appendTicker(dst, now, &t, &best, unit) })
				}
			}
			for i, w := range rollingWindows {
				if t, err := v.Window(w.size); err == nil {
					numbers := t.Bar
					numbers.T = 0
					differ := func(since stats.Moment) bool { return v.WindowChanged(w.size, since) }
					send(y.rolling[i], 1+i, numbers, differ, func(dst []byte, unit time.Duration) []byte { return y.appendRollingTicker(dst, now, w.name, &t, unit) })
				}
			}
			if a, err := v.AvgPrice(sym); err == nil {
				s.publish(y.avg, func(dst []byte, unit time.Duration) []byte { return y.appendAvgPrice(dst, now, &a, unit) })
			}
		})
	}
	for i, items := range changed {
		if len(items) > 0 {
			s.publish(newStream(s.array(arrayNames[i])), func(dst []byte, unit time.Duration) []byte { return appendArray(dst, items, unit) })
		}
	}
}

// miniNumbers returns the fields of b that a mini ticker shows.
func miniNumbers(b *stats.Bar) stats.Bar {
	return stats.Bar{Open: b.Open, High: b.High, Low: b.Low, Close: b.Close, Volume: b.Volume, Quote: b.Quote}
}

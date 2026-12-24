package spot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/JayChoi1736/liquiflow/internal/fanout"
	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/stats"
)

// trade applies an action with one trade, and a change of the best bid.
func (g *gateway) trade(after time.Duration, sym string, px, qty int, aggressor string) {
	g.Helper()
	g.ids[sym]++
	id := map[string]int{"BTC-USD": 300, "ETH-USD": 310}[sym] + g.ids[sym]
	g.event(after, "trade", fmt.Sprintf(`,"sym":%q,"px":%d,"qty":%d,"aggressor":%q,"tid":%d,"aid":%d`, sym, px, qty, aggressor, id, id-100))
	g.event(after, "level", fmt.Sprintf(`,"sym":%q,"u":%d,"bids":[],"asks":[]`, sym, g.streams.last(sym)+1))
}

func (s *Streams) last(sym string) int64 {
	for _, desc := range s.State.Symbols() {
		if desc.Feed == sym {
			u, _, _, _ := s.State.Depth(desc, 1)
			return u
		}
	}
	return 0
}

// message is a message of a combined stream.
type message struct {
	Stream string
	Data   json.RawMessage
}

// drain returns what has been sent to the client until now.
func (c *client) drain() (out []message) {
	c.Helper()
	c.send(`{"method":"GET_PROPERTY","params":["combined"],"id":"drain"}`)
	for {
		msg := c.read()
		if strings.HasPrefix(msg, `{"result"`) {
			return out
		}
		var m message
		if err := json.Unmarshal([]byte(msg), &m); err != nil {
			c.Fatal(err)
		}
		out = append(out, m)
	}
}

// rest reads the answer of a REST path into v.
func (g *gateway) rest(path string, v any) {
	g.Helper()
	w := get(New(g.streams.State, g.streams.Stats, Options{}), Prefix+path)
	if err := json.Unmarshal(w.Body.Bytes(), v); w.Code != 200 || err != nil {
		g.Fatalf("%s: %d %s, %v", path, w.Code, w.Body, err)
	}
}

// atOnce lets a connection write each message without a wait.
func atOnce(o *fanout.Options) { o.FlushInterval = 0 }

func TestTimedPayloads(t *testing.T) {
	const (
		kline = `"f":301,"L":304,"o":"65000.00000000","c":"65001.50000000","h":"65001.50000000","l":"64999.00000000",` +
			`"v":"0.00080000","n":4,"x":%t,"q":"52.00050000","V":"0.00040000","Q":"26.00060000","B":"0"}}`
		mini = `"s":"BTCUSDT","c":"65001.50000000","o":"65000.00000000","h":"65001.50000000","l":"64999.00000000","v":"0.00080000","q":"52.00050000"}`
		roll = `"s":"BTCUSDT","p":"1.50000000","P":"0.002","o":"65000.00000000","h":"65001.50000000","l":"64999.00000000","c":"65001.50000000",` +
			`"w":"65000.62500000","v":"0.00080000","q":"52.00050000",`
		last = `"F":301,"L":304,"n":4}`
	)
	payloads := func(micros bool) (out [][2]string) {
		at := func(ms int64) string { // the time, or the end of the millisecond if it is that of a bar
			switch {
			case !micros:
				return fmt.Sprint(ms)
			case ms%1000 == 999:
				return fmt.Sprintf("%d999", ms)
			}
			return fmt.Sprintf("%d000", ms)
		}
		add := func(stream, typ, rest string) {
			out = append(out, [2]string{stream, `{"e":"` + typ + `","E":` + at(1798074012000) + `,` + rest})
		}
		bar := func(stream, interval string, from, to int64, closed bool) {
			add("btcusdt@kline_"+stream, "kline", `"s":"BTCUSDT","k":{"t":`+at(from)+`,"T":`+at(to)+`,"s":"BTCUSDT","i":"`+interval+`",`+fmt.Sprintf(kline, closed))
		}
		bar("1s", "1s", 1798074011000, 1798074011999, true)
		bar("1m", "1m", 1798074000000, 1798074059999, false)
		bar("1d", "1d", 1798070400000, 1798156799999, false)
		bar("1d@+08:00", "1d", 1798041600000, 1798127999999, false)
		bar("1w", "1w", 1797811200000, 1798415999999, false)
		bar("1M", "1M", 1796083200000, 1798761599999, false)
		add("btcusdt@miniTicker", "24hrMiniTicker", mini)
		add("btcusdt@ticker", "24hrTicker", `"s":"BTCUSDT","p":"1.50000000","P":"0.002","w":"65000.62500000","x":"0.00000000","c":"65001.50000000","Q":"0.00040000",`+
			`"b":"64998.00000000","B":"0.00070000","a":"64999.00000000","A":"0.00050000","o":"65000.00000000","h":"65001.50000000","l":"64999.00000000",`+
			`"v":"0.00080000","q":"52.00050000","O":`+at(1797987612000)+`,"C":`+at(1798074012000)+`,`+last)
		window := func(name string, from int64) (typ, rest string) {
			return name + "Ticker", roll + `"O":` + at(from) + `,"C":` + at(1798074012000) + `,` + last
		}
		for _, w := range []struct {
			name string
			from int64
		}{{"1h", 1798070400000}, {"4h", 1798059600000}, {"1d", 1797987600000}} {
			typ, rest := window(w.name, w.from)
			add("btcusdt@ticker_"+w.name, typ, rest)
		}
		add("btcusdt@avgPrice", "avgPrice", `"s":"BTCUSDT","i":"5m","w":"65000.62500000","T":`+at(1798074011100)+`}`)
		// ETHUSDT has never traded here, so nothing is known about it.
		for i, j := range []int{6, 8, 9, 10} {
			out = append(out, [2]string{arrayNames[i], "[" + out[j][1] + "]"})
		}
		return out
	}

	g := serving(t, nil)
	var names []string
	for _, p := range payloads(false) {
		names = append(names, p[0])
	}
	all := strings.Join(names, "/")
	type form struct {
		c                *client
		combined, micros bool
	}
	clients := []form{
		{g.dial("/ws/" + all), false, false},
		{g.dial("/stream?streams=" + all), true, false},
		{g.dial("/stream?streams=" + strings.NewReplacer("+", "%2B", "!", "%21").Replace(all) + "&timeUnit=MICROSECOND"), true, true},
		{subscribed(g.dial("/ws?timeUnit=microsecond"), strings.ReplaceAll(all, "+", "\\u002B")), false, true},
	}
	g.action(40 * time.Millisecond)
	g.event(100*time.Millisecond, "trade", `,"sym":"BTC-USD","px":6500150,"qty":40,"aggressor":"buy","tid":304,"aid":203`)
	g.event(100*time.Millisecond, "level", `,"sym":"BTC-USD","u":502,"bids":[[6499800,70]],"asks":[]`)
	g.event(time.Second, "heartbeat", "")
	for _, f := range clients {
		for _, p := range payloads(f.micros) {
			if f.combined {
				f.c.want(`{"stream":"` + p[0] + `","data":` + p[1] + `}`)
			} else {
				f.c.want(p[1])
			}
		}
		if more := f.c.drain(); len(more) != 0 {
			t.Fatalf("got %d more messages", len(more))
		}
	}
}

func TestUnknownTimedStreams(t *testing.T) {
	g := serving(t, nil)
	for _, name := range []string{
		"btcusdt@kline_2m", "btcusdt@kline_1m@+09:00", "btcusdt@kline_1m@100ms", "btcusdt@kline", "btcusdt@ticker_2h",
		"btcusdt@arr", "!ticker@arr", "!miniTicker", "!ticker_2h@arr", "btcusdt@avgprice",
	} {
		_, resp, err := websocket.Dial(t.Context(), g.url+"/ws/"+name, nil)
		if err == nil || resp == nil || resp.StatusCode != 400 {
			t.Fatalf("%s: %v, want status 400", name, err)
		}
		if body, _ := io.ReadAll(resp.Body); !strings.Contains(string(body), `unknown stream \"`+name) {
			t.Errorf("%s: got %s", name, body)
		}
	}
	const name = "btcusdt@kline_1w@+08:00"
	g.dial("/stream?streams="+name).ask(`{"method":"LIST_SUBSCRIPTIONS","id":1}`, `{"result":["`+name+`"],"id":1}`)
}

// Each stream has its documented number of messages, also in a quiet market.
// The streams of all symbols are silent then.
func TestUpdateSpeeds(t *testing.T) {
	g := serving(t, nil)
	var names []string
	for kind := range kinds {
		if !strings.Contains(kind, "depth") {
			names = append(names, "btcusdt@"+kind)
		}
	}
	names = append(names, arrayNames...)
	g.trade(100*time.Millisecond, "BTC-USD", 6500000, 10, "buy")
	g.event(time.Second, "heartbeat", "")
	c := g.dial("/stream?streams=" + strings.Join(names, "/"))
	for ms := 1100; ms <= 11000; ms += 100 {
		g.event(time.Duration(ms)*time.Millisecond, "heartbeat", "")
	}
	got := map[string]int{}
	for _, m := range c.drain() {
		got[m.Stream]++
	}
	for _, name := range names {
		want := 10
		switch {
		case strings.HasPrefix(name, "!"), strings.HasSuffix(name, "rade"), strings.HasSuffix(name, "bookTicker"):
			want = 0
		case strings.Contains(name, "kline") && !strings.Contains(name, "kline_1s"):
			want = 5
		}
		if got[name] != want {
			t.Errorf("%s sent %d messages in 10 seconds, want %d", name, got[name], want)
		}
	}
}

type klineMessage struct {
	K struct {
		Start  int64 `json:"t"`
		End    int64 `json:"T"`
		Closed bool  `json:"x"`
	}
}

// A kline stream sends one closing message for each bar, in order, and between
// them only the present bar. All values are those that REST answers with at the
// same moment.
func TestKlinesEqualREST(t *testing.T) {
	for _, tt := range []struct {
		from, to stats.Interval
		gap      time.Duration // at most maxClosings bars of from
	}{
		{stats.Interval1s, stats.Interval1m, 15 * time.Second},
		{stats.Interval3m, stats.Interval30m, 50 * time.Minute},
		{stats.Interval1h, stats.Interval1M, 19 * time.Hour},
	} {
		t.Run(tt.from.String(), func(t *testing.T) {
			g := newGateway(t, true, atOnce)
			g.streams.MaxMessages = 0
			g.begin(-time.Millisecond, instruments, btcBook, ethBook)
			g.event(0, "heartbeat", "")
			g.trade(time.Millisecond, "BTC-USD", 6500000, 10, "buy")
			g.event(time.Second, "heartbeat", "")
			streams := []*klineStream{}
			next := map[string]int64{} // when the present bar begins
			for _, k := range g.streams.of(g.streams.State.Symbols()[0]).klines {
				if k.interval >= tt.from && k.interval <= tt.to {
					streams = append(streams, k)
					next[k.Name()] = k.interval.Start(second+int64(time.Second), k.offset)
				}
			}
			var names []string
			for _, k := range streams {
				names = append(names, k.Name())
			}
			c := g.dial("/stream?streams=" + strings.Join(names, "/"))

			rng := rand.New(rand.NewPCG(1, 2))
			at, px, closed := time.Second, 6500000, map[string]int{}
			for range 300 {
				at += time.Duration(rng.Int64N(int64(tt.gap)))
				g.event(at, "heartbeat", "")
				now := second + int64(at)
				for _, m := range c.drain() {
					k := streams[slices.Index(names, m.Stream)]
					var got klineMessage
					if err := json.Unmarshal(m.Data, &got); err != nil {
						t.Fatal(err)
					}
					start := got.K.Start * int64(time.Millisecond)
					if start != next[m.Stream] || got.K.Closed != (k.interval.Next(start, k.offset) <= now) {
						t.Fatalf("%s at %d: got %s, want the bar of %d", m.Stream, now, m.Data, next[m.Stream])
					}
					if got.K.Closed {
						next[m.Stream] = k.interval.Next(start, k.offset)
						closed[m.Stream]++
					}
					var bars [][]json.RawMessage
					g.rest(fmt.Sprintf("klines?symbol=BTCUSDT&interval=%s&timeZone=%d&startTime=%d&limit=1", k.interval, k.offset/time.Hour, got.K.Start), &bars)
					if len(bars) != 1 {
						t.Fatalf("REST has %d bars", len(bars))
					}
					var fields struct{ K map[string]json.RawMessage }
					_ = json.Unmarshal(m.Data, &fields)
					for i, name := range []string{"t", "o", "h", "l", "c", "v", "T", "q", "n", "V", "Q", "B"} { // in the order of REST
						if string(fields.K[name]) != string(bars[0][i]) {
							t.Fatalf("%s: %s of %s is not that of REST, %s", m.Stream, name, m.Data, bars[0])
						}
					}
				}
				for range rng.IntN(3) {
					px += rng.IntN(2001) - 1000
					g.trade(at, "BTC-USD", px, 10*(1+rng.IntN(500)), []string{"buy", "sell"}[rng.IntN(2)])
				}
			}
			g.event(at+2*time.Second, "heartbeat", "") // in another window of 2 seconds
			c.drain()
			for _, k := range streams {
				if k.open != k.interval.Start(second+int64(at+2*time.Second), k.offset) || closed[k.Name()] == 0 {
					t.Errorf("%s closed %d bars, and the next one is that of %d", k.Name(), closed[k.Name()], k.open)
				}
			}
		})
	}
}

// After a long gap, the closing messages come in parts, so that they do not
// fill the queue of a connection.
func TestManyClosings(t *testing.T) {
	g := newGateway(t, true, nil)
	g.streams.MaxMessages = 0
	g.begin(-time.Millisecond, instruments, btcBook, ethBook)
	g.event(0, "heartbeat", "")
	g.trade(0, "BTC-USD", 6500000, 10, "buy")
	c := g.dial("/stream?streams=btcusdt@kline_1s")
	next := second / int64(time.Millisecond)
	for i, want := range []int{maxClosings, maxClosings, 7, 1, 1} { // of 45 bars, and one more for each second
		g.event(time.Duration(45+i)*time.Second, "heartbeat", "")
		messages := c.drain()
		if len(messages) != want {
			t.Fatalf("second %d: %d messages, want %d", i, len(messages), want)
		}
		for _, m := range messages {
			var got klineMessage
			if err := json.Unmarshal(m.Data, &got); err != nil || got.K.Start != next || !got.K.Closed {
				t.Fatalf("got %s, %v, want the bar of %d", m.Data, err, next)
			}
			next += 1000
		}
	}
}

// The end of an action can come after a new second has begun. Its trades are in
// the bar in which they were made, and nothing is sent before they are.
func TestActionAcrossSeconds(t *testing.T) {
	g := newGateway(t, true, nil)
	g.begin(-time.Millisecond, instruments, btcBook, ethBook)
	g.event(0, "heartbeat", "")
	g.trade(0, "ETH-USD", 350000, 10, "buy")
	c := g.dial("/stream?streams=btcusdt@kline_1s/ethusdt@kline_1s/btcusdt@miniTicker/!miniTicker@arr")
	g.event(999*time.Millisecond, "trade", `,"sym":"BTC-USD","px":6500000,"qty":10,"aggressor":"buy","tid":301,"aid":201`)
	g.event(1001*time.Millisecond, "trade", `,"sym":"BTC-USD","px":6500100,"qty":10,"aggressor":"buy","tid":302,"aid":202`)
	if got := c.drain(); len(got) != 1 || got[0].Stream != "ethusdt@kline_1s" {
		t.Fatalf("before the end of the action: %s", got)
	}
	g.event(1002*time.Millisecond, "level", `,"sym":"BTC-USD","u":501,"bids":[],"asks":[]`)
	got := c.drain()
	if len(got) != 3 || got[0].Stream != "btcusdt@kline_1s" || got[1].Stream != "btcusdt@miniTicker" || got[2].Stream != "!miniTicker@arr" {
		t.Fatalf("got %s", got)
	}
	for i, part := range []string{`"t":1798074011000,"T":1798074011999,"s":"BTCUSDT","i":"1s","f":301,"L":301,`, `"c":"65001.00000000"`, `"s":"ETHUSDT"`} {
		if !strings.Contains(string(got[i].Data), part) {
			t.Errorf("%s lacks %s", got[i].Data, part)
		}
	}
}

// The streams of all symbols list the symbols whose numbers have changed, with
// the same values as the stream of the symbol.
func TestArraysHaveChanges(t *testing.T) {
	g := serving(t, nil)
	g.streams.MaxMessages = 0
	var names []string
	for _, kind := range []string{"miniTicker", "ticker_1h", "ticker_4h", "ticker_1d"} {
		names = append(names, "!"+kind+"@arr", "btcusdt@"+kind, "ethusdt@"+kind)
	}
	c := g.dial("/stream?streams=" + strings.Join(names, "/"))
	step := func(at time.Duration, want ...string) {
		t.Helper()
		g.event(at, "heartbeat", "")
		single, got := map[string]string{}, []string{}
		for _, m := range c.drain() {
			if !strings.HasPrefix(m.Stream, "!") {
				single[m.Stream] = string(m.Data)
				continue
			}
			var items []json.RawMessage
			if err := json.Unmarshal(m.Data, &items); err != nil || len(items) == 0 {
				t.Fatalf("%s: %s, %v", m.Stream, m.Data, err)
			}
			for _, item := range items {
				var e struct {
					Symbol string `json:"s"`
				}
				_ = json.Unmarshal(item, &e)
				kind := strings.TrimSuffix(m.Stream[1:], "@arr")
				got = append(got, kind+" "+e.Symbol)
				if want := single[strings.ToLower(e.Symbol)+"@"+kind]; want != string(item) {
					t.Errorf("%s: %s, but the stream of the symbol has %s", m.Stream, item, want)
				}
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("after %s: got %q, want %q", at, got, want)
		}
	}
	btc := []string{"miniTicker BTCUSDT", "ticker_1h BTCUSDT", "ticker_4h BTCUSDT", "ticker_1d BTCUSDT"}
	step(time.Second)
	g.trade(1100*time.Millisecond, "BTC-USD", 6500000, 10, "buy")
	step(2*time.Second, btc...)
	step(3 * time.Second) // only the time has changed
	g.trade(3100*time.Millisecond, "ETH-USD", 350000, 10, "buy")
	g.trade(3200*time.Millisecond, "BTC-USD", 6500000, 10, "sell")
	step(4*time.Second,
		"miniTicker BTCUSDT", "miniTicker ETHUSDT", "ticker_1h BTCUSDT", "ticker_1h ETHUSDT",
		"ticker_4h BTCUSDT", "ticker_4h ETHUSDT", "ticker_1d BTCUSDT", "ticker_1d ETHUSDT")
	// The trades of 01:00 leave the window of one hour at 02:01.
	step(59 * time.Minute)
	step(61*time.Minute, "ticker_1h BTCUSDT", "ticker_1h ETHUSDT")
	step(62 * time.Minute)
	// The mini ticker moves by the second and the others by the minute.
	step(24*time.Hour, "ticker_4h BTCUSDT", "ticker_4h ETHUSDT")
	step(24*time.Hour+2*time.Second, "miniTicker BTCUSDT")
	step(24*time.Hour+5*time.Second, "miniTicker BTCUSDT", "miniTicker ETHUSDT")
	step(24*time.Hour+time.Minute, "ticker_1d BTCUSDT", "ticker_1d ETHUSDT")
}

// lateHistory is ClickHouse with the trades of recorded. It fails until it is
// up, and each of its bars has one trade.
type lateHistory struct {
	recorded
	up atomic.Bool
}

func (h *lateHistory) Trades(ctx context.Context, q stats.TradeQuery) ([]market.Trade, error) {
	if !h.up.Load() {
		return nil, errors.New("down")
	}
	return h.recorded.Trades(ctx, q)
}

func (h *lateHistory) Runs(ctx context.Context, q stats.RunQuery) (out []stats.Run, err error) {
	trades, err := h.Trades(ctx, stats.TradeQuery{Recorded: q.Recorded, From: q.From, To: q.To, Limit: len(h.trades)})
	if q.Stored {
		return nil, err
	}
	for _, t := range trades {
		start, value := t.Time-t.Time%int64(q.Step), stats.Sum{Lo: uint64(t.Px * t.Qty)}
		out = append(out, stats.Run{Prev: t.Prev, End: start + int64(q.Step), Bar: stats.Bar{
			T: start, First: t.ID, Last: t.ID, Open: t.Px, High: t.Px, Low: t.Px, Close: t.Px,
			Volume: t.Qty, BuyVolume: t.Qty, Quote: value, BuyQuote: value, Count: 1,
		}})
	}
	return out, err
}

// While older trades are being restored, the streams are silent. After that, a
// kline stream first sends the closing message of each bar that has ended
// meanwhile, but not those that nobody can complete.
func TestStreamsDuringRestore(t *testing.T) {
	old := market.Trade{ID: 300, AggID: 200, Px: 6499000, Qty: 10, Time: second - 6*int64(time.Second)}
	own := market.Trade{ID: 301, AggID: 201, Px: 6500000, Qty: 20, Prev: 300, Time: second + int64(time.Second)/2}
	first := `"t":1798074000000,"T":1798074059999,"s":"BTCUSDT","i":"1m","f":300,"L":301,"o":"64990.00000000","c":"65000.00000000",`
	flat := `"f":-1,"L":-1,"o":"65000.00000000","c":"65000.00000000","h":"65000.00000000","l":"65000.00000000","v":"0.00000000","n":0,`
	later := `"t":1798074060000,"T":1798074119999,"s":"BTCUSDT","i":"1m",` + flat + `"x":true`
	present := `"t":1798074120000,"T":1798074179999,"s":"BTCUSDT","i":"1m",` + flat + `"x":false`
	for _, tt := range []struct {
		name     string
		trades   []market.Trade
		closings []string
		tickers  bool
	}{
		{"complete", []market.Trade{old, own}, []string{first, later}, true},
		{"gap", []market.Trade{own}, []string{later}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			g, h := newGateway(t, true, nil), &lateHistory{recorded: recorded{trades: tt.trades}}
			g.streams.Stats, g.streams.State = stats.New(g.streams, market.Config{Source: market.SourceAny, Kafka: true}, h)
			only, _, _ := strings.Cut(instruments, `,{"sym":"ETH`)
			g.begin(-time.Millisecond, only+"]", btcBook)
			g.event(0, "heartbeat", "")
			c := g.dial("/stream?streams=btcusdt@kline_1m/btcusdt@miniTicker/btcusdt@avgPrice/!miniTicker@arr")
			g.prev["BTC-USD"] = 300
			g.event(500*time.Millisecond, "trade", `,"sym":"BTC-USD","px":6500000,"qty":20,"aggressor":"buy","tid":301,"aid":201`)
			g.event(500*time.Millisecond, "level", `,"sym":"BTC-USD","u":501,"bids":[],"asks":[]`)
			go g.streams.Stats.Run(t.Context())
			for _, s := range []int{1, 20, 49, 60, 109} { // 109 is 01:02:00
				g.event(time.Duration(s)*time.Second, "heartbeat", "")
			}
			for _, m := range c.drain() {
				t.Errorf("sent during the restore: %s %s", m.Stream, m.Data)
			}
			h.up.Store(true)
			for deadline := time.Now().Add(10 * time.Second); g.streams.Stats.Err() != nil; time.Sleep(10 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("the restore does not end")
				}
			}
			g.event(111*time.Second, "heartbeat", "")
			g.event(113*time.Second, "heartbeat", "")
			var klines, others []string
			for _, m := range c.drain() {
				if m.Stream == "btcusdt@kline_1m" {
					klines = append(klines, string(m.Data))
				} else {
					others = append(others, m.Stream)
				}
			}
			want := append(slices.Clone(tt.closings), present)
			if len(klines) != len(want) {
				t.Fatalf("got %d klines, want %d: %s", len(klines), len(want), klines)
			}
			for i := range want {
				if !strings.Contains(klines[i], want[i]) {
					t.Errorf("message %d\n got %s\nwant %s", i, klines[i], want[i])
				}
			}
			wantOthers := []string(nil)
			if tt.tickers {
				wantOthers = []string{"btcusdt@miniTicker", "btcusdt@avgPrice", "!miniTicker@arr", "btcusdt@miniTicker", "btcusdt@avgPrice"}
			}
			if !slices.Equal(others, wantOthers) {
				t.Errorf("got %q, want %q", others, wantOthers)
			}
		})
	}
}

// Every ticker and the average price have the values that REST answers with at
// the same moment.
func TestTickersEqualREST(t *testing.T) {
	g := newGateway(t, true, atOnce)
	g.streams.MaxMessages = 0
	g.begin(-time.Millisecond, instruments, btcBook, ethBook)
	g.event(0, "heartbeat", "")
	mini := map[string]string{"c": "lastPrice", "o": "openPrice", "h": "highPrice", "l": "lowPrice", "v": "volume", "q": "quoteVolume"}
	window := map[string]string{
		"p": "priceChange", "P": "priceChangePercent", "w": "weightedAvgPrice",
		"O": "openTime", "C": "closeTime", "F": "firstId", "L": "lastId", "n": "count",
	}
	maps.Copy(window, mini)
	day := map[string]string{"x": "prevClosePrice", "Q": "lastQty", "b": "bidPrice", "B": "bidQty", "a": "askPrice", "A": "askQty"}
	maps.Copy(day, window)
	streams := map[string]struct {
		path   string
		fields map[string]string // name in the stream and name in REST
	}{
		"btcusdt@miniTicker": {"ticker/24hr?type=MINI&symbol=BTCUSDT", mini},
		"btcusdt@ticker":     {"ticker/24hr?symbol=BTCUSDT", day},
		"btcusdt@ticker_1h":  {"ticker?windowSize=1h&symbol=BTCUSDT", window},
		"btcusdt@ticker_4h":  {"ticker?windowSize=4h&symbol=BTCUSDT", window},
		"btcusdt@ticker_1d":  {"ticker?windowSize=1d&symbol=BTCUSDT", window},
		"btcusdt@avgPrice":   {"avgPrice?symbol=BTCUSDT", map[string]string{"w": "price", "T": "closeTime"}},
	}
	c := g.dial("/stream?streams=" + strings.Join(slices.Collect(maps.Keys(streams)), "/"))
	rng := rand.New(rand.NewPCG(3, 4))
	at, px := time.Duration(0), 6500000
	g.trade(at, "BTC-USD", px, 10, "buy")
	for range 300 {
		at += time.Second + time.Duration(rng.Int64N(int64([]time.Duration{time.Second, time.Minute, time.Hour, 9 * time.Hour}[rng.IntN(4)])))
		g.event(at, "heartbeat", "")
		messages := c.drain()
		if len(messages) != len(streams) {
			t.Fatalf("got %d messages, want %d", len(messages), len(streams))
		}
		for _, m := range messages {
			var got, want map[string]json.RawMessage
			g.rest(streams[m.Stream].path, &want)
			if err := json.Unmarshal(m.Data, &got); err != nil {
				t.Fatal(err)
			}
			for field, name := range streams[m.Stream].fields {
				if want[name] == nil || string(got[field]) != string(want[name]) {
					t.Fatalf("%s at %s: %s is %s, and REST has %s", m.Stream, at, field, got[field], want[name])
				}
			}
		}
		for range rng.IntN(4) {
			px += rng.IntN(2001) - 1000
			g.trade(at, "BTC-USD", px, 10*(1+rng.IntN(500)), []string{"buy", "sell"}[rng.IntN(2)])
		}
	}
}

// Without trades in the window, all numbers are 0 and the IDs are -1.
func TestEmptyWindow(t *testing.T) {
	g := serving(t, nil)
	c := g.dial("/ws/btcusdt@ticker_1h")
	g.trade(0, "BTC-USD", 6500000, 10, "buy")
	g.event(2*time.Hour, "heartbeat", "")
	const zero = `"0.00000000"`
	c.want(`{"e":"1hTicker","E":1798081211000,"s":"BTCUSDT","p":` + zero + `,"P":"0.000","o":` + zero + `,"h":` + zero + `,"l":` + zero + `,"c":` + zero + `,"w":` + zero +
		`,"v":` + zero + `,"q":` + zero + `,"O":1798077600000,"C":1798081211000,"F":-1,"L":-1,"n":0}`)
}

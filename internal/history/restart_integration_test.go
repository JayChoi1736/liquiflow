package history_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/bridge"
	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/feed/feedtest"
	"github.com/JayChoi1736/liquiflow/internal/history"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/stats"
)

const engineSource = "k5f0c91d27ab3e84"

// engine is one engine process that acts only when the test says so.
type engine struct {
	*feedtest.Engine
	rng    *rand.Rand
	lines  chan string
	trades []market.Trade
}

func startEngine(t *testing.T) (e *engine, addr string) {
	e = &engine{Engine: feedtest.New(1, 1_798_000_000_000_000, "BTC-USD"), rng: rand.New(rand.NewPCG(1, 2)), lines: make(chan string, 1024)}
	e.Source, e.Unused = engineSource, true
	dir, err := os.MkdirTemp("", "lf") // short enough for a socket path
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("unix", filepath.Join(dir, "s"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close(); os.RemoveAll(dir) })
	go func() {
		c, err := l.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		for line := range e.lines {
			if _, err := io.WriteString(c, line+"\n"); err != nil {
				return
			}
		}
	}()
	for _, line := range e.Snapshot() {
		e.lines <- line
	}
	return e, "unix:" + l.Addr().String()
}

// act executes n actions with gaps of up to two days, and one a second later.
func (e *engine) act(t *testing.T, n int) {
	for i := range n + 1 {
		gap := e.rng.Int64N(int64(time.Second))
		switch p := e.rng.IntN(1000); {
		case i == n:
			gap = int64(time.Second)
		case p < 2:
			gap = e.rng.Int64N(int64(48 * time.Hour))
		case p < 50:
			gap = e.rng.Int64N(int64(time.Hour))
		}
		e.Now += gap
		for _, line := range e.Step() {
			e.lines <- line
			ev, err := feed.Parse([]byte(line))
			if err != nil {
				t.Fatal(err)
			}
			if ev.Type != feed.TypeTrade {
				continue
			}
			var px int64
			if _, err := fmt.Sscanf(line[strings.Index(line, `"px":`):], `"px":%d`, &px); err != nil {
				t.Fatal(err)
			}
			prev := int64(0)
			if len(e.trades) > 0 {
				prev = e.trades[len(e.trades)-1].ID
			}
			e.trades = append(e.trades, market.Trade{ID: ev.TradeID, AggID: ev.AggID, Px: px, Qty: 10, Prev: prev, Time: ev.Time})
		}
	}
}

// gateway is what cmd/liquiflow starts for the spot API.
type gateway struct {
	*stats.Stats
	state *market.State
	sym   *market.Symbol
	stop  func()
}

func startGateway(t *testing.T, kafka string, h stats.History) *gateway {
	g := &gateway{}
	g.Stats, g.state = stats.New(nil, market.Config{Source: engineSource, Kafka: true}, h)
	log := market.NewLog(g.state, []kgo.Opt{kgo.SeedBrokers(kafka)}, kafkalog.DefaultTopic, kafkalog.DefaultCheckpointTopic)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { g.Run(ctx); done <- struct{}{} }()
	go func() { _ = log.Run(ctx); done <- struct{}{} }()
	g.stop = func() { cancel(); <-done; <-done }
	return g
}

// follows waits until g has the newest trade and its values from before it.
func (g *gateway) follows(t *testing.T, e *engine) {
	t.Helper()
	newest := e.trades[len(e.trades)-1].ID
	waitFor(t, "the gateway has every trade", func() error {
		if err := g.state.Sync(t.Context()); err != nil {
			return err
		}
		g.sym = g.state.Symbols()[0]
		var month, today error
		var day stats.Ticker
		err := errors.Join(g.View(g.sym, func(v *stats.View) {
			day, today = v.Day()
			_, _, month = v.Kline(stats.Interval1M, 0, v.Time())
		}), today, month)
		if err == nil && day.Last != newest {
			err = fmt.Errorf("the newest trade is %d, want %d", day.Last, newest)
		}
		return err
	})
}

func waitFor(t *testing.T, what string, try func() error) {
	t.Helper()
	for deadline := time.Now().Add(3 * time.Minute); ; time.Sleep(200 * time.Millisecond) {
		err := try()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("waiting until %s: %v", what, err)
		}
	}
}

// answers returns everything that g says, by question.
func (g *gateway) answers(t *testing.T, e *engine, seed uint64) (names []string, out map[string]string) {
	out = map[string]string{}
	add := func(name string, v any, err error) {
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		names, out[name] = append(names, name), fmt.Sprintf("%+v", v)
	}
	zones := []time.Duration{0, 8 * time.Hour, 345 * time.Minute, -12 * time.Hour}
	if err := g.View(g.sym, func(v *stats.View) {
		day, err := v.Day()
		add("24 hours", day, err)
		avg, err := v.AvgPrice(g.sym)
		add("average", avg, err)
		for _, size := range []time.Duration{time.Minute, time.Hour, 4 * time.Hour, 24 * time.Hour, 168 * time.Hour} {
			w, err := v.Window(size)
			add(fmt.Sprint("window ", size), w, err)
		}
		for _, zone := range zones {
			d, err := v.TradingDay(zone)
			add(fmt.Sprint("trading day ", zone), d, err)
			for _, i := range stats.Intervals() {
				k, _, err := v.Kline(i, zone, v.Time())
				add(fmt.Sprint("kline ", i, zone), k, err)
			}
		}
	}); err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewPCG(seed, 3))
	first, last := e.trades[0].Time, e.trades[len(e.trades)-1].Time
	at := func() int64 { return first - int64(time.Hour) + rng.Int64N(last-first+int64(2*time.Hour)) }
	aggs := market.Aggregate(e.trades)
	for n := range 120 {
		r := market.Range{Limit: 1 + rng.IntN(1000), FromID: -1, Start: -1, End: -1}
		if n%4 == 1 || n%4 == 3 {
			r.Start = at()
		}
		if n%4 >= 2 {
			r.End = max(at(), r.Start)
		}
		k := stats.KlineRange{Interval: stats.Interval(n % 16), Offset: zones[rng.IntN(len(zones))], Start: r.Start, End: r.End, Limit: r.Limit}
		ks, err := g.Klines(t.Context(), g.sym, k)
		add(fmt.Sprintf("klines %+v", k), ks, err)
		checkKlines(t, e.trades, k, ks)

		byID := r
		if n%4 == 0 {
			byID.FromID = e.trades[rng.IntN(len(e.trades))].ID
		}
		trades, err := g.Trades(t.Context(), g.sym, byID)
		add(fmt.Sprintf("trades %+v", byID), trades, err)
		if want := pick(e.trades, byID, func(tr market.Trade) (int64, int64) { return tr.ID, tr.Time }); fmt.Sprint(trades) != fmt.Sprint(want) {
			t.Fatalf("trades %+v\n got %.600v\nwant %.600v", byID, trades, want)
		}
		if n%4 == 0 {
			byID.FromID = aggs[rng.IntN(len(aggs))].ID
		}
		found, err := g.AggTrades(t.Context(), g.sym, byID)
		add(fmt.Sprintf("aggregates %+v", byID), found, err)
		if want := pick(aggs, byID, func(a market.AggTrade) (int64, int64) { return a.ID, a.Time }); fmt.Sprint(found) != fmt.Sprint(want) {
			t.Fatalf("aggregates %+v\n got %.600v\nwant %.600v", byID, found, want)
		}
	}
	return names, out
}

func pick[T any](items []T, r market.Range, key func(T) (id, time int64)) []T {
	out := slices.DeleteFunc(slices.Clone(items), func(v T) bool {
		id, time := key(v)
		return id < r.FromID || time < r.Start || r.End >= 0 && time > r.End
	})
	if r.FromID < 0 && r.Start < 0 {
		return out[max(0, len(out)-r.Limit):]
	}
	return out[:min(len(out), r.Limit)]
}

// checkKlines adds up all trades again and compares the bars of ks, which must
// follow each other.
func checkKlines(t *testing.T, trades []market.Trade, r stats.KlineRange, ks []stats.Kline) {
	t.Helper()
	i := 0
	for n, k := range ks {
		if n > 0 && k.T != ks[n-1].CloseTime+1 || k.CloseTime != r.Interval.Next(k.T, r.Offset)-1 {
			t.Fatalf("klines %+v: bar %d is %+v after %+v", r, n, k, ks[max(n-1, 0)])
		}
		for trades[i].Time < k.T && i+1 < len(trades) {
			i++
		}
		var b stats.Bar
		for ; i < len(trades) && trades[i].Time <= k.CloseTime; i++ {
			tr := trades[i]
			if b.Count == 0 {
				b = stats.Bar{First: tr.ID, Open: tr.Px, High: tr.Px, Low: tr.Px}
			}
			b.Last, b.Close, b.High, b.Low = tr.ID, tr.Px, max(b.High, tr.Px), min(b.Low, tr.Px)
			b.Count, b.Volume, b.Quote.Lo = b.Count+1, b.Volume+tr.Qty, b.Quote.Lo+uint64(tr.Px*tr.Qty)
		}
		i = min(i, len(trades)-1)
		if b.Count == 0 {
			b.First, b.Last, b.Open, b.High, b.Low, b.Close = -1, -1, k.Close, k.Close, k.Close, k.Close
		}
		b.T, b.BuyVolume, b.BuyQuote = k.T, b.Volume, b.Quote // every taker of feedtest buys
		if k.Bar != b {
			t.Fatalf("klines %+v: bar %d\n got %+v\nwant %+v", r, n, k.Bar, b)
		}
	}
}

// A gateway that restarts in the middle gives the same answers as one that has
// always run. An engine, the real bridge, Kafka and ClickHouse take part, and
// ClickHouse gets some trades twice. scripts/history_test.sh starts the
// servers.
func TestIntegrationRestart(t *testing.T) {
	kafka, url := os.Getenv("LIQUIFLOW_TEST_KAFKA"), os.Getenv("LIQUIFLOW_TEST_CLICKHOUSE")
	if kafka == "" || url == "" {
		t.Skip("LIQUIFLOW_TEST_KAFKA or LIQUIFLOW_TEST_CLICKHOUSE not set")
	}
	ch := &history.ClickHouse{URL: url, User: os.Getenv("LIQUIFLOW_TEST_CLICKHOUSE_USER"), Password: os.Getenv("LIQUIFLOW_TEST_CLICKHOUSE_PASSWORD")}
	h := history.Spot{ClickHouse: ch}
	exec := func(sql string) string {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPost, url+"/", strings.NewReader(sql))
		req.Header.Set("X-ClickHouse-User", ch.User)
		req.Header.Set("X-ClickHouse-Key", ch.Password)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%.60s: %s: %s", sql, resp.Status, body)
		}
		return strings.TrimSpace(string(body))
	}

	e, addr := startEngine(t)
	ctx, stop := context.WithCancel(t.Context())
	bridged := make(chan struct{})
	go func() {
		defer close(bridged)
		r := bridge.Runner{
			Bridge: &bridge.Bridge{}, Kafka: []kgo.Opt{kgo.SeedBrokers(kafka)}, Topic: kafkalog.DefaultTopic,
			CheckpointTopic: kafkalog.DefaultCheckpointTopic, Engine: feed.Remote{Addr: addr}, CheckpointInterval: time.Second,
		}
		_ = r.Run(ctx)
	}()
	defer func() { stop(); <-bridged }()

	always, restarted := startGateway(t, kafka, h), startGateway(t, kafka, h)
	defer func() { always.stop(); restarted.stop() }()
	e.act(t, 10_000)
	always.follows(t, e)
	restarted.follows(t, e)
	restarted.stop()
	t.Logf("%d trades in %s", len(e.trades), time.Duration(e.Now-e.trades[0].Time))

	recorded := func() {
		t.Helper()
		newest := fmt.Sprint(e.trades[len(e.trades)-1].ID)
		waitFor(t, "ClickHouse has every trade", func() error {
			if got := exec("SELECT max(tid) FROM md.trades"); got != newest {
				return fmt.Errorf("it has %s, want %s", got, newest)
			}
			return nil
		})
	}
	recorded()
	exec("INSERT INTO md.trades SELECT * FROM md.trades WHERE tid % 7 = 0")
	exec("SYSTEM REFRESH VIEW md.klines_1m_mv")
	exec("SYSTEM WAIT VIEW md.klines_1m_mv")
	t.Logf("%s rows for %s trades, %s bars", exec("SELECT count() FROM md.trades WHERE tid > 0"), exec("SELECT uniqExact(tid) FROM md.trades WHERE tid > 0"),
		exec("SELECT count() FROM md.klines_1m FINAL"))

	e.act(t, 2000) // while the gateway is away
	recorded()
	restarted = startGateway(t, kafka, h)
	waitFor(t, "the gateway serves", func() error {
		e.act(t, 1) // it waits for the first complete second of the feed
		return restarted.state.Err()
	})
	e.act(t, 2000)
	always.follows(t, e)
	restarted.follows(t, e)
	recorded()

	if len(e.trades) < market.MaxTrades+1000 {
		t.Fatalf("%d trades fit in memory", len(e.trades))
	}
	names, want := always.answers(t, e, 1)
	_, got := restarted.answers(t, e, 1)
	for _, name := range names {
		if got[name] != want[name] {
			t.Errorf("%s\nrestarted  %.900s\nalways on  %.900s", name, got[name], want[name])
		}
	}
	t.Logf("%d answers are equal, after %d trades in %s", len(names), len(e.trades), time.Duration(e.Now-e.trades[0].Time))
	restarted.agreesWithV1(t, ch, e)
}

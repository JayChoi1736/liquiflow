package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed/feedtest"
)

func TestReferenceLoad(t *testing.T) {
	var out bytes.Buffer
	if err := run(nil, &out); err != nil {
		t.Errorf("%v\n%s", err, &out)
	}
	for _, want := range []string{
		"Calculation for 10000 clients", "Nobody has run this many clients",
		"\nPASS: by calculation, the reference load meets every target\n",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("no %q in\n%s", want, &out)
		}
	}
}

func TestMissedTargets(t *testing.T) {
	for args, want := range map[string]string{
		"-clients 12000": "FAIL: the reference load misses clients, memory (GiB)",
		"-cores 2":       "FAIL: the reference load misses fan-out delay (ms), cores\n",
		"-safety 50":     "FAIL: the reference load misses fan-out delay (ms), cores\n",
	} {
		var out bytes.Buffer
		if err := run(strings.Fields(args), &out); !errors.Is(err, errTargets) {
			t.Errorf("%s: error %v", args, err)
		}
		if !strings.Contains(out.String(), want) {
			t.Errorf("%s: no %q in\n%s", args, want, &out)
		}
	}
}

func TestArguments(t *testing.T) {
	empty := filepath.Join(t.TempDir(), "empty.json")
	if err := os.WriteFile(empty, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, args := range []string{"-clients 0", "-cores 0", "-safety 0", "-safety NaN", "-events x", "-benchmarks x", "x", "-inputs /none", "-inputs " + empty} {
		if err := run(strings.Fields(args), &bytes.Buffer{}); err == nil || errors.Is(err, errTargets) {
			t.Errorf("%s: error %v", args, err)
		}
	}
}

func TestIncompleteInputs(t *testing.T) {
	type object = map[string]any
	calculate := func(change func(in, load object)) (string, error) {
		in := object{}
		if err := json.Unmarshal(measured, &in); err != nil {
			t.Fatal(err)
		}
		change(in, in["loads"].([]any)[0].(object))
		data, err := json.Marshal(in)
		if err != nil {
			t.Fatal(err)
		}
		file := filepath.Join(t.TempDir(), "inputs.json")
		if err := os.WriteFile(file, data, 0o600); err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		err = run([]string{"-cores", "8", "-inputs", file}, &out)
		return out.String(), err
	}
	refused := func(want string, change func(in, load object)) {
		t.Helper()
		out, err := calculate(change)
		if err == nil || errors.Is(err, errTargets) || !strings.Contains(err.Error(), want) || out != "" {
			t.Errorf("no error with %q, but %v and the output\n%s", want, err, out)
		}
	}

	if out, err := calculate(func(_, _ object) {}); !errors.Is(err, errTargets) {
		t.Errorf("complete inputs: error %v\n%s", err, out)
	}
	refused("nanoseconds.write_1.fastest, nanoseconds.write_1.median, nanoseconds.write_3.fastest, nanoseconds.write_3.median, nanoseconds.write_11.fastest, nanoseconds.write_11.median",
		func(in, _ object) {
			for _, key := range []string{"write_1", "write_3", "write_11"} {
				delete(in["nanoseconds"].(object), key)
			}
		})

	complete := object{}
	if err := json.Unmarshal(measured, &complete); err != nil {
		t.Fatal(err)
	}
	for _, group := range []string{"nanoseconds", "bytes"} {
		for key := range complete[group].(object) {
			refused(group+"."+key, func(in, _ object) { delete(in[group].(object), key) })
		}
		refused(group+".", func(in, _ object) { delete(in, group) })
	}
	refused("delivery_allocs", func(in, _ object) { delete(in, "delivery_allocs") })
	for key, value := range complete["loads"].([]any)[0].(object) {
		if _, number := value.(float64); number {
			refused("loads[0]."+key, func(_, load object) { delete(load, key) })
		}
	}
	for _, value := range []any{nil, 0, -6320} {
		refused("nanoseconds.write_3.fastest", func(in, _ object) {
			in["nanoseconds"].(object)["write_3"].(object)["fastest"] = value
		})
	}

	refused("ready_ms", func(_, load object) { delete(load, "ready_ms") })
	for _, end := range []string{"", " NaN", " 5", " 1001"} {
		refused("ready_ms", func(_, load object) {
			ready := load["ready_ms"].(string)
			if end == "" {
				ready = ready[:len(ready)/2]
			}
			load["ready_ms"] = ready + end
		})
	}
	refused("share", func(_, load object) { load["share"] = 2 })
	refused(`"reference"`, func(in, _ object) { in["loads"] = in["loads"].([]any)[1:] })
	refused(`"reference"`, func(in, _ object) { delete(in, "loads") })
}

// example has round numbers, so that the results can be checked by hand.
func example() (*Inputs, Host, Load) {
	in := &Inputs{}
	t := &in.Times
	t.Push, t.Wake = Cost{10, 20}, Cost{100, 200}
	t.Write1, t.Write3, t.Write11 = Cost{4000, 8000}, Cost{6000, 12000}, Cost{14000, 28000}
	t.Pong, t.Action, t.SlowestAction = Cost{10_000, 20_000}, Cost{100_000, 200_000}, Cost{1e6, 2e6}
	t.Collect = Cost{1e9, 2e9}
	b := &in.Bytes
	b.CollectHeap, b.ActionGarbage, b.Delivery = 1402<<20, 10_000, 5
	b.Market, b.AllStreams = 60<<20, 1e6
	l := Load{
		Actions: 500, Messages: 80, Writes: 40, BusiestMessages: 200, BusiestWrites: 50, BusiestWire: 25_000,
		Share: 1, Ready: spans{0, 0, 0.004, 0.030, 0.500},
	}
	return in, Host{Clients: 10_000, Cores: 12, Safety: 2}, l
}

func near(t *testing.T, what string, got, want float64) {
	t.Helper()
	if !(math.Abs(got-want) <= 1e-3*math.Abs(want)) {
		t.Errorf("%s: %g, want %g", what, got, want)
	}
}

func TestFormulas(t *testing.T) {
	in, h, l := example()
	r := in.calculate(h, l)
	// 40 writes of 2 frames, at 2 x 5 µs each.
	near(t, "cores for writes", r.CPU.Writes, 10_000*40*10e-6)
	// 50 writes of 4 frames, at 2 x 7 µs each.
	near(t, "cores for writes in the busiest second", r.Busiest.Writes, 10_000*50*14e-6)
	near(t, "cores for the feed", r.CPU.Feed, 500*200e-6)
	near(t, "cores for pings", r.CPU.Pings, 10_000.0/20*20e-6)

	// The worst case are the 3 messages within 4 ms: 2 ms for the slowest action
	// and 7 more actions at 2 x 100 µs, because the log delays some by 10 ms.
	// For each client, 3 frames at 2 x 10 ns, and 2 wakes for 2 x 90 ns more.
	feed := 2e-3 + 7*200e-6 + 10_000*(3*20e-9+2*180e-9)
	near(t, "time in the feed", r.Delay.Feed, feed)
	if r.Delay.Messages != 3 {
		t.Errorf("worst case with %d messages", r.Delay.Messages)
	}
	// In 20 ms, the feed queues what has become ready in 20 + 7.6 + 10 ms: 4
	// messages. The writers have 12 x 0.75 - 1 cores.
	near(t, "round", r.Delay.Round, 10_000*14e-6/8)
	near(t, "wait", r.Delay.Wait, 0.020)
	near(t, "delay", r.Delay.total(), feed+0.020+2*0.0175+0.050)

	const kib, mib = 1 << 10, 1 << 20
	near(t, "live memory", r.Memory.live(), 464*mib+10_000*96*kib)
	near(t, "memory", r.Memory.total(), 2304*mib+64*mib+10_000*(144+4)*kib)
	near(t, "frames of slow clients", in.slowFrames(), 5*1e6+41e6)
	near(t, "network", r.Network, 10_000*25_000*8)

	// 2 s of CPU time for 1,402 MiB, which is about the live memory.
	near(t, "collector marks", r.Collector.Marks, 2*r.Memory.live()/(1402*mib)/3)
	near(t, "garbage", (r.Memory.Runtime-r.Memory.live())/r.Collector.Every, 500*10_000+10_000*80*5)

	h.Medians = true
	near(t, "cores with medians", in.calculate(h, l).CPU.Writes, 2*r.CPU.Writes)
}

func TestLongRound(t *testing.T) {
	in, h, l := example()
	h.Safety = 5
	// A round takes longer than the flush interval. Then each write waits for
	// the round before it, and has the 4 messages of that time.
	d := in.delay(h, l)
	near(t, "round", d.Round, 10_000*35e-6/8)
	near(t, "wait", d.Wait, d.Round)
	h.Cores = 1
	if d := in.delay(h, l); !math.IsInf(d.total(), 1) {
		t.Errorf("a gateway without a core for the writers has the delay %g", d.total())
	}
}

func TestSlowFeed(t *testing.T) {
	in, h, l := example()
	l.Ready = nil
	for i := range 500 {
		l.Ready = append(l.Ready, float64(i)*0.0001) // 500 messages within 50 ms
	}
	// 2 ms, 29 more actions at 200 µs, 100 ms for the frames, and 8 wakes for
	// each client. 7 of them would end the work after 120.4 ms, so there is one
	// more flush interval. The last message arrives after 39.9 ms.
	d, n := in.feed(h, l)
	near(t, "time in the feed", d, 2e-3+29*200e-6+100e-3+8*1.8e-3-39.9e-3)
	if n != 500 {
		t.Errorf("worst case with %d messages", n)
	}
	// If each message goes to a third of the clients, the feed keeps up, and the
	// 101 messages of the first 10 ms are the worst case. Every client can still
	// be woken twice.
	l.Share = 1.0 / 3
	d, n = in.feed(h, l)
	near(t, "time in the feed for three groups", d, 2e-3+10*200e-6+10_000*(101*20e-9/3+2*180e-9))
	if n != 101 {
		t.Errorf("worst case with %d messages", n)
	}

	l.Share = 1
	for i := range 5000 {
		l.Ready = append(l.Ready, 0.05+float64(i)*0.0001)
	}
	if d, _ := in.feed(h, l); !math.IsInf(d, 1) {
		t.Errorf("the feed needs more than a second for each second, but the delay is %g", d)
	}
}

func TestLoad(t *testing.T) {
	ms := time.Millisecond
	rec := &recording{from: time.Second, to: 3 * time.Second, messages: []message{
		{900 * ms, "btcusdt@trade", 100}, // before the first full second
		{1000 * ms, "btcusdt@trade", 100},
		{1005 * ms, "btcusdt@trade", 200},
		{1005 * ms, "ethusdt@trade", 999},
		{1010 * ms, "btcusdt@depth", 1300},
		{1500 * ms, "btcusdt@trade", 100},
		{1500 * ms, "btcusdt@trade", 100},
		{2500 * ms, "btcusdt@trade", 100},
	}}
	l := rec.load(scenario{name: "x", actions: 500, streams: "btcusdt@*"}, 20*ms)
	// Writes: at 1000, at 1020 with two frames, at 1500, at 1520, at 2500.
	if l.Messages != 3 || l.Writes != 2.5 || l.Payload != 950 || l.Header != (2*4+4+4)/2 {
		t.Errorf("%+v", l)
	}
	// The write at 1020 has 1,508 bytes and needs two packets.
	if l.Packets != 3 || l.BusiestMessages != 5 || l.BusiestWrites != 4 || l.BusiestWire != 1800+5*4-2*3+5*66 {
		t.Errorf("%+v", l)
	}
	if want := (spans{0, 0, 0.01, 0.495, 0.5}); !slices.Equal(l.Ready, want) {
		t.Errorf("times of 1 to 5 messages %v, want %v", l.Ready, want)
	}
	// {"stream":"btcusdt@trade","data":...} has 34 bytes more.
	if c := rec.load(scenario{streams: "btcusdt@trade", combined: true}, 20*ms); c.Payload != (4*100+200+5*34)/2.0 {
		t.Errorf("%+v", c)
	}
	// Two more groups of clients have other streams. The feed serves all of them.
	if s := rec.load(scenario{streams: "btcusdt@trade", others: "ethusdt@trade"}, 20*ms); s.Messages != 2.5 || s.Ready[2] != 0.005 || s.Share != 1.0/3 {
		t.Errorf("%+v", s)
	}
}

func TestReadRun(t *testing.T) {
	const hello = `{"type":"hello","symbols":["BTC-USD"]}` + "\n"
	order := func(event string) string { return `{"type":"order","event":"` + event + `"}` + "\n" }
	const trade, depth, level = `{"type":"trade"}` + "\n", `{"type":"depth"}` + "\n", `{"type":"level"}` + "\n"
	r, err := readRun(strings.NewReader(hello +
		order("accept") + trade + order("cancel") + depth + level + // a market order that did not fill completely
		order("cancel") + depth + level +
		order("accept") + depth + // changes no level
		order("accept") + level))
	if err != nil {
		t.Fatal(err)
	}
	var sizes []int
	for _, events := range r.actions {
		sizes = append(sizes, len(events))
	}
	if got, _ := json.Marshal(sizes); string(got) != "[5,3,2,2]" {
		t.Errorf("actions with %s events", got)
	}
	for _, bad := range []string{"", hello, order("accept"), hello + trade, hello + "x", hello + order("accept") + `{"type":"heartbeat"}`, hello + hello} {
		if _, err := readRun(strings.NewReader(bad)); err == nil {
			t.Errorf("no error for %q", bad)
		}
	}
}

func TestReplay(t *testing.T) {
	engine := feedtest.New(1, 1_798_000_000_000_000, "BTC-USD", "ETH-USD", "SOL-USD")
	var out strings.Builder
	out.WriteString(engine.Start() + "\n")
	for range 700 {
		for _, line := range engine.Step() {
			if !strings.Contains(line, `"heartbeat"`) {
				out.WriteString(line + "\n")
			}
		}
	}
	engineRun, err := readRun(strings.NewReader(out.String()))
	if err != nil {
		t.Fatal(err)
	}
	const perSecond = 100
	rec, err := replay(engineRun, perSecond, 2*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if rec.from != time.Second || rec.to != time.Duration(len(engineRun.actions)/perSecond)*time.Second || len(rec.apply) != len(engineRun.actions) {
		t.Errorf("from %v to %v, %d times for %d actions", rec.from, rec.to, len(rec.apply), len(engineRun.actions))
	}
	if rec.market <= 0 || rec.garbage <= 0 || rec.all <= 0 {
		t.Errorf("market %g, garbage %g, all streams %g", rec.market, rec.garbage, rec.all)
	}

	// Each trade of the engine is one message of @trade, in JSON and in SBE.
	trades := map[string]int{}
	for _, events := range engineRun.actions {
		for _, line := range events {
			var ev struct{ Type, Sym string }
			if err := json.Unmarshal(line, &ev); err != nil {
				t.Fatal(err)
			}
			if ev.Type == "trade" {
				trades[strings.ToLower(strings.TrimSuffix(ev.Sym, "-USD"))+"usdt@trade"]++
			}
		}
	}
	got, total := map[string]int{}, map[string]int{}
	for _, m := range rec.messages {
		got[m.stream]++
		total[m.stream] += m.size
	}
	if len(trades) != 3 {
		t.Fatalf("trades: %v", trades)
	}
	for stream, n := range trades {
		if got[stream] != n || got[sbePrefix+stream] != n {
			t.Errorf("%s: %d messages in JSON and %d in SBE, want %d", stream, got[stream], got[sbePrefix+stream], n)
		}
		// 8 + 18 bytes, a group of one trade with 6 + 25, and the symbol with 1 + 7.
		if want := 65 * n; total[sbePrefix+stream] != want {
			t.Errorf("%s: %d bytes in SBE, want %d", stream, total[sbePrefix+stream], want)
		}
	}
	for _, stream := range strings.Fields(oneSymbol + " " + otherSymbols) {
		if got[stream] == 0 {
			t.Errorf("no message of %s", stream)
		}
	}
}

func TestReadBenchmarks(t *testing.T) {
	b, err := readBenchmarks(strings.NewReader(`goos: darwin
cpu: Some CPU
BenchmarkX/batch=1-10   	     100	  43539461 ns/op	         6.136 B/delivery
BenchmarkX/batch=1-10   	     100	  43539461 ns/op	         8 B/delivery
BenchmarkX/batch=1-10   	     100	  43539461 ns/op	         7 B/delivery
PASS
`))
	if err != nil {
		t.Fatal(err)
	}
	if got := median(b.runs["BenchmarkX/batch=1"]["B/delivery"]); got != 7 || b.cpu != "Some CPU" {
		t.Errorf("median %g, CPU %q", got, b.cpu)
	}
	if _, err := measure(engineRun{}, b); err == nil || !strings.Contains(err.Error(), "BenchmarkWake ns/receiver") {
		t.Errorf("missing benchmarks: %v", err)
	}
}

func TestActionTimes(t *testing.T) {
	run := func(times ...time.Duration) *recording { return &recording{apply: times} }
	// Something else interrupted the first action of the second run.
	average, slowest := actionTimes([]*recording{run(10, 30), run(900, 32), run(12, 34)})
	if want := (Cost{20, 22}); average != want {
		t.Errorf("average %v, want %v", average, want)
	}
	if want := (Cost{30, 32}); slowest != want {
		t.Errorf("slowest %v, want %v", slowest, want)
	}
}

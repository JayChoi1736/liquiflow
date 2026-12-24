package kafkalog_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/bridge"
	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/feed/feedtest"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
)

const idBase = 1_798_074_011_526_000

// reader follows the log like a gateway that needs the full book. It knows
// only the restored events and those after them.
type reader struct {
	books map[string]*feed.Book // nil until the book event of the symbol
	tids  map[string]int64      // newest trade
	ready bool
}

func newReader() *reader { return &reader{books: map[string]*feed.Book{}, tids: map[string]int64{}} }

func (r *reader) apply(ev feed.Event) error {
	switch ev.Type {
	case feed.TypeHello:
		r.books, r.ready = map[string]*feed.Book{}, true
		if h, err := feed.ParseHello(ev.Raw); err != nil {
			return err
		} else if !ev.Snapshot {
			for _, sym := range ev.Symbols {
				r.books[sym] = feed.NewBook(h.IDBase)
			}
		}
	case feed.TypeBook:
		b, err := feed.ParseBook(ev)
		if err != nil {
			return err
		}
		r.books[ev.Sym] = b
	case feed.TypeTrade:
		if ev.TradeID <= r.tids[ev.Sym] {
			return fmt.Errorf("trade %d of %s after %d", ev.TradeID, ev.Sym, r.tids[ev.Sym])
		}
		r.tids[ev.Sym] = ev.TradeID
	case feed.TypeLevel:
		if b := r.books[ev.Sym]; b == nil {
			return fmt.Errorf("level of %s without a book", ev.Sym)
		} else if err := b.Apply(ev); err != nil {
			return fmt.Errorf("%s at %d, level %d: %w", ev.Sym, b.U, ev.UpdateID, err)
		}
	}
	return nil
}

// levels compares only what clients see of a book; the trade IDs in it are
// those of the snapshot.
func levels(books map[string]*feed.Book) string {
	var out strings.Builder
	for _, sym := range slices.Sorted(maps.Keys(books)) {
		fmt.Fprintf(&out, "%s %d %s\n", sym, books[sym].U, books[sym].AppendLevels(nil))
	}
	return out.String()
}

// A gateway that restores a checkpoint from any point of the stream, also
// from the middle of an action, ends with the same full book as one that has
// read the log from its start, and both equal the engine's book.
func TestCheckpointRestoresTheFullBook(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	opts := []kgo.Opt{kgo.SeedBrokers(cluster.ListenAddrs()...)}
	prod, err := kgo.NewClient(append(opts, kgo.DefaultProduceTopic(kafkalog.DefaultTopic))...)
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := kafkalog.EnsureTopics(ctx, prod, kafkalog.DefaultTopic, kafkalog.DefaultCheckpointTopic); err != nil {
		t.Fatal(err)
	}

	rng := rand.New(rand.NewPCG(1, 1))
	b := &bridge.Bridge{Producer: prod}
	records := int64(0)
	var checkpoints []kafkalog.Checkpoint
	emit := func(lines ...string) {
		for _, line := range lines {
			b.Emit(parse(t, line))
			records++
			if rng.IntN(300) == 0 {
				if err := prod.Flush(ctx); err != nil {
					t.Fatal(err)
				}
				cp, ok := b.Checkpoint()
				if !ok || cp.Offset != records-1 {
					t.Fatalf("checkpoint %v at offset %d after %d records", ok, cp.Offset, records)
				}
				checkpoints = append(checkpoints, cp)
			}
		}
	}
	// The engine's own output from its start, a reconnect to the same engine,
	// and a new engine that a consumer joins later.
	first, second := feedtest.New(1, idBase, "BTC-USD", "ETH-USD"), feedtest.New(2, idBase+1e9, "BTC-USD", "ETH-USD")
	b.NewEpoch("")
	emit(first.Start())
	steps := func(e *feedtest.Engine, n int) {
		for range n {
			emit(e.Step()...)
		}
	}
	steps(first, 400)
	b.Disconnect()
	records++
	for range 50 {
		first.Step() // while no consumer is connected
	}
	b.NewEpoch("")
	emit(first.Snapshot()...)
	steps(first, 400)
	for range 50 {
		second.Step()
	}
	b.NewEpoch("") // without a marker, as after a bridge that was killed
	emit(second.Snapshot()...)
	steps(second, 400)
	if err := prod.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	read := func() *reader {
		t.Helper()
		var mu sync.Mutex
		r, failure := newReader(), error(nil)
		next := int64(0)
		done := make(chan struct{})
		apply := func(ev feed.Event) {
			if err := r.apply(ev); err != nil && failure == nil {
				failure = err
			}
		}
		src := &kafkalog.Source{
			Opts: opts, Topic: kafkalog.DefaultTopic, CheckpointTopic: kafkalog.DefaultCheckpointTopic,
			OnRestore: func(_ string, _ uint64, events []feed.Event) {
				mu.Lock()
				defer mu.Unlock()
				for _, ev := range events {
					apply(ev)
				}
			},
		}
		runCtx, stop := context.WithCancel(ctx)
		defer stop()
		lastTS := second.Now
		go func() {
			defer close(done)
			_ = src.Run(runCtx, func(ev feed.Event) {
				mu.Lock()
				defer mu.Unlock()
				apply(ev)
				next++
				if ev.Time == lastTS {
					stop()
				}
			})
		}()
		<-done
		if ctx.Err() != nil || failure != nil || !r.ready {
			t.Fatalf("after %d events: %v %v, ready %v", next, ctx.Err(), failure, r.ready)
		}
		return r
	}
	fromStart := read()
	if got, want := levels(fromStart.books), levels(second.Books); got != want {
		t.Fatalf("read from the start:\n%swant the engine's book:\n%s", got, want)
	}
	inAction, usable := 0, 0
	for _, cp := range checkpoints {
		if len(cp.Events) == 0 {
			continue // between two connections
		}
		usable++
		if last := cp.Events[len(cp.Events)-1]; strings.Contains(string(last), `"type":"trade"`) {
			inAction++
		}
		value, _ := json.Marshal(cp)
		if err := prod.ProduceSync(ctx, &kgo.Record{Topic: kafkalog.DefaultCheckpointTopic,
			Key: kafkalog.Key(kafkalog.DefaultTopic), Value: value}).FirstErr(); err != nil {
			t.Fatal(err)
		}
		restored := read()
		if got, want := levels(restored.books), levels(fromStart.books); got != want {
			t.Fatalf("from the checkpoint at %d of %d:\n%swant:\n%s", cp.Offset, records, got, want)
		}
		if !maps.Equal(restored.tids, fromStart.tids) {
			t.Fatalf("from the checkpoint at %d: newest trades %v, want %v", cp.Offset, restored.tids, fromStart.tids)
		}
	}
	if usable < 10 || inAction == 0 {
		t.Fatalf("%d checkpoints, %d in the middle of an action; the test needs more", usable, inAction)
	}
	t.Logf("%d records, %d checkpoints, %d of them inside an action", records, usable, inAction)
}

// logOf returns a log with everything that a State has to handle: engine
// restarts, reconnects, lost and late records, a refused hello and records
// that cannot be read (nil).
func logOf(seed uint64) (log []*feed.Event) {
	var engine *feedtest.Engine
	rng := rand.New(rand.NewPCG(seed, 7))
	epoch, source := 0, ""
	prev := map[string]int64{}
	add := func(line string) {
		ev, err := feed.Parse(bridge.Stamp([]byte(line), fmt.Sprintf("%016x", epoch)))
		if err != nil {
			panic(err)
		}
		ev.LogSource = source
		if ev.Type == feed.TypeHello {
			ev.LogPlace = feed.Place{Cluster: "c", Broker: 1}
		}
		if ev.Type == feed.TypeTrade {
			ev.Prev = prev[ev.Sym]
		}
		if rng.IntN(150) == 0 {
			return // its write failed
		}
		if ev.Type == feed.TypeTrade {
			prev[ev.Sym] = ev.TradeID
		}
		log = append(log, &ev)
		if rng.IntN(150) == 0 {
			late := ev
			late.Epoch = fmt.Sprintf("%016x", epoch-1)
			late.Raw = []byte(strings.Replace(string(ev.Raw), ev.Epoch, late.Epoch, 1))
			log = append(log, &late)
		}
		if rng.IntN(300) == 0 {
			log = append(log, nil)
		}
	}
	for i := range 12 {
		epoch += 2
		if engine == nil || rng.IntN(3) == 0 {
			engine = feedtest.New(seed*100+uint64(i), idBase+int64(i)*1e7, "A", "B", "C")
			if source == "" && i > 2 {
				source, engine.Source, engine.Unused = "k000000000000001", "k000000000000001", true
			}
			if rng.IntN(5) == 0 {
				engine.IDBase = 5 // too low: refused
			}
			add(engine.Start())
		} else {
			for _, line := range engine.Snapshot() {
				add(line)
			}
		}
		if engine.IDBase == 5 {
			engine = nil
			continue // nothing of a refused engine follows
		}
		for range rng.IntN(60) {
			for _, line := range engine.Step() {
				add(line)
			}
		}
		if rng.IntN(2) == 0 {
			add(fmt.Sprintf(`{"seq":0,"type":"%s","snapshot":true}`, feed.TypeDisconnect))
		}
	}
	return log
}

func apply(s *kafkalog.State, offset int, ev *feed.Event) {
	if ev == nil {
		s.Skip(int64(offset))
		return
	}
	s.Apply(*ev, int64(offset))
}

// A state that begins at a checkpoint equals the state of a reader that has
// seen every record, at every later record. Gateways rely on this, because
// they begin at different checkpoints of the same log.
func TestStateFromCheckpointEqualsStateFromStart(t *testing.T) {
	marshal := func(s *kafkalog.State) string {
		raw, err := json.Marshal(s.Checkpoint())
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	comparisons, waiting, withSource, withOpen := 0, 0, 0, 0
	for seed := range uint64(4) {
		log := logOf(seed)
		full := kafkalog.NewState()
		want := make([]string, len(log)) // "" while a hello is refused: the bridge writes no checkpoint then
		for i, ev := range log {
			apply(full, i, ev)
			if full.Refused() == nil {
				want[i] = marshal(full)
			}
		}
		for from := 0; from < len(log); from += 41 {
			if want[from] == "" {
				continue
			}
			var cp kafkalog.Checkpoint
			if err := json.Unmarshal([]byte(want[from]), &cp); err != nil {
				t.Fatal(err)
			}
			switch {
			case len(cp.Events) == 0:
				waiting++
			case strings.Contains(string(cp.Events[len(cp.Events)-1]), `"trade"`):
				withOpen++
			}
			if cp.Source != "" {
				withSource++
			}
			s, err := kafkalog.RestoreState(cp)
			if err != nil {
				t.Fatal(err)
			}
			if got := marshal(s); got != want[from] {
				t.Fatalf("seed %d: restored at %d:\n%s\nwant\n%s", seed, from, got, want[from])
			}
			for i := from + 1; i < len(log); i++ {
				apply(s, i, log[i])
				if want[i] != "" && (i%31 == 0 || i == from+1 || i == len(log)-1) {
					comparisons++
					if got := marshal(s); got != want[i] {
						t.Fatalf("seed %d: checkpoint at %d, record %d:\n%s\nwant\n%s", seed, from, i, got, want[i])
					}
				}
			}
		}
	}
	t.Logf("%d comparisons; checkpoints: %d waiting for a hello, %d with a source, %d inside an action", comparisons, waiting, withSource, withOpen)
	if waiting == 0 || withSource == 0 || withOpen == 0 {
		t.Fatal("the logs do not cover every kind of checkpoint")
	}
}

func hello(t *testing.T, e *feedtest.Engine) feed.Hello {
	t.Helper()
	h, err := feed.ParseHello([]byte(e.Snapshot()[0]))
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// The table "Rules for the bridge" of docs/spot-api-architecture.md.
func TestStateChecksHello(t *testing.T) {
	e := feedtest.New(1, idBase, "BTC-USD")
	e.Source, e.Unused = "k1", true
	s := kafkalog.NewState()
	offset := 0
	add := func(line string) {
		ev := parse(t, string(bridge.Stamp([]byte(line), "e1")))
		ev.LogSource = "k1"
		s.Apply(ev, int64(offset))
		offset++
	}
	add(e.Start())
	for range 100 {
		for _, line := range e.Step() {
			add(line)
		}
	}
	marks := s.Marks()
	if marks.Run != e.Run || marks.MaxID != e.LastID() || marks.MaxTime != e.Now {
		t.Fatalf("marks %+v, want run %s, max_id %d, max_ts %d", marks, e.Run, e.LastID(), e.Now)
	}
	same := hello(t, e)
	other := same
	other.Run, other.IDBase, other.LastID = "other", marks.MaxID+1, marks.MaxID+1
	with := func(h feed.Hello, change func(*feed.Hello)) feed.Hello {
		h.Instruments = slices.Clone(h.Instruments)
		change(&h)
		return h
	}
	for _, tc := range []struct {
		name string
		h    feed.Hello
		want string // part of the refusal, "" if accepted
	}{
		{"same run, last_id equal to max_id", same, ""},
		{"same run, last_id higher", with(same, func(h *feed.Hello) { h.LastID++ }), ""},
		{"same run, last_id lower", with(same, func(h *feed.Hello) { h.LastID-- }), "set back"},
		{"another run, id_base higher than max_id", other, ""},
		{"another run, id_base equal to max_id", with(other, func(h *feed.Hello) { h.IDBase-- }), "id_base"},
		{"another run, id_base lower", with(other, func(h *feed.Hello) { h.IDBase = 7 }), "id_base"},
		{"another run without IDs", with(other, func(h *feed.Hello) { h.IDBase, h.LastID = 0, 0 }), "id_base"},
		{"largest ID", with(other, func(h *feed.Hello) { h.IDBase, h.LastID = feed.MaxID, feed.MaxID }), ""},
		{"ID above 2^53 - 1", with(other, func(h *feed.Hello) { h.IDBase, h.LastID = feed.MaxID+1, feed.MaxID+1 }), "above"},
		{"last_id above 2^53 - 1", with(same, func(h *feed.Hello) { h.LastID = feed.MaxID + 1 }), "above"},
		{"ts equal to max_ts", with(other, func(h *feed.Hello) { h.Time = marks.MaxTime }), ""},
		{"same run, ts lower", with(same, func(h *feed.Hello) { h.Time = marks.MaxTime - 1 }), "max_ts"},
		{"another run, ts lower", with(other, func(h *feed.Hello) { h.Time = marks.MaxTime - 1 }), "max_ts"},
		{"other price decimals", with(other, func(h *feed.Hello) { h.Instruments[0].PxDec++ }), "BTC-USD"},
		{"other quantity decimals", with(other, func(h *feed.Hello) { h.Instruments[0].QtyDec++ }), "BTC-USD"},
		{"other base", with(other, func(h *feed.Hello) { h.Instruments[0].Base = "X" }), "BTC-USD"},
		{"other quote", with(other, func(h *feed.Hello) { h.Instruments[0].Quote = "X" }), "BTC-USD"},
		{"other price step", with(other, func(h *feed.Hello) { h.Instruments[0].PxStep = 5 }), ""},
		{"a new symbol", with(other, func(h *feed.Hello) { h.Instruments[0].Sym = "NEW-USD" }), ""},
		{"no run", feed.Hello{Time: marks.MaxTime}, "no IDs"},
	} {
		err := s.Check(tc.h)
		if (tc.want == "") != (err == nil) || err != nil && !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v, want %q", tc.name, err, tc.want)
		}
		if setBack := errors.Is(err, kafkalog.ErrSetBack); setBack != (tc.want == "set back") {
			t.Errorf("%s: ErrSetBack %v", tc.name, setBack)
		}
	}

	// A log without IDs accepts an engine without IDs, and without a source
	// the units may change.
	if err := kafkalog.NewState().Check(feed.Hello{}); err != nil {
		t.Errorf("no run and an empty log: %v", err)
	}
	// The beginning of the log is deleted, so it does not say whose IDs it has.
	unknown := kafkalog.NewState()
	unknown.Raise(kafkalog.Marks{MaxID: marks.MaxID})
	if err := unknown.Check(same); err != nil {
		t.Errorf("the run of the log is unknown and last_id is not lower: %v", err)
	}
	if err := unknown.Check(with(same, func(h *feed.Hello) { h.LastID-- })); err == nil {
		t.Error("the run of the log is unknown and last_id is lower, but the engine was accepted")
	}
	s.LoseSource()
	if err := s.Check(with(other, func(h *feed.Hello) { h.Instruments[0].PxDec++ })); err != nil {
		t.Errorf("other decimals without a source: %v", err)
	}
	cp := s.Checkpoint()
	if cp.Source != "" || len(cp.Events)+len(cp.LastTrade)+len(cp.Units) != 0 || cp.Marks != marks {
		t.Errorf("after the loss of the source only the marks stay: %+v", cp)
	}
}

// A source begins only with a hello that says it is unused.
func TestStateTakesOnlyAnUnusedSource(t *testing.T) {
	for _, unused := range []bool{true, false} {
		e := feedtest.New(1, idBase, "A")
		e.Source, e.Unused = "k1", unused
		ev := parse(t, string(bridge.Stamp([]byte(e.Start()), "e1")))
		ev.LogSource, ev.LogPlace = "k1", feed.Place{Cluster: "c", Broker: 3}
		s := kafkalog.NewState()
		s.Apply(ev, 0)
		source, place := s.Source()
		if unused && (source != "k1" || place != ev.LogPlace) || !unused && source != "" {
			t.Errorf("unused %v: source %q at %+v", unused, source, place)
		}
	}
}

// An earlier bridge can have recorded a run that the table refuses today, and
// one with an older epoch can write late. Their IDs and times are in the log,
// so they count, and the engine that is still running can go on.
func TestStateCountsEveryEventInTheLog(t *testing.T) {
	for name, tc := range map[string]struct {
		lines []string
		want  kafkalog.Marks
	}{
		"a hello that is refused": {[]string{
			`{"epoch":"e3","seq":1,"ts":300,"type":"hello","symbols":["A"],"run":"low","id_base":1500,"last_id":1500}`,
		}, kafkalog.Marks{Run: "high", MaxID: 2001, MaxTime: 201}},
		"events behind an id_base that is too low": {[]string{
			`{"epoch":"e3","seq":1,"ts":300,"type":"hello","symbols":["A"],"run":"low","id_base":1500,"last_id":1500}`,
			`{"epoch":"e3","seq":2,"ts":301,"type":"trade","sym":"A","tid":1501,"aid":1501}`,
			`{"epoch":"e3","seq":3,"ts":302,"type":"trade","sym":"A","tid":5000,"aid":5000}`,
		}, kafkalog.Marks{Run: "low", MaxID: 5000, MaxTime: 302}},
		"events behind a clock that was set back": {[]string{
			`{"epoch":"e3","seq":1,"ts":199,"type":"hello","symbols":["A"],"run":"next","id_base":3000,"last_id":3000}`,
			`{"epoch":"e3","seq":2,"ts":200,"type":"trade","sym":"A","tid":3001,"aid":3001}`,
		}, kafkalog.Marks{Run: "next", MaxID: 3001, MaxTime: 201}},
		"a late trade of an older epoch": {[]string{
			`{"epoch":"e1","seq":9,"ts":202,"type":"trade","sym":"A","tid":2009,"aid":2009}`,
		}, kafkalog.Marks{Run: "high", MaxID: 2009, MaxTime: 202}},
	} {
		s := kafkalog.NewState()
		for i, line := range append([]string{
			`{"epoch":"e2","seq":1,"ts":200,"type":"hello","symbols":["A"],"run":"high","id_base":2000,"last_id":2000}`,
			`{"epoch":"e2","seq":2,"ts":201,"type":"trade","sym":"A","tid":2001,"aid":2001}`,
		}, tc.lines...) {
			s.Apply(parse(t, line), int64(i))
		}
		if s.Marks() != tc.want {
			t.Errorf("%s: marks %+v, want %+v", name, s.Marks(), tc.want)
		}
		if err := s.Check(feed.Hello{Run: "new", IDBase: tc.want.MaxID, LastID: tc.want.MaxID, Time: 400}); err == nil {
			t.Errorf("%s: another run may use ID %d again", name, tc.want.MaxID)
		}
		if err := s.Check(feed.Hello{Run: tc.want.Run, IDBase: 1, LastID: tc.want.MaxID, Time: 400}); err != nil {
			t.Errorf("%s: the newest run is refused: %v", name, err)
		}
	}
}

// A hello without the source of the log ends it, also if the checkpoint that
// said so is lost. The decimals of that source do not bind the runs after it.
func TestStateEndsTheSourceWithAHelloOfAnother(t *testing.T) {
	line := `{"epoch":"e%d","seq":1,"ts":%d,"type":"hello","symbols":["A"],"run":"r%d","id_base":%d,"last_id":%d,"unused":%v,"instruments":[{"sym":"A","px_dec":%d}]}`
	for _, tc := range []struct {
		sources []string // of the hellos
		want    string
	}{
		{[]string{"k1", ""}, ""},
		{[]string{"k1", "k2"}, ""},
		{[]string{"k1", "", "k2"}, "k2"},
	} {
		s := kafkalog.NewState()
		for i, source := range tc.sources {
			n := i + 1
			ev := parse(t, fmt.Sprintf(line, n, n*100, n, n*1000, n*1000, source != "", n))
			ev.LogSource = source
			s.Apply(ev, int64(i))
			if err := s.Refused(); err != nil {
				t.Errorf("sources %q: hello %d is refused: %v", tc.sources, n, err)
			}
		}
		if got, _ := s.Source(); got != tc.want || s.Marks().MaxID != int64(len(tc.sources)*1000) {
			t.Errorf("sources %q: the log has the source %q and %+v, want %q", tc.sources, got, s.Marks(), tc.want)
		}
	}
}

// Kafka can store records of a source after the checkpoint that has ended it.
// Their IDs count, but the next run begins without a trade before it, as for a
// reader that has seen the whole log.
func TestTradesOfALostSourceAreNotLinked(t *testing.T) {
	e := feedtest.New(1, idBase, "A")
	e.Source, e.Unused = "k1", true
	hello := parse(t, string(bridge.Stamp([]byte(e.Start()), "e1")))
	trade := parse(t, fmt.Sprintf(`{"epoch":"e1","seq":2,"ts":%d,"type":"trade","sym":"A","tid":%d,"aid":%d}`, e.Now+1, idBase+7, idBase+7))
	next := parse(t, fmt.Sprintf(`{"epoch":"e2","seq":2,"ts":%d,"type":"hello","snapshot":true,"symbols":["A"],"run":"%s","id_base":%d,"last_id":%d}`,
		e.Now+2, e.Run, idBase, idBase+7))
	hello.LogSource, trade.LogSource = "k1", "k1"

	full, ended := kafkalog.NewState(), kafkalog.NewState()
	for _, s := range []*kafkalog.State{full, ended} {
		s.Apply(hello, 0)
		if s == ended {
			s.LoseSource()
		}
		s.Apply(trade, 1)
		s.Apply(next, 2)
		if source, _ := s.Source(); source != "" || len(s.NewestTrades()) != 0 || s.Marks().MaxID != idBase+7 {
			t.Errorf("source %q, newest trades %v, marks %+v", source, s.NewestTrades(), s.Marks())
		}
	}
}

func TestRecordHeaders(t *testing.T) {
	place := feed.Place{Cluster: "4L6g3nShT-eMCtK--X86sw", Broker: 7, Topic: feed.TopicID{1, 2, 0xff}}
	for _, ev := range []feed.Event{
		{Type: feed.TypeHello, Raw: []byte(`{"type":"hello"}`), LogSource: "k1", LogPlace: place},
		{Type: feed.TypeHello, Raw: []byte(`{"type":"hello"}`)},
		{Type: feed.TypeTrade, Sym: "A", TradeID: 9, Prev: 8, Raw: []byte(`{"type":"trade","sym":"A","tid":9}`), LogSource: "k1"},
		{Type: feed.TypeTrade, Sym: "A", TradeID: 9, Raw: []byte(`{"type":"trade","sym":"A","tid":9}`)},
		{Type: feed.TypeHeartbeat, Raw: []byte(`{"type":"heartbeat"}`), LogSource: "k1"},
	} {
		r := kafkalog.NewRecord("t", ev)
		got, err := kafkalog.ParseRecord(r)
		if err != nil || got.LogSource != ev.LogSource || got.LogPlace != ev.LogPlace || got.Prev != ev.Prev || string(r.Key) != ev.Sym {
			t.Errorf("%s: got %+v, %v; want %+v", ev.Raw, got, err, ev)
		}
		hasPrev := slices.ContainsFunc(r.Headers, func(h kgo.RecordHeader) bool { return h.Key == "prev" })
		if hasPrev != (ev.Type == feed.TypeTrade) { // 0 is written, so a reader can tell it from an old bridge
			t.Errorf("%s: headers %v", ev.Raw, r.Headers)
		}
	}
	for key, value := range map[string]string{"prev": "x", "broker": "1.5", "topic": "short"} {
		r := &kgo.Record{Value: []byte(`{"type":"trade"}`), Headers: []kgo.RecordHeader{{Key: key, Value: []byte(value)}}}
		if _, err := kafkalog.ParseRecord(r); err == nil {
			t.Errorf("header %s=%s was accepted", key, value)
		}
	}
}

// A checkpoint without events is where a source without any state begins: the
// events before it cannot help, because the bridge was disconnected there.
func TestSourceStartsAtACheckpointWithoutEvents(t *testing.T) {
	opts, prod := rawLog(t,
		`{"epoch":"e1","seq":1,"type":"hello","symbols":["A"]}`,
		`{"epoch":"e1","seq":2,"type":"trade","sym":"A"}`,
		`{"epoch":"e1","seq":2,"type":"disconnect","snapshot":true}`,
	)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cp, _ := json.Marshal(kafkalog.Checkpoint{Epoch: "e1", Offset: 2, Seq: 2, Events: []json.RawMessage{}})
	if err := prod.ProduceSync(ctx, &kgo.Record{Topic: kafkalog.DefaultCheckpointTopic,
		Key: kafkalog.Key(kafkalog.DefaultTopic), Value: cp}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	r, stop := runSource(t, opts)
	defer stop()
	time.Sleep(100 * time.Millisecond)
	if events, restores, _ := r.snapshot(); len(events) != 0 || restores != 0 {
		t.Fatalf("emitted %v and restored %d times before a hello", events, restores)
	}
	produce(t, prod, `{"epoch":"e2","seq":1,"type":"hello","symbols":["A"]}`, `{"epoch":"e2","seq":2,"type":"trade","sym":"A"}`)
	eventually(t, "the new epoch", func() bool { e, _, _ := r.snapshot(); return len(e) >= 2 })
	if events, _, _ := r.snapshot(); fmt.Sprint(events) != "[hello/1 trade/2]" {
		t.Fatalf("emitted %v", events)
	}
}

// A gateway restores no checkpoint that names another topic, whatever its
// offset is, and takes the state from the log.
func TestSourceRefusesACheckpointOfAnotherTopic(t *testing.T) {
	for name, tc := range map[string]struct {
		another bool
		events  string // of the checkpoint
		want    string
		restore int
	}{
		"this topic":                      {false, `{"epoch":"e1","seq":1,"type":"hello","symbols":["A"]}`, "[trade/3]", 1},
		"another topic":                   {true, `{"epoch":"e1","seq":1,"type":"hello","symbols":["OLD"]}`, "[hello/1 trade/2 trade/3]", 0},
		"another topic, without an event": {true, "", "[hello/1 trade/2 trade/3]", 0},
	} {
		t.Run(name, func(t *testing.T) {
			opts, prod := rawLog(t,
				`{"epoch":"e1","seq":1,"type":"hello","symbols":["A"]}`,
				`{"epoch":"e1","seq":2,"type":"trade","sym":"A"}`,
			)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			topics, err := kadm.NewClient(prod).ListTopics(ctx, kafkalog.DefaultTopic)
			if err != nil {
				t.Fatal(err)
			}
			cp := kafkalog.Checkpoint{Epoch: "e1", Offset: 1, Seq: 2, Events: []json.RawMessage{}}
			if cp.Place.Topic = feed.TopicID(topics[kafkalog.DefaultTopic].ID); tc.another {
				cp.Place.Topic[0]++
			}
			if tc.events != "" {
				cp.Events = append(cp.Events, json.RawMessage(tc.events))
			}
			value, _ := json.Marshal(cp)
			if err := prod.ProduceSync(ctx, &kgo.Record{Topic: kafkalog.DefaultCheckpointTopic,
				Key: kafkalog.Key(kafkalog.DefaultTopic), Value: value}).FirstErr(); err != nil {
				t.Fatal(err)
			}
			r, stop := runSource(t, opts)
			defer stop()
			produce(t, prod, `{"epoch":"e1","seq":3,"type":"trade","sym":"A"}`)
			time.Sleep(100 * time.Millisecond)
			eventually(t, "trade/3", func() bool { e, _, _ := r.snapshot(); return slices.Contains(e, "trade/3") })
			if events, restores, _ := r.snapshot(); fmt.Sprint(events) != tc.want || restores != tc.restore {
				t.Fatalf("emitted %v after %d restores, want %s after %d", events, restores, tc.want, tc.restore)
			}
		})
	}
}

// Records of an older epoch behind a hello were written late by an earlier
// bridge. They are no gap, and a late marker or hello does not count either.
func TestSourceIgnoresRecordsOfAnOlderEpoch(t *testing.T) {
	opts, _ := rawLog(t,
		`{"epoch":"e2","seq":1,"type":"hello","symbols":["A"]}`,
		`{"epoch":"e1","seq":9,"type":"trade","sym":"A"}`,
		`{"epoch":"e2","seq":2,"type":"trade","sym":"A"}`,
		`{"epoch":"e1","seq":9,"type":"disconnect","snapshot":true}`,
		`{"epoch":"e1","seq":1,"type":"hello","symbols":["A"]}`,
		`{"epoch":"e2","seq":3,"type":"trade","sym":"A"}`,
	)
	r, stop := runSource(t, opts)
	defer stop()
	eventually(t, "trade/3", func() bool { e, _, _ := r.snapshot(); return len(e) >= 3 })
	if events, _, disconnects := r.snapshot(); fmt.Sprint(events) != "[hello/1 trade/2 trade/3]" || disconnects != 0 {
		t.Fatalf("emitted %v with %d disconnects", events, disconnects)
	}
}

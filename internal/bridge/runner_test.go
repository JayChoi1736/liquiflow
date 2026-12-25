package bridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/feed/feedtest"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
)

const (
	idBase = 1_798_074_011_526_000
	source = "k5f0c91d27ab3e84"
)

// rig is an engine, a bridge and a fake Kafka.
type rig struct {
	t       *testing.T
	cluster *kfake.Cluster
	kafka   []kgo.Opt
	conns   *conns
	log     *syncBuffer
	bridge  *Bridge // of the present bridge process
	stop    func()  // ends it

	// For the next bridge process.
	checkpointEvery, idle time.Duration

	mu     sync.Mutex
	engine *process // nil while there is none
	change func(kmsg.Request, kmsg.Response) error
	flush  string
	socket string
}

// process is a running engine.
type process struct {
	*feedtest.Engine
	ended   chan struct{}
	serving sync.WaitGroup
}

// conns are the connections to the fake Kafka, so a test can cut them.
type conns struct {
	net.Listener
	mu   sync.Mutex
	open []net.Conn
}

func (l *conns) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		l.mu.Lock()
		l.open = append(l.open, c)
		l.mu.Unlock()
	}
	return c, err
}

func (l *conns) cut() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.open {
		c.Close()
	}
	l.open = nil
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

func newRig(t *testing.T) *rig {
	t.Helper()
	r := &rig{t: t, conns: &conns{}, log: &syncBuffer{}, flush: "1", checkpointEvery: 20 * time.Millisecond}
	var err error
	r.cluster, err = kfake.NewCluster(kfake.NumBrokers(1), kfake.ListenFn(func(network, addr string) (net.Listener, error) {
		l, err := net.Listen(network, addr)
		r.conns.Listener = l
		return r.conns, err
	}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.cluster.Close)
	r.kafka = []kgo.Opt{kgo.SeedBrokers(r.cluster.ListenAddrs()...)}
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(r.log, nil)))
	t.Cleanup(func() {
		slog.SetDefault(old)
		if t.Failed() {
			t.Logf("log:\n%s", r.log)
		}
	})
	r.listen()
	return r
}

// listen serves the present engine on a Unix socket.
func (r *rig) listen() {
	dir, err := os.MkdirTemp("", "lf") // short enough for a socket path
	if err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(func() { os.RemoveAll(dir) })
	r.socket = filepath.Join(dir, "s")
	l, err := net.Listen("unix", r.socket)
	if err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go r.serve(c)
		}
	}()
}

func (r *rig) serve(c net.Conn) {
	defer c.Close()
	r.mu.Lock()
	e := r.engine
	if e == nil {
		r.mu.Unlock()
		return
	}
	e.serving.Add(1)
	defer e.serving.Done()
	lines := e.Snapshot()
	r.mu.Unlock()
	gone := make(chan struct{})
	go func() { defer close(gone); _, _ = io.Copy(io.Discard, c) }()
	for {
		if _, err := io.WriteString(c, strings.Join(lines, "\n")+"\n"); err != nil {
			return
		}
		select {
		case <-e.ended:
			return
		case <-gone:
			return
		case <-time.After(time.Millisecond):
		}
		r.mu.Lock()
		lines = e.Step()
		r.mu.Unlock()
	}
}

// startEngine replaces the engine process by e, or by none if e is nil. The
// test may use the old engine again when it returns.
func (r *rig) startEngine(e *feedtest.Engine) *feedtest.Engine {
	r.mu.Lock()
	old := r.engine
	r.engine = nil
	r.mu.Unlock()
	if old != nil {
		close(old.ended)
		old.serving.Wait()
	}
	if e != nil {
		r.mu.Lock()
		r.engine = &process{Engine: e, ended: make(chan struct{})}
		r.mu.Unlock()
	}
	return e
}

// stopEngine ends the engine and waits until its events are recorded.
func (r *rig) stopEngine() {
	r.t.Helper()
	n := strings.Count(r.log.String(), "feed disconnected")
	r.startEngine(nil)
	r.wait("the bridge is disconnected", func() bool { return strings.Count(r.log.String(), "feed disconnected") > n })
	r.wait("everything is recorded", func() bool { return r.bridge.Pending() == 0 })
}

func newEngine(seed uint64, idBase int64) *feedtest.Engine {
	e := feedtest.New(seed, idBase, "BTC-USD", "ETH-USD")
	e.Source, e.Unused = source, true
	return e
}

// Request changes the answers that the bridge gets to its questions.
type asker struct {
	kmsg.Requestor
	r *rig
}

func (a asker) Request(ctx context.Context, req kmsg.Request) (kmsg.Response, error) {
	resp, err := a.Requestor.Request(ctx, req)
	if err != nil {
		return resp, err
	}
	a.r.mu.Lock()
	change, flush := a.r.change, a.r.flush
	a.r.mu.Unlock()
	if resp, ok := resp.(*kmsg.DescribeConfigsResponse); ok { // kfake does not know the setting
		for i := range resp.Resources {
			c := kmsg.NewDescribeConfigsResponseResourceConfig()
			c.Name, c.Value = "flush.messages", kmsg.StringPtr(flush)
			resp.Resources[i].Configs = append(resp.Resources[i].Configs, c)
		}
	}
	if change != nil {
		err = change(req, resp)
	}
	return resp, err
}

func (r *rig) answer(change func(kmsg.Request, kmsg.Response) error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.change = change
}

// startBridge starts a bridge process and ends the one before.
func (r *rig) startBridge() {
	r.t.Helper()
	if r.stop != nil {
		r.stop()
	}
	b := &Bridge{}
	run := &Runner{
		Bridge: b, Kafka: r.kafka, Topic: kafkalog.DefaultTopic, CheckpointTopic: kafkalog.DefaultCheckpointTopic,
		Engine:             feed.Remote{Addr: "unix:" + r.socket},
		CheckpointInterval: r.checkpointEvery, idle: r.idle,
		settle: 20 * time.Millisecond, askEvery: 20 * time.Millisecond, retryRefused: 20 * time.Millisecond,
		ask: func(k kmsg.Requestor) kmsg.Requestor { return asker{k, r} },
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = run.Run(ctx) }()
	r.bridge = b
	r.stop = sync.OnceFunc(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(20 * time.Second):
			r.t.Error("the bridge does not stop")
		}
	})
	r.t.Cleanup(r.stop)
}

func (r *rig) wait(what string, cond func() bool) {
	r.t.Helper()
	for deadline := time.Now().Add(15 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			r.t.Fatalf("timed out waiting until %s", what)
		}
	}
}

func (r *rig) waitLog(text string) {
	r.t.Helper()
	r.wait("the log says "+text, func() bool { return strings.Contains(r.log.String(), text) })
}

// waitMore waits until the bridge has recorded n more events.
func (r *rig) waitMore(n uint64) {
	r.t.Helper()
	before, _ := r.bridge.Stats()
	r.wait("the bridge records", func() bool { now, _ := r.bridge.Stats(); return now >= before+n })
}

func (r *rig) admin() *kadm.Client {
	r.t.Helper()
	cl, err := kgo.NewClient(r.kafka...)
	if err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(cl.Close)
	return kadm.NewClient(cl)
}

func (r *rig) end() int64 {
	r.t.Helper()
	ends, err := r.admin().ListEndOffsets(context.Background(), kafkalog.DefaultTopic)
	if err != nil {
		r.t.Fatal(err)
	}
	o, _ := ends.Lookup(kafkalog.DefaultTopic, 0)
	return o.Offset
}

// read returns every event in the log, with its offset.
func (r *rig) read() map[int64]feed.Event {
	r.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	end := r.end()
	cl, err := kgo.NewClient(append(slices.Clone(r.kafka), kgo.ConsumeTopics(kafkalog.DefaultTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))...)
	if err != nil {
		r.t.Fatal(err)
	}
	defer cl.Close()
	out := map[int64]feed.Event{}
	for next := int64(0); next < end; {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			r.t.Fatalf("read the log: %d of %d", next, end)
		}
		fetches.EachRecord(func(rec *kgo.Record) {
			ev, err := kafkalog.ParseRecord(rec)
			if err != nil {
				r.t.Errorf("offset %d: %v", rec.Offset, err)
			}
			out[rec.Offset], next = ev, rec.Offset+1
		})
	}
	return out
}

func (r *rig) checkpoint() (kafkalog.Checkpoint, bool) {
	r.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cp, ok, err := kafkalog.LatestCheckpoint(ctx, r.kafka, kafkalog.DefaultCheckpointTopic, kafkalog.DefaultTopic)
	if err != nil {
		r.t.Fatal(err)
	}
	return cp, ok
}

func (r *rig) produce(topic string, recs ...*kgo.Record) {
	r.t.Helper()
	cl, err := kgo.NewClient(append(slices.Clone(r.kafka), kgo.DefaultProduceTopic(topic))...)
	if err != nil {
		r.t.Fatal(err)
	}
	defer cl.Close()
	if err := cl.ProduceSync(context.Background(), recs...).FirstErr(); err != nil {
		r.t.Fatal(err)
	}
}

// summary checks the rules that every log keeps, and returns the source of
// the last record and the number of trades and epochs.
type summary struct {
	source  string
	maxID   int64
	trades  int
	epochs  int
	markers int
	holes   int // epochs in which a record is missing
}

// check reads a log in which nothing is missing.
func (r *rig) check() summary {
	r.t.Helper()
	got := r.checkWithHoles()
	if got.holes != 0 {
		r.t.Fatalf("records are missing in %d epochs", got.holes)
	}
	return got
}

func (r *rig) checkWithHoles() summary {
	r.t.Helper()
	log := r.read()
	var out summary
	epoch, src := "", ""
	var seq uint64
	hole := false // a record of this epoch is missing
	prev, maxID, maxTS := map[string]int64{}, int64(0), int64(0)
	for _, offset := range slices.Sorted(func(yield func(int64) bool) {
		for o := range log {
			if !yield(o) {
				return
			}
		}
	}) {
		ev := log[offset]
		where := fmt.Sprintf("offset %d (%s seq %d)", offset, ev.Type, ev.Seq)
		if ev.Type != feed.TypeDisconnect && ev.Time <= maxTS {
			r.t.Fatalf("%s: ts %d after %d", where, ev.Time, maxTS)
		}
		maxTS = max(maxTS, ev.Time)
		if ev.Type == feed.TypeHello {
			if ev.Epoch <= epoch {
				r.t.Fatalf("%s: epoch %s after %s", where, ev.Epoch, epoch)
			}
			if ev.LogSource != src { // the source begins or ends here
				prev = map[string]int64{}
			}
			epoch, src, seq, hole = ev.Epoch, ev.LogSource, ev.Seq, false
			out.epochs++
			h, err := feed.ParseHello(ev.Raw)
			if err != nil || ev.LogPlace.Cluster == "" || ev.LogPlace.Topic == (feed.TopicID{}) {
				r.t.Fatalf("%s: %v, place %+v", where, err, ev.LogPlace)
			}
			if h.LastID < maxID {
				r.t.Fatalf("%s: last_id %d, but the log has %d", where, h.LastID, maxID)
			}
			continue
		}
		if ev.Epoch != epoch || ev.LogSource != src {
			r.t.Fatalf("%s: epoch %s source %q, want %s %q", where, ev.Epoch, ev.LogSource, epoch, src)
		}
		if ev.Type == feed.TypeDisconnect {
			out.markers++
			continue
		}
		if !ev.Snapshot {
			seq++
		}
		if ev.Seq != seq && !hole {
			hole = true
			out.holes++
		}
		if ev.Type == feed.TypeTrade {
			if hole { // it may name a trade that is missing
				ev.Prev = prev[ev.Sym]
			}
			if ev.Prev != prev[ev.Sym] || ev.TradeID <= ev.Prev {
				r.t.Fatalf("%s: trade %d of %s names %d, the one before is %d", where, ev.TradeID, ev.Sym, ev.Prev, prev[ev.Sym])
			}
			prev[ev.Sym] = ev.TradeID
			out.trades++
		}
		maxID = max(maxID, ev.UpdateID, ev.TradeID, ev.AggID)
	}
	out.source, out.maxID = src, maxID
	return out
}

// A new log takes the source of an engine that nobody has used. It keeps it
// over reconnects, new engine processes, a new ID file and a restart of the
// bridge, and each trade names the one before it.
func TestRunnerKeepsTheSource(t *testing.T) {
	r := newRig(t)
	e := r.startEngine(newEngine(1, idBase))
	r.startBridge()
	r.waitMore(300)
	r.stopEngine()
	r.startEngine(e) // the same process
	r.waitMore(300)

	r.stopEngine()
	second := newEngine(2, e.LastID()+1_000_000)
	second.Source = "k000000000000002" // a new ID file, because the old one was lost
	r.startEngine(second)
	r.waitMore(300)
	r.startBridge()
	r.waitMore(300)
	r.stopEngine()
	third := newEngine(3, second.LastID()+1_000_000)
	third.Source, third.Unused = "", false
	r.startEngine(third)
	r.waitMore(300)
	r.stop()

	got := r.check()
	if got.source != source || got.epochs != 5 || got.markers != 5 || got.trades < 100 {
		t.Fatalf("log: %+v, want source %s, 5 epochs with a marker each", got, source)
	}
	cp, _ := r.checkpoint() // written after the last marker
	if cp.Offset != r.end()-1 || cp.Source != source || cp.Run != third.Run || cp.MaxID != got.maxID || len(cp.Events) != 0 ||
		len(cp.LastTrade) != 2 || cp.Units["BTC-USD"] != (kafkalog.Units{Base: "BTC", Quote: "USDT", PxDec: 2, QtyDec: 3}) {
		t.Fatalf("last checkpoint %+v; engine run %s, log %+v, log end %d", cp, third.Run, got, r.end())
	}
}

// The log gets no source from an ID file that somebody has used, from one
// for -connect, or while Kafka cannot prove the log. /v1 still works.
func TestRunnerTakesNoSource(t *testing.T) {
	for name, set := range map[string]func(*rig, *feedtest.Engine){
		"used ID file":       func(_ *rig, e *feedtest.Engine) { e.Unused = false },
		"source of -connect": func(_ *rig, e *feedtest.Engine) { e.Source = "c5f0c91d27ab3e84" },
		"no ID file":         func(_ *rig, e *feedtest.Engine) { e.Source, e.Unused = "", false },
		"two brokers": func(r *rig, _ *feedtest.Engine) {
			r.answer(metadata(func(m *kmsg.MetadataResponse) {
				m.Brokers = append(m.Brokers, kmsg.MetadataResponseBroker{NodeID: 9})
			}))
		},
		"one broker and two replicas": func(r *rig, _ *feedtest.Engine) {
			r.answer(metadata(func(m *kmsg.MetadataResponse) {
				for i := range m.Topics {
					m.Topics[i].Partitions[0].Replicas = []int32{0, 9}
				}
			}))
		},
		"flush.messages": func(r *rig, _ *feedtest.Engine) { r.flush = "9223372036854775807" },
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			e := newEngine(1, idBase)
			set(r, e)
			r.startEngine(e)
			r.startBridge()
			r.waitMore(100)
			r.waitLog("the log has no source")
			r.wait("there is a checkpoint", func() bool { cp, _ := r.checkpoint(); return len(cp.Events) > 0 })
			r.stop()
			got := r.check()
			if got.source != "" || got.epochs != 1 {
				t.Fatalf("log: %+v", got)
			}
			if cp, _ := r.checkpoint(); cp.Source != "" || cp.MaxID != got.maxID {
				t.Fatalf("checkpoint %+v", cp)
			}
		})
	}
}

func metadata(change func(*kmsg.MetadataResponse)) func(kmsg.Request, kmsg.Response) error {
	return func(_ kmsg.Request, resp kmsg.Response) error {
		if m, ok := resp.(*kmsg.MetadataResponse); ok {
			change(m)
		}
		return nil
	}
}

// When the check shows another log, the source ends: a checkpoint without a
// source, and then the same run without one. Only the marks stay. A bridge
// that starts later does not give the source back.
func TestRunnerLosesTheSource(t *testing.T) {
	for name, set := range map[string]func(*rig){
		"b: a second replica": func(r *rig) {
			r.answer(metadata(func(m *kmsg.MetadataResponse) { m.Topics[0].Partitions[0].Replicas = []int32{0, 9} }))
		},
		"c: another cluster": func(r *rig) {
			r.answer(metadata(func(m *kmsg.MetadataResponse) { m.ClusterID = kmsg.StringPtr("other") }))
		},
		"c: another topic": func(r *rig) {
			r.answer(metadata(func(m *kmsg.MetadataResponse) { m.Topics[0].TopicID[3]++ }))
		},
		"i: flush.messages": func(r *rig) { r.mu.Lock(); r.flush = "10000"; r.mu.Unlock() },
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			e := r.startEngine(newEngine(1, idBase))
			r.startBridge()
			r.waitMore(300)
			if got := r.check(); got.source != source {
				t.Fatalf("log: %+v", got)
			}
			set(r)
			r.waitLog("the log loses its source")
			r.waitMore(300)
			r.answer(nil)
			r.mu.Lock()
			r.flush = "1"
			r.mu.Unlock()
			r.startBridge()
			r.waitMore(300)
			r.stop()
			got := r.check()
			if got.source != "" || got.epochs != 3 {
				t.Fatalf("log: %+v", got)
			}
			cp, _ := r.checkpoint()
			if cp.Source != "" || cp.Run != e.Run || cp.MaxID != got.maxID {
				t.Fatalf("checkpoint %+v", cp)
			}
			if n := strings.Count(r.log.String(), "the log loses its source"); n != 1 {
				t.Fatalf("the source was lost %d times", n)
			}
		})
	}
}

// A bridge that starts must find the latest checkpoint and every record after
// it, at the place that the log names.
func TestRunnerLosesTheSourceAtItsStart(t *testing.T) {
	for name, tc := range map[string]struct {
		damage func(*rig)
		why    string
	}{
		"records after the checkpoint deleted": {func(r *rig) {
			cp, _ := r.checkpoint()
			cp.Offset -= 50 // an earlier one, and retention has deleted what follows it
			r.store(cp)
			r.deleteBefore(cp.Offset + 2)
		}, "but the log has the offsets"},
		"checkpoint behind the end": {func(r *rig) {
			cp, _ := r.checkpoint()
			cp.Offset += 10
			r.store(cp)
		}, "but the log has the offsets"},
		"no checkpoint, beginning deleted": {func(r *rig) {
			r.recreate(kafkalog.DefaultCheckpointTopic)
			r.deleteBefore(100)
		}, "there is no checkpoint and the log begins at 100"},
		"the place is another one": {func(r *rig) {
			r.answer(metadata(func(m *kmsg.MetadataResponse) { m.ClusterID = kmsg.StringPtr("other") }))
		}, "the log was recorded at"},
		"events topic created again": {func(r *rig) { r.recreate(kafkalog.DefaultTopic) }, "but the log has the offsets"},
		"a record that is no event": {func(r *rig) {
			r.produce(kafkalog.DefaultTopic, &kgo.Record{Value: []byte("not json")})
		}, "event log offset"},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			e := r.startEngine(newEngine(1, idBase))
			r.startBridge()
			r.waitMore(400)
			r.stop()
			before, _ := r.checkpoint()
			tc.damage(r)
			r.startBridge()
			r.waitLog("the log loses its source")
			r.waitLog(tc.why)
			r.waitMore(100)
			r.wait("a checkpoint follows", func() bool { cp, _ := r.checkpoint(); return len(cp.Events) > 0 })
			r.stop()
			cp, _ := r.checkpoint()
			if cp.Source != "" || cp.Run != e.Run || cp.MaxID < before.MaxID || cp.MaxTime <= before.MaxTime || cp.Offset != r.end()-1 {
				t.Fatalf("checkpoint %+v, log end %d", cp, r.end())
			}
		})
	}
}

func (r *rig) store(cp kafkalog.Checkpoint) {
	r.t.Helper()
	value, _ := json.Marshal(cp)
	r.produce(kafkalog.DefaultCheckpointTopic, &kgo.Record{Key: kafkalog.Key(kafkalog.DefaultTopic), Value: value})
}

func (r *rig) deleteBefore(offset int64) {
	r.t.Helper()
	if err := r.cluster.DeleteRecords(kafkalog.DefaultTopic, 0, offset); err != nil {
		r.t.Fatal(err)
	}
}

func (r *rig) recreate(topic string) {
	r.t.Helper()
	if err := errors.Join(r.cluster.DeleteTopic(topic), r.cluster.CreateTopic(topic, 1, nil)); err != nil {
		r.t.Fatal(err)
	}
}

// The checkpoint topic alone may be lost: the log itself proves the source
// while it still begins with the first hello.
func TestRunnerKeepsTheSourceWithoutACheckpoint(t *testing.T) {
	r := newRig(t)
	r.startEngine(newEngine(1, idBase))
	r.startBridge()
	r.waitMore(300)
	r.stop()
	r.recreate(kafkalog.DefaultCheckpointTopic)
	r.startBridge()
	r.waitMore(300)
	r.stop()
	if got := r.check(); got.source != source || got.epochs != 2 {
		t.Fatalf("log: %+v", got)
	}
}

// Kafka has lost records that it has acknowledged to this process. The latest
// checkpoint still fits, so only the process itself can know.
func TestRunnerNoticesLostRecords(t *testing.T) {
	r := newRig(t)
	r.startEngine(newEngine(1, idBase))
	r.startBridge()
	r.waitMore(500)
	r.stopEngine()
	cp, _ := r.checkpoint()
	r.answer(metadata(func(m *kmsg.MetadataResponse) { m.Topics[0].TopicID = cp.Place.Topic })) // looks like the old one
	r.recreate(kafkalog.DefaultTopic)
	var recs []*kgo.Record
	for seq := range 200 {
		recs = append(recs, &kgo.Record{Value: fmt.Appendf(nil, `{"epoch":"0000000000000001","seq":%d,"type":"heartbeat"}`, seq)})
	}
	r.produce(kafkalog.DefaultTopic, recs...)
	cp.Offset = 100
	r.store(cp)
	r.conns.cut()
	r.waitLog("the log ends at 200, but Kafka has acknowledged records up to")
	r.wait("the source has ended", func() bool { cp, _ := r.checkpoint(); return cp.Source == "" && cp.Offset == 199 })
}

// The offsets of the acknowledgements show what happened to the log.
func TestBridgeChecksOffsets(t *testing.T) {
	for name, tc := range map[string]struct {
		offsets []int64
		fails   bool
		lost    bool
	}{
		"one after the other": {[]int64{7, 8, 9}, false, false},
		"another writer":      {[]int64{7, 8, 10}, true, false},
		"lost records":        {[]int64{7, 8, 8}, true, true},
		"a new log":           {[]int64{7, 8, 0}, true, true},
	} {
		p := &heldProducer{}
		b := &Bridge{Producer: p}
		failed := 0
		b.OnFailure(func() { failed++ })
		for i, offset := range tc.offsets {
			b.Emit(parse(t, fmt.Sprintf(`{"seq":%d,"type":"heartbeat"}`, i+1)))
			p.recs[i].Offset = offset
			p.resolve(i, nil)
		}
		if _, lost := b.ackedEnd(); failed == 1 != tc.fails || lost != "" != tc.lost {
			t.Errorf("%s: %d failures, lost %q", name, failed, lost)
		}
	}
}

// Kafka gives no complete answer for a while (e), or its metadata shows no
// leader or no broker, as during a normal restart (k). Recording waits and
// goes on in the same epoch.
func TestRunnerWaitsForKafka(t *testing.T) {
	for name, change := range map[string]func(kmsg.Request, kmsg.Response) error{
		"e: no answer": func(kmsg.Request, kmsg.Response) error { return errors.New("timeout") },
		"k: no leader": metadata(func(m *kmsg.MetadataResponse) { m.Topics[0].Partitions[0].Leader = -1 }),
		"k: no broker": metadata(func(m *kmsg.MetadataResponse) { m.Brokers = nil }),
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.startEngine(newEngine(1, idBase))
			r.startBridge()
			r.waitMore(300)
			r.answer(change)
			r.waitLog("recording waits")
			r.wait("the queue is empty", func() bool { return r.bridge.Pending() == 0 })
			before, _ := r.bridge.Stats()
			time.Sleep(60 * time.Millisecond)
			if after, _ := r.bridge.Stats(); after != before {
				t.Fatalf("%d events were recorded without a complete answer", after-before)
			}
			r.answer(nil)
			r.waitMore(300)
			r.stop()
			if got := r.check(); got.source != source || got.epochs != 1 {
				t.Fatalf("log: %+v", got)
			}
		})
	}
}

// l: Kafka was killed and starts again. The bridge reads the log again before
// it writes, and the log keeps its source.
func TestRunnerReadsTheLogAgainAfterALostConnection(t *testing.T) {
	r := newRig(t)
	r.startEngine(newEngine(1, idBase))
	r.startBridge()
	for i := range 3 {
		r.waitMore(300)
		reads := r.reads()
		if reads != i+1 {
			t.Fatalf("the log was read %d times after %d lost connections", reads, i)
		}
		r.conns.cut()
		r.wait("the log is read again", func() bool { return r.reads() > reads })
	}
	r.waitMore(300)
	r.stop()
	if got := r.check(); got.source != source || got.epochs != 4 {
		t.Fatalf("log: %+v", got)
	}
}

// After a failed write nothing of the connection follows. The next trade
// names the newest one that is recorded, and the IDs of the failed records
// count as used.
func TestRunnerStartsAgainAfterAFailedWrite(t *testing.T) {
	r := newRig(t)
	e := r.startEngine(newEngine(1, idBase))
	r.startBridge()
	r.waitMore(300)
	r.cluster.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Produce}, Topic: kafkalog.DefaultTopic, Err: kerr.InvalidRecord})
	r.waitLog("event lost from the log")
	r.waitMore(300)
	r.stopEngine()
	_, failed := r.bridge.Stats()
	if failed == 0 {
		t.Fatal("no record failed")
	}
	if got := r.checkWithHoles(); got.source != source || got.epochs != 2 {
		t.Fatalf("log: %+v", got)
	}

	// The hello of the next run fails as well. A run that starts at its
	// id_base or below could repeat an ID that Kafka has stored after all.
	next := newEngine(2, e.LastID()+1_000)
	r.cluster.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Produce}, Topic: kafkalog.DefaultTopic, Err: kerr.InvalidRecord})
	r.startEngine(next)
	r.wait("its hello fails", func() bool { _, now := r.bridge.Stats(); return now > failed })
	r.startEngine(nil)
	low := newEngine(3, next.IDBase)
	low.Now = next.Now + 1e9
	r.startEngine(low)
	r.waitLog(fmt.Sprintf("id_base %d is not higher than max_id", low.IDBase))
	r.stop()
}

// Two hellos that the table refuses: nothing of them is in the log, not even
// a marker, and the bridge records the next good run.
func TestRunnerRefusesAnEngine(t *testing.T) {
	r := newRig(t)
	e := r.startEngine(newEngine(1, idBase))
	r.startBridge()
	r.waitMore(300)
	r.stopEngine()
	end := r.end()

	low := newEngine(2, idBase+5) // the ID file was lost and the clock is back
	low.Now = e.Now + 1e9
	r.startEngine(low)
	r.waitLog("is not higher than max_id")
	back := newEngine(3, e.LastID()+1)
	back.Now = e.Now - 1e9
	r.startEngine(back)
	r.waitLog("is lower than max_ts")
	other := newEngine(4, e.LastID()+1)
	other.Now, other.PxDec = e.Now+2e9, 3
	r.startEngine(other)
	r.waitLog("symbol BTC-USD was")
	huge := newEngine(5, feed.MaxID+1)
	r.startEngine(huge)
	r.waitLog("ID above 9007199254740991")
	if now := r.end(); now != end {
		t.Fatalf("%d records of refused engines", now-end)
	}

	good := newEngine(6, e.LastID()+1)
	good.Now = e.Now + 3e9
	r.startEngine(good)
	r.waitMore(100)
	r.stop()
	if got := r.check(); got.source != source || got.epochs != 2 {
		t.Fatalf("log: %+v", got)
	}
}

// The largest ID is reached while the engine runs.
func TestRunnerStopsAtAnIDAboveTheLargest(t *testing.T) {
	r := newRig(t)
	r.startEngine(newEngine(1, feed.MaxID-50))
	r.startBridge()
	r.waitLog("event with an ID above 9007199254740991")
	r.wait("everything is recorded", func() bool { return r.bridge.Pending() == 0 })
	r.stop()
	if cp, _ := r.checkpoint(); cp.MaxID > feed.MaxID {
		t.Fatalf("max_id %d", cp.MaxID)
	}
	if got := r.check(); got.markers != 0 {
		t.Fatalf("a marker follows the refused event: %+v", got)
	}
}

// An engine process that was set back stays refused until it restarts, also
// when it has counted past the highest ID in the log.
func TestRunnerRefusesAProcessThatWasSetBack(t *testing.T) {
	r := newRig(t)
	ahead, twin := newEngine(1, idBase), newEngine(1, idBase) // the same run, one is a snapshot of the other
	r.startEngine(ahead)
	r.startBridge()
	r.waitMore(600)
	r.stopEngine()
	end := r.end()
	twin.Now = ahead.Now + 1e9
	r.startEngine(twin)
	r.waitLog("set back to an earlier moment: last_id")
	r.mu.Lock()
	for twin.LastID() <= ahead.LastID() {
		twin.Step()
	}
	r.mu.Unlock()
	refusals := strings.Count(r.log.String(), "engine refused")
	r.wait("it is refused again", func() bool { return strings.Count(r.log.String(), "engine refused") > refusals+3 })
	if now := r.end(); now != end {
		t.Fatalf("%d records of the engine that was set back", now-end)
	}
	next := newEngine(2, twin.LastID()+1)
	next.Now = twin.Now + 1e9
	r.startEngine(next)
	r.waitMore(100)
	r.stop()
	if got := r.check(); got.source != source || got.epochs != 2 {
		t.Fatalf("log: %+v", got)
	}
}

// Records of an earlier bridge become visible after the new one has read the
// log and before its hello. It applies them and checks the hello again.
func TestRunnerReadsRecordsThatAppearLate(t *testing.T) {
	for name, tc := range map[string]struct {
		tid     int64 // of the late trade
		refused bool
	}{
		"below the new run":   {idBase + 900_000, false},
		"at or above id_base": {idBase + 1_000_000, true},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			e := r.startEngine(newEngine(1, idBase))
			r.startBridge()
			r.waitMore(300)
			r.stop()
			r.startEngine(nil)
			before := r.check()
			cp, _ := r.checkpoint()

			line := fmt.Sprintf(`{"seq":%d,"ts":%d,"type":"trade","sym":"BTC-USD","tid":%d,"aid":%d}`, cp.Seq+1, e.Now+1, tc.tid, tc.tid)
			late := parse(t, string(Stamp([]byte(line), cp.Epoch)))
			late.LogSource, late.Prev = source, cp.LastTrade["BTC-USD"].TID
			// The first question after the bridge has read the log.
			var once sync.Once
			r.answer(func(kmsg.Request, kmsg.Response) error {
				if r.reads() == 2 {
					once.Do(func() { r.produce(kafkalog.DefaultTopic, kafkalog.NewRecord("", late)) })
				}
				return nil
			})
			r.startBridge()
			r.wait("the late record is in the log", func() bool { return r.end() == cp.Offset+2 })
			next := newEngine(2, idBase+1_000_000)
			next.Now = e.Now + 1e9
			r.startEngine(next)
			r.waitLog("became visible late")
			if tc.refused {
				r.waitLog("is not higher than max_id")
				time.Sleep(100 * time.Millisecond)
				r.stop()
				if end := r.end(); end != cp.Offset+3 {
					t.Fatalf("log ends at %d; only the refused hello may follow the late record at %d", end, cp.Offset+1)
				}
				if got, _ := r.checkpoint(); got.Offset != cp.Offset {
					t.Fatalf("a checkpoint at %d was written although no hello was accepted", got.Offset)
				}
				return
			}
			r.waitMore(300)
			r.stop()
			got := r.read()
			for offset := cp.Offset + 3; ; offset++ {
				if ev := got[offset]; ev.Type == feed.TypeTrade && ev.Sym == "BTC-USD" {
					if ev.Prev != tc.tid {
						t.Fatalf("the first trade names %d, want the late one, %d", ev.Prev, tc.tid)
					}
					break
				}
			}
			if after, _ := r.checkpoint(); after.Source != source || before.source != source {
				t.Fatalf("source %q, want %q", after.Source, source)
			}
		})
	}
}

// A second process writes to the topic. The bridge reads the log again, so
// its state and its links include what the other one has written.
func TestRunnerNoticesAnotherWriter(t *testing.T) {
	r := newRig(t)
	r.startEngine(newEngine(1, idBase))
	r.startBridge()
	r.waitMore(300)
	r.produce(kafkalog.DefaultTopic, &kgo.Record{Value: []byte(`{"epoch":"0000000000000001","seq":1,"type":"heartbeat"}`)})
	r.waitLog("another process writes to the log")
	r.wait("the log is read again", func() bool { return r.reads() == 2 })
	r.waitMore(300)
	r.stop()
	if cp, _ := r.checkpoint(); cp.Source != source || cp.Offset != r.end()-1 {
		t.Fatalf("checkpoint %+v, log end %d", cp, r.end())
	}
}

// No checkpoint follows the start of a bridge before its first hello.
func TestRunnerWritesNoCheckpointBeforeAHello(t *testing.T) {
	r := newRig(t)
	r.startEngine(newEngine(1, idBase))
	r.startBridge()
	r.waitMore(300)
	r.stop()
	r.startEngine(nil)
	cp, _ := r.checkpoint()
	cp.Offset -= 20 // so there is something to write
	cp.Events = nil
	r.store(cp)
	r.startBridge()
	r.wait("the log is read again", func() bool { return r.reads() == 2 })
	time.Sleep(100 * time.Millisecond)
	r.stop()
	if got, _ := r.checkpoint(); got.Offset != cp.Offset {
		t.Fatalf("checkpoint at %d without a hello", got.Offset)
	}
}

// A checkpoint that Kafka refuses as too large is counted and reported, and
// recording goes on.
func TestRunnerReportsTooLargeCheckpoints(t *testing.T) {
	r := newRig(t)
	fault := r.cluster.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Produce}, Topic: kafkalog.DefaultCheckpointTopic, Err: kerr.MessageTooLarge, Count: -1})
	r.startEngine(newEngine(1, idBase))
	r.startBridge()
	r.wait("it is counted", func() bool { return r.bridge.CheckpointsTooLarge() > 1 })
	r.waitLog("raise max.message.bytes")
	r.waitMore(300)
	if _, ok := r.checkpoint(); ok {
		t.Fatal("a checkpoint was stored")
	}
	fault.Remove()
	r.wait("the next one is stored", func() bool { cp, _ := r.checkpoint(); return cp.Source == source })
	r.stop()
	if got := r.check(); got.epochs != 1 {
		t.Fatalf("log: %+v", got)
	}
}

// Both topics have one replica, whatever the default of the broker is.
func TestEnsureTopicsUsesOneReplica(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(3))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	cl, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := kafkalog.EnsureTopics(context.Background(), cl, "e", "c"); err != nil {
		t.Fatal(err)
	}
	topics, err := kadm.NewClient(cl).ListTopics(context.Background(), "e", "c")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"e", "c"} {
		if p := topics[name].Partitions; len(p) != 1 || len(p[0].Replicas) != 1 {
			t.Errorf("topic %s: %+v", name, p)
		}
	}
}

func (r *rig) failWrites(topic string) {
	r.cluster.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Produce}, Topic: topic, Err: kerr.InvalidRecord})
}

// The hello of a run fails once. That must not count against a later run.
func TestRunnerForgetsAFailedHello(t *testing.T) {
	r := newRig(t)
	r.failWrites(kafkalog.DefaultTopic)
	first := r.startEngine(newEngine(1, idBase))
	r.startBridge()
	r.waitMore(100)
	r.stopEngine()
	second := newEngine(2, first.LastID()+1_000)
	second.Now = first.Now + 1e9
	r.startEngine(second)
	r.waitMore(100)
	reads := r.reads()
	r.conns.cut()
	r.wait("the log is read again", func() bool { return r.reads() > reads })
	r.waitMore(300)
	r.stop()
	if strings.Contains(r.log.String(), "engine refused") {
		t.Fatal("an engine was refused")
	}
	r.check()
}

// The end of the log is gone, or a topic was created again, while the bridge
// runs. The source ends, and the bridge goes on recording for /v1.
func TestRunnerGoesOnAfterItHasLostTheSource(t *testing.T) {
	for name, damage := range map[string]func(*rig){
		"the last records are gone": func(r *rig) {
			log := r.read()
			r.recreate(kafkalog.DefaultTopic)
			r.produce(kafkalog.DefaultTopic, r.records(log, int64(len(log))-40)...)
		},
		"events topic created again":      func(r *rig) { r.recreate(kafkalog.DefaultTopic) },
		"checkpoint topic created again":  func(r *rig) { r.recreate(kafkalog.DefaultCheckpointTopic) },
		"both topics were created again":  func(r *rig) { r.recreate(kafkalog.DefaultTopic); r.recreate(kafkalog.DefaultCheckpointTopic) },
		"checkpoint topic does not exist": func(r *rig) { _ = r.cluster.DeleteTopic(kafkalog.DefaultCheckpointTopic) },
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			e := r.startEngine(newEngine(1, idBase))
			r.startBridge()
			r.waitMore(400)
			r.stopEngine()
			damage(r)
			r.startEngine(e)
			// Two empty topics have no source to lose, so the log need not say it.
			r.wait("the source has ended", func() bool { return r.bridge.logSource() == "" })
			sessions := strings.Count(r.log.String(), "kafka session ended")
			r.waitMore(400)
			if now := strings.Count(r.log.String(), "kafka session ended"); now > sessions+2 {
				t.Fatalf("%d more sessions for 400 records", now-sessions)
			}
			r.wait("a checkpoint follows", func() bool { cp, _ := r.checkpoint(); return len(cp.Events) > 0 })
			r.stop()
			if cp, _ := r.checkpoint(); cp.Source != "" || cp.Run != e.Run || cp.Offset != r.end()-1 {
				t.Fatalf("checkpoint %+v, log end %d", cp, r.end())
			}
		})
	}
}

// records returns the records of a log before offset end.
func (r *rig) records(log map[int64]feed.Event, end int64) (out []*kgo.Record) {
	for offset := range end {
		out = append(out, kafkalog.NewRecord("", log[offset]))
	}
	return out
}

// Without a source nothing ends when the checkpoint topic is created again.
// The next checkpoint goes to the new topic.
func TestRunnerWritesToANewCheckpointTopic(t *testing.T) {
	r := newRig(t)
	e := newEngine(1, idBase)
	e.Unused = false
	r.startEngine(e)
	r.startBridge()
	r.wait("there is a checkpoint", func() bool { _, ok := r.checkpoint(); return ok })
	r.recreate(kafkalog.DefaultCheckpointTopic)
	r.wait("the new topic has a checkpoint", func() bool { _, ok := r.checkpoint(); return ok })
	r.stop()
	if got := r.check(); got.epochs != 1 {
		t.Fatalf("log: %+v", got)
	}
}

// A loss is stored at once. If the bridge stops then and Kafka looks right
// again, the source has still ended.
func TestRunnerStoresALossBeforeItEnds(t *testing.T) {
	r := newRig(t)
	r.startEngine(newEngine(1, idBase))
	r.startBridge()
	r.waitMore(300)
	r.mu.Lock()
	r.flush = "10000"
	r.mu.Unlock()
	r.waitLog("the log loses its source")
	r.stop()
	if n := r.reads(); n != 1 {
		t.Fatalf("the log was read %d times before the loss was stored", n)
	}
	if cp, _ := r.checkpoint(); cp.Source != "" || cp.MaxID == 0 || cp.Run == "" || cp.Place.Topic != r.present() {
		t.Fatalf("checkpoint %+v", cp)
	}
	r.mu.Lock()
	r.flush = "1"
	r.mu.Unlock()
	r.startBridge()
	r.waitMore(300)
	r.stop()
	if got := r.check(); got.source != "" || got.epochs != 2 {
		t.Fatalf("log: %+v", got)
	}
}

// An earlier bridge whose clock was ahead writes a hello after the new bridge
// has read the log. The new one needs a higher epoch, or its records would
// count for nobody.
func TestRunnerPassesTheEpochOfALateHello(t *testing.T) {
	r := newRig(t)
	e := r.startEngine(newEngine(1, idBase))
	r.startBridge()
	r.waitMore(300)
	r.stop()
	r.startEngine(nil)
	cp, _ := r.checkpoint()
	const ahead = "7000000000000000"
	late := parse(t, string(Stamp([]byte(e.Snapshot()[0]), ahead)))
	late.LogSource, late.LogPlace = source, cp.Place
	var once sync.Once
	r.answer(func(kmsg.Request, kmsg.Response) error {
		if r.reads() == 2 {
			once.Do(func() { r.produce(kafkalog.DefaultTopic, kafkalog.NewRecord("", late)) })
		}
		return nil
	})
	r.startBridge()
	r.wait("the late hello is in the log", func() bool { return r.end() == cp.Offset+2 })
	r.startEngine(e)
	r.waitLog("nobody would count the records")
	r.waitMore(300)
	r.stop()
	got, _ := r.checkpoint()
	if got.Epoch <= ahead || got.MaxID <= cp.MaxID || got.Source != source {
		t.Fatalf("checkpoint %+v after %+v", got, cp)
	}
}

// A first hello that is recorded and then refused does not leave its source
// for the runs after it.
func TestRunnerDoesNotKeepTheSourceOfARefusedHello(t *testing.T) {
	r := newRig(t)
	line := fmt.Sprintf(`{"seq":1,"ts":%d,"type":"trade","sym":"BTC-USD","tid":%d,"aid":%d}`, idBase*1000, idBase+500, idBase+500)
	late := parse(t, string(Stamp([]byte(line), "0000000000000001")))
	var once sync.Once
	r.answer(func(kmsg.Request, kmsg.Response) error {
		if strings.Contains(r.log.String(), "event log read") {
			once.Do(func() { r.produce(kafkalog.DefaultTopic, kafkalog.NewRecord("", late)) })
		}
		return nil
	})
	r.startBridge()
	r.wait("the late record is in the log", func() bool { return r.end() == 1 })
	first := newEngine(1, idBase)
	first.Now = idBase*1000 + 1e9
	r.startEngine(first)
	r.waitLog("engine refused")
	r.startEngine(nil)
	next := newEngine(2, idBase+1_000)
	next.Now, next.Unused = first.Now+1e9, false
	r.startEngine(next)
	r.waitMore(200)
	r.stop()
	log := r.read()
	for offset := int64(2); offset < int64(len(log)); offset++ {
		if log[offset].LogSource != "" {
			t.Fatalf("offset %d has the source %q", offset, log[offset].LogSource)
		}
	}
}

// Trades that were recorded behind a failed record are part of the state, so
// the marks and the links of the next connection include them.
func TestBridgeCountsRecordsBehindALostOne(t *testing.T) {
	p := &fakeProducer{fail: map[uint64]bool{3: true}}
	b := &Bridge{Producer: p}
	b.NewEpoch("")
	b.Emit(parse(t, `{"seq":1,"ts":1,"type":"hello","symbols":["A"],"run":"r","id_base":100,"last_id":100}`))
	for seq := 2; seq < 5; seq++ {
		b.Emit(parse(t, fmt.Sprintf(`{"seq":%d,"ts":%d,"type":"trade","sym":"A","tid":%d,"aid":%d}`, seq, seq, 99+seq, 99+seq)))
	}
	if cp, ok := b.Checkpoint(); !ok || cp.Seq != 2 || cp.MaxID != 101 {
		t.Fatalf("before the marker: %+v, want the state before the lost record", cp)
	}
	b.Disconnect()
	cp, _ := b.Checkpoint()
	if cp.MaxID != 103 || cp.LastTrade["A"].TID != 103 || len(cp.Events) != 0 || cp.Offset != 3 {
		t.Fatalf("after the marker: %+v", cp)
	}
}

func TestRecordingShowsAnOutage(t *testing.T) {
	r := newRig(t)
	r.startBridge()
	r.waitLog("event log read")
	if r.bridge.Recording() {
		t.Fatal("recording without an engine")
	}
	r.startEngine(newEngine(1, idBase))
	r.wait("it records", r.bridge.Recording)
	r.answer(func(kmsg.Request, kmsg.Response) error { return errors.New("timeout") })
	r.wait("it shows that Kafka does not answer", func() bool { return !r.bridge.Recording() })
	r.answer(nil)
	r.wait("it records again", r.bridge.Recording)
	r.startEngine(nil)
	r.wait("it shows that the engine is gone", func() bool { return !r.bridge.Recording() })
}

// holdWrites lets the fake Kafka answer no write until release is called.
func (r *rig) holdWrites() (release func()) {
	gate := make(chan struct{})
	r.cluster.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		r.cluster.SleepControl(func() { <-gate })
		return nil, nil, false
	})
	release = sync.OnceFunc(func() { close(gate) })
	r.t.Cleanup(release)
	return release
}

// At the start, after the engine was gone and after a failed write, the bridge
// is recording only when Kafka has acknowledged an event of the new engine
// connection. The connections alone are not enough.
func TestRecordingNeedsAnAcknowledgedWrite(t *testing.T) {
	r := newRig(t)
	last := "" // epoch of the engine connection before
	recordsOnlyAfter := func(release func()) {
		t.Helper()
		r.wait("a new engine connection waits for Kafka", func() bool { return r.bridge.Epoch() != last && r.bridge.Pending() > 0 })
		if r.bridge.Recording() {
			t.Fatal("recording before Kafka has acknowledged an event")
		}
		release()
		r.wait("it records", r.bridge.Recording)
		last = r.bridge.Epoch()
	}

	e := r.startEngine(newEngine(1, idBase))
	release := r.holdWrites()
	r.startBridge()
	recordsOnlyAfter(release)

	r.stopEngine()
	if r.bridge.Recording() {
		t.Fatal("recording without an engine")
	}
	release = r.holdWrites()
	r.startEngine(e)
	recordsOnlyAfter(release)

	fault := r.cluster.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Produce}, Topic: kafkalog.DefaultTopic, Err: kerr.InvalidRecord, Count: -1})
	r.wait("it shows the failed write", func() bool { return !r.bridge.Recording() })
	release = r.holdWrites()
	fault.Remove()
	recordsOnlyAfter(release)
}

func (r *rig) reads() int { return strings.Count(r.log.String(), "event log read") }

// slowConn makes a client slow that sends many requests.
type slowConn struct{ net.Conn }

func (c slowConn) Write(p []byte) (int, error) {
	time.Sleep(20 * time.Millisecond)
	return c.Conn.Write(p)
}

// Reading the whole log takes longer than an unused connection may stay open.
// Without an engine nothing is written for longer than that, either.
func TestRunnerFinishesALongRebuild(t *testing.T) {
	r := newRig(t)
	r.startEngine(newEngine(1, idBase))
	r.startBridge()
	r.waitMore(800)
	r.stop()
	r.startEngine(nil)
	r.recreate(kafkalog.DefaultCheckpointTopic)
	fast := r.kafka
	r.idle = 100 * time.Millisecond
	r.kafka = append([]kgo.Opt{kgo.FetchMaxBytes(1), kgo.FetchMaxPartitionBytes(1),
		kgo.Dialer(func(ctx context.Context, network, addr string) (net.Conn, error) {
			c, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			return slowConn{c}, err
		})}, fast...)
	started := time.Now()
	r.startBridge()
	r.wait("the log is read", func() bool { return r.reads() == 2 })
	if took := time.Since(started); took < 4*r.idle {
		t.Fatalf("the log was read in %v; the test needs more records", took)
	}
	time.Sleep(4 * r.idle)
	if n := strings.Count(r.log.String(), "kafka session ended"); n != 0 {
		t.Fatalf("%d sessions ended", n)
	}
	r.kafka = fast
	r.stop()
	if got := r.check(); got.source != source {
		t.Fatalf("log: %+v", got)
	}
}

// The events topic was created again while the bridge ran, and no checkpoint
// has followed yet. The old one must not hide records of the new log.
func TestRunnerReplacesACheckpointOfAnotherLog(t *testing.T) {
	r := newRig(t)
	e := r.startEngine(newEngine(1, idBase))
	r.startBridge()
	r.waitMore(300)
	r.stop() // with a checkpoint
	r.checkpointEvery = time.Hour
	r.startBridge()
	r.waitMore(100)
	r.stopEngine()
	old := r.end()
	r.recreate(kafkalog.DefaultTopic)
	r.wait("the source has ended", func() bool { return r.bridge.logSource() == "" && r.reads() > 2 })
	r.wait("the checkpoint is from the new log", func() bool { cp, _ := r.checkpoint(); return cp.Offset < r.end() })

	next := newEngine(2, e.LastID()+1_000)
	next.Now, next.Unused = e.Now+1e9, false
	r.startEngine(next)
	r.wait("the new log is longer than the old one", func() bool { return r.end() > old+50 })
	reads := r.reads()
	r.conns.cut()
	r.wait("the log is read again", func() bool { return r.reads() > reads })
	r.waitMore(300)
	if strings.Contains(r.log.String(), "engine refused") {
		t.Fatal("an engine was refused")
	}
}

// present returns the ID that Kafka shows for the events topic.
func (r *rig) present() feed.TopicID {
	r.t.Helper()
	topics, err := r.admin().ListTopics(context.Background(), kafkalog.DefaultTopic)
	if err != nil {
		r.t.Fatal(err)
	}
	return feed.TopicID(topics[kafkalog.DefaultTopic].ID)
}

// The latest checkpoint is from an earlier topic of the same name, and the
// present log has a record at its offset. A bridge that starts must know every
// ID in the present log, with and without a source.
func TestRunnerReadsTheWholeLogBehindAForeignCheckpoint(t *testing.T) {
	for name, unused := range map[string]bool{"with a source": true, "without a source": false} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			old := newEngine(1, idBase)
			old.Unused = unused
			r.startEngine(old)
			r.startBridge()
			r.waitMore(100)
			r.stop()
			r.startEngine(nil)
			foreign, _ := r.checkpoint()
			if topic := r.present(); foreign.Place.Topic != topic {
				t.Fatalf("the checkpoint names topic %s, want %s", foreign.Place.Topic, topic)
			}

			r.recreate(kafkalog.DefaultTopic)
			current := newEngine(2, old.LastID()+1_000_000)
			current.Now = old.Now + 1e9
			r.startEngine(current)
			r.startBridge()
			r.waitMore(100)
			r.stop()
			want, _ := r.checkpoint()
			foreign.Offset = r.end() - 1
			r.store(foreign)

			low := newEngine(3, old.LastID()+1_000) // above the old log, below the present one
			low.Now = current.Now + 1e9
			r.startEngine(low)
			r.startBridge()
			r.waitLog(fmt.Sprintf("id_base %d is not higher than max_id %d", low.IDBase, want.MaxID))
			got, _ := r.checkpoint()
			if got.Marks != want.Marks || got.Place.Topic != r.present() || got.Offset != r.end()-1 {
				t.Fatalf("checkpoint %+v, want %+v at %d of topic %s", got, want.Marks, r.end()-1, r.present())
			}

			next := newEngine(4, current.LastID()+1_000)
			next.Now, next.Unused = current.Now+2e9, false
			r.startEngine(next)
			r.waitMore(100)
			r.stop()
			r.check()
		})
	}
}

// The events topic is created again while the bridge runs, and before it writes
// again, the new one has grown past the latest checkpoint. The bridge notices
// this without a lost connection, too.
func TestRunnerReadsATopicThatWasCreatedWhileItRan(t *testing.T) {
	for name, cut := range map[string]bool{"connection lost": true, "connection kept": false} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			old := newEngine(1, idBase)
			old.Unused = false // so no source is lost
			r.startEngine(old)
			r.startBridge()
			r.waitMore(100)
			r.stop()
			r.startEngine(nil)
			r.startBridge()
			r.wait("the log is read", func() bool { return r.reads() == 2 })
			end := r.end()

			r.recreate(kafkalog.DefaultTopic)
			high := old.LastID() + 1_000_000
			recs := []*kgo.Record{{Value: fmt.Appendf(nil, `{"epoch":"0000000000000001","seq":1,"ts":%d,"type":"trade","sym":"BTC-USD","tid":%d,"aid":%d}`, old.Now+1, high, high)}}
			for seq := range end + 50 {
				recs = append(recs, &kgo.Record{Value: fmt.Appendf(nil, `{"epoch":"0000000000000001","seq":%d,"type":"heartbeat"}`, seq+2)})
			}
			r.produce(kafkalog.DefaultTopic, recs...)
			if cut {
				r.conns.cut()
			}

			low := newEngine(2, high-1_000)
			low.Now = old.Now + 1e9
			r.startEngine(low)
			r.waitLog(fmt.Sprintf("id_base %d is not higher than max_id %d", low.IDBase, high))
			if cp, _ := r.checkpoint(); cp.MaxID != high || cp.Place.Topic != r.present() || r.end() != int64(len(recs)) {
				t.Fatalf("checkpoint %+v, want max_id %d of topic %s; log end %d", cp, high, r.present(), r.end())
			}
		})
	}
}

// The hello of run 2 fails. That of run 3 is in the log, but the bridge loses
// the connection before it has accepted it.
func TestRunnerKnowsTheNewestRunAfterAFailedHello(t *testing.T) {
	r := newRig(t)
	first := r.startEngine(newEngine(1, idBase))
	r.startBridge()
	r.waitMore(300)
	r.stopEngine()
	r.failWrites(kafkalog.DefaultTopic)
	second := newEngine(2, first.LastID()+1_000)
	second.Now = first.Now + 1e9
	_, failed := r.bridge.Stats()
	r.startEngine(second)
	r.wait("its hello fails", func() bool { _, now := r.bridge.Stats(); return now > failed })
	r.startEngine(nil)
	r.wait("the log is read again", func() bool { return r.reads() == 2 })
	r.produce(kafkalog.DefaultTopic, &kgo.Record{Value: []byte(`{"epoch":"0000000000000001","seq":1,"type":"heartbeat"}`)})
	var once sync.Once
	r.cluster.ControlKey(int16(kmsg.Fetch), func(kmsg.Request) (kmsg.Response, error, bool) {
		once.Do(r.conns.cut)
		return nil, nil, false
	})
	third := newEngine(3, max(second.LastID(), second.IDBase)+1_000)
	third.Now = second.Now + 1e9
	r.startEngine(third)
	r.waitLog("became visible late")
	r.waitMore(300)
	r.stop()
	if cp, _ := r.checkpoint(); cp.Run != third.Run || cp.Source != source {
		t.Fatalf("checkpoint %+v, want run %s", cp, third.Run)
	}
}

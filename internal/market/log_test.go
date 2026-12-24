package market

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/JayChoi1736/liquiflow/internal/feed/feedtest"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
)

// rig is an engine whose events a recorder writes to a fake Kafka.
type rig struct {
	*recorder
	engine  *feedtest.Engine
	cluster *kfake.Cluster
	conns   *conns
	opts    []kgo.Opt
	writer  *kgo.Client
	written int // events of the recorder
	maxHeld int // of new gateways, 0 for the normal limit

	mu     sync.Mutex
	change func(kmsg.Request, kmsg.Response) error
	flush  string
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

// newRig returns a rig whose log has 200 actions and no checkpoint.
func newRig(t *testing.T) *rig {
	t.Helper()
	r := &rig{recorder: newRecorder(t), engine: newEngine(1, idBase), conns: &conns{}, flush: "1"}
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
	r.opts = []kgo.Opt{kgo.SeedBrokers(r.cluster.ListenAddrs()...)}
	if r.writer, err = kgo.NewClient(r.opts...); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.writer.Close)
	if err := kafkalog.EnsureTopics(t.Context(), r.writer, kafkalog.DefaultTopic, kafkalog.DefaultCheckpointTopic); err != nil {
		t.Fatal(err)
	}
	check := kafkalog.Check{Topic: kafkalog.DefaultTopic, CheckpointTopic: kafkalog.DefaultCheckpointTopic}
	check.Use(asker{r.writer, r})
	if _, _, _, err := check.Bounds(t.Context()); err != nil {
		t.Fatal(err)
	}
	r.place = check.Place()
	r.connect(r.engine, all)
	r.more(200)
	return r
}

// asker changes the answers that a gateway gets to its questions.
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

// answer changes all later answers. nil ends that.
func (r *rig) answer(change func(kmsg.Request, kmsg.Response) error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.change = change
}

func metadata(change func(*kmsg.MetadataResponse)) func(kmsg.Request, kmsg.Response) error {
	return func(_ kmsg.Request, resp kmsg.Response) error {
		if m, ok := resp.(*kmsg.MetadataResponse); ok {
			change(m)
		}
		return nil
	}
}

// lowerEnd takes n from every end of the log.
func lowerEnd(req kmsg.Request, resp kmsg.Response, n int64) {
	if req, ok := req.(*kmsg.ListOffsetsRequest); ok && req.Topics[0].Partitions[0].Timestamp == -1 {
		resp.(*kmsg.ListOffsetsResponse).Topics[0].Partitions[0].Offset -= n
	}
}

// write writes what the recorder has recorded since the last call.
func (r *rig) write() {
	r.t.Helper()
	var records []*kgo.Record
	for _, ev := range r.events[r.written:] {
		records = append(records, kafkalog.NewRecord(kafkalog.DefaultTopic, ev))
	}
	r.written = len(r.events)
	if err := r.writer.ProduceSync(r.t.Context(), records...).FirstErr(); err != nil {
		r.t.Fatal(err)
	}
}

// more records n actions, 10 ms apart.
func (r *rig) more(n int) {
	r.t.Helper()
	r.run(r.engine, n)
	r.write()
}

// checkpoint writes the checkpoint of the record at offset.
func (r *rig) checkpoint(offset int) {
	r.t.Helper()
	value, err := json.Marshal(r.at(offset))
	if err != nil {
		r.t.Fatal(err)
	}
	rec := &kgo.Record{Topic: kafkalog.DefaultCheckpointTopic, Key: kafkalog.Key(kafkalog.DefaultTopic), Value: value}
	if err := r.writer.ProduceSync(r.t.Context(), rec).FirstErr(); err != nil {
		r.t.Fatal(err)
	}
}

// deleteBefore deletes the records before offset, as Kafka does with old ones.
func (r *rig) deleteBefore(offset int) {
	r.t.Helper()
	if err := r.cluster.DeleteRecords(kafkalog.DefaultTopic, kafkalog.Partition, int64(offset)); err != nil {
		r.t.Fatal(err)
	}
}

// restartKafka raises the leader epoch as a new process of the broker does,
// and cuts all connections.
func (r *rig) restartKafka() {
	r.t.Helper()
	if err := r.cluster.MoveTopicPartition(kafkalog.DefaultTopic, kafkalog.Partition, r.place.Broker); err != nil {
		r.t.Fatal(err)
	}
	r.conns.cut()
}

// reader is a gateway that reads the log of a rig.
type reader struct {
	*State
	r    *rig
	tap  *tap
	log  *Log
	stop func()
}

func (r *rig) gateway(maxAge time.Duration) *reader {
	l := newTap()
	g := &reader{State: NewState(l, Config{Source: source, Kafka: true, MaxAge: maxAge}), r: r, tap: l}
	g.log = NewLog(g.State, r.opts, kafkalog.DefaultTopic, kafkalog.DefaultCheckpointTopic)
	g.log.ask = func(k kmsg.Requestor) kmsg.Requestor { return asker{k, r} }
	g.log.patience = 15 * time.Second // the machine may be busy
	if r.maxHeld > 0 {
		g.log.maxHeld = int64(r.maxHeld)
	}
	g.start()
	return g
}

func (g *reader) start() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = g.log.Run(ctx) }()
	g.stop = sync.OnceFunc(func() { cancel(); <-done })
	g.r.t.Cleanup(func() { g.stop() })
}

func (g *reader) wait(what string, cond func() bool) {
	g.r.t.Helper()
	for deadline := time.Now().Add(15 * time.Second); !cond(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			g.r.t.Fatalf("timed out waiting until %s: %v", what, g.Err())
		}
	}
}

func (g *reader) serves() {
	g.r.t.Helper()
	g.wait("the gateway serves", func() bool { return g.Err() == nil })
}

func (g *reader) refuses(why error) {
	g.r.t.Helper()
	g.wait(fmt.Sprint("the gateway refuses with ", why), func() bool { return errors.Is(g.Err(), why) })
}

// heard returns how many calls the listener has had, and how often it has
// closed its streams.
func (g *reader) heard() (calls, closed int) {
	g.feed.Lock()
	defer g.feed.Unlock()
	return len(g.tap.calls[0]), int(g.tap.closed.Load())
}

func (g *reader) closed(want int) {
	g.r.t.Helper()
	if _, n := g.heard(); n != want {
		g.r.t.Fatalf("the streams were closed %d times, want %d", n, want)
	}
}

// isCurrent checks that answers after a Sync have everything in the log.
func (g *reader) isCurrent() {
	t := g.r.t
	t.Helper()
	if err := g.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, sym := range g.Symbols() {
		want := g.r.engine.Books[sym.Feed]
		if u, text := depth(t, g.State, sym); u != want.U || text != string(want.AppendLevels(nil)) {
			t.Fatalf("book %d of %s\n got %s\nwant %d %s", u, sym.Name, text, want.U, want.AppendLevels(nil))
		}
		last, ok, err := g.LastTrade(sym)
		trades, _ := g.r.recorded(sym.Feed, len(g.r.events)-1)
		if newest := trades[len(trades)-1].ID; err != nil || !ok || last.ID != newest {
			t.Fatalf("last trade of %s is %d, %v, %v; want %d", sym.Name, last.ID, ok, err, newest)
		}
	}
}

// heardOnce checks that the listener has got, after its first calls, each call
// for the records behind the checkpoint at offset once and in order. -1 stands
// for the whole log.
func (g *reader) heardOnce(first, offset int) {
	g.r.t.Helper()
	want := newTap()
	s := NewState(want, g.cfg)
	s.setPlace(g.r.place)
	if offset >= 0 {
		if err := s.Restore(g.r.at(offset)); err != nil {
			g.r.t.Fatal(err)
		}
	}
	for _, ev := range g.r.events[offset+1:] {
		s.Apply(ev)
	}
	g.stop()
	if got := g.tap.calls[0][first:]; !slices.Equal(got, want.calls[0]) {
		g.r.t.Fatalf("the listener has heard %d calls, want these %d:\n%s", len(got), len(want.calls[0]), strings.Join(want.calls[0], "\n"))
	}
}

// Cases of the table in "One Kafka broker", docs/spot-api-architecture.md.

// Case d. Two gateways, one from the start of the log and one from a
// checkpoint, are at the end of the log after each Sync.
func TestGatewayReadsToTheEnd(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	a := r.gateway(0)
	a.serves()
	r.checkpoint(len(r.events) - 3)
	b := r.gateway(0)
	r.more(110) // a second has to begin after the start
	b.serves()
	for range 30 {
		r.more(3)
		a.isCurrent()
		b.isCurrent()
	}
	a.closed(0)
	b.closed(0)
}

// Cases a, b, c and i. What Kafka shows cannot be proven any more, so the
// gateway refuses at once and until it is restarted.
func TestOtherKafka(t *testing.T) {
	twoReplicas := func(m *kmsg.MetadataResponse) {
		for i := range m.Topics {
			m.Topics[i].Partitions[0].Replicas = []int32{m.Brokers[0].NodeID, 7}
		}
	}
	for name, change := range map[string]func(kmsg.Request, kmsg.Response) error{
		"a old leader": func(req kmsg.Request, resp kmsg.Response) error {
			lowerEnd(req, resp, 1)
			return metadata(twoReplicas)(req, resp)
		},
		"b two brokers": metadata(func(m *kmsg.MetadataResponse) {
			other := m.Brokers[0]
			other.NodeID++
			m.Brokers = append(m.Brokers, other)
		}),
		"b two replicas": metadata(twoReplicas),
		"c broker": metadata(func(m *kmsg.MetadataResponse) {
			m.Brokers[0].NodeID++
			for i := range m.Topics {
				m.Topics[i].Partitions[0].Replicas = []int32{m.Brokers[0].NodeID}
			}
		}),
		"c cluster": metadata(func(m *kmsg.MetadataResponse) { m.ClusterID = kmsg.StringPtr("other") }),
		"c topic":   metadata(func(m *kmsg.MetadataResponse) { m.Topics[0].TopicID[3]++ }),
		"i flush.messages": func(_ kmsg.Request, resp kmsg.Response) error {
			if c, ok := resp.(*kmsg.DescribeConfigsResponse); ok {
				c.Resources[1].Configs[len(c.Resources[1].Configs)-1].Value = kmsg.StringPtr("100")
			}
			return nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			g := r.gateway(0)
			g.serves()
			r.answer(change)
			if name[0] == 'i' { // it is read once per second
				g.refuses(kafkalog.ErrPlace)
			} else if err := g.Sync(t.Context()); !errors.Is(err, kafkalog.ErrPlace) {
				t.Fatalf("Sync = %v", err)
			}
			g.closed(1)
			r.answer(nil)
			r.more(5)
			time.Sleep(100 * time.Millisecond)
			if err := g.Sync(t.Context()); !errors.Is(err, kafkalog.ErrPlace) {
				t.Fatalf("after a good answer: %v", err)
			}
			g.closed(1)
			next := r.gateway(0)
			next.serves()
			next.isCurrent()
		})
	}
}

// Cases e and k. Without a complete answer nothing is proven, and the next one
// ends that.
func TestKafkaDoesNotAnswer(t *testing.T) {
	for name, change := range map[string]func(kmsg.Request, kmsg.Response) error{
		"e no answer": func(kmsg.Request, kmsg.Response) error {
			time.Sleep(kafkalog.AnswerTimeout)
			return context.DeadlineExceeded
		},
		"k no leader": metadata(func(m *kmsg.MetadataResponse) {
			m.Topics[0].Partitions[0].Leader = -1
			m.Topics[0].Partitions[0].ErrorCode = kerr.LeaderNotAvailable.Code
		}),
		"k no broker": metadata(func(m *kmsg.MetadataResponse) { m.Brokers = nil }),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			g := r.gateway(0)
			g.serves()
			r.answer(change)
			if err := g.Sync(t.Context()); err == nil {
				t.Fatal("Sync succeeds without an answer")
			}
			g.refuses(kafkalog.ErrNoAnswer)
			if _, _, _, err := g.Depth(g.Symbols()[0], 5); !errors.Is(err, kafkalog.ErrNoAnswer) {
				t.Fatalf("Depth = %v", err)
			}
			g.closed(1)
			r.answer(nil)
			g.serves()
			r.more(5)
			g.isCurrent()
			g.closed(1)
		})
	}
}

// Cases f and h. The records themselves say that they are not of this place
// or of no source, and the gateway does not wait for an age limit.
func TestRecordsOfAnotherLog(t *testing.T) {
	t.Run("f broker", func(t *testing.T) {
		t.Parallel()
		r := newRig(t)
		r.place.Broker++
		r.connect(r.engine, all)
		r.more(200)
		g := r.gateway(0)
		g.wait("the hello is refused", func() bool { return strings.Contains(fmt.Sprint(g.Err()), "the log was recorded at") })
		r.checkpoint(len(r.events) - 1)
		g = r.gateway(0)
		g.refuses(errCheckpoint)
	})
	t.Run("h no source", func(t *testing.T) {
		t.Parallel()
		r := newRig(t)
		r.checkpoint(len(r.events) - 1)
		r.more(200)
		running := r.gateway(0)
		running.serves()
		r.source = ""
		r.more(1)
		for _, g := range []*reader{running, r.gateway(0)} {
			g.wait("records without a source are refused", func() bool { return strings.Contains(fmt.Sprint(g.Err()), `the source is ""`) })
		}
		running.closed(1)
	})
}

// Case g and gateway rule 4. Kafka has lost records that the gateway has
// applied.
func TestKafkaLosesRecords(t *testing.T) {
	t.Run("the end is lower", func(t *testing.T) {
		t.Parallel()
		r := newRig(t)
		g := r.gateway(0)
		g.serves()
		g.isCurrent()
		r.answer(func(req kmsg.Request, resp kmsg.Response) error { lowerEnd(req, resp, 1); return nil })
		if err := g.Sync(t.Context()); !errors.Is(err, errLost) {
			t.Fatalf("Sync = %v", err)
		}
		r.answer(nil)
		time.Sleep(100 * time.Millisecond)
		g.refuses(errLost)
		g.closed(1)
	})
	t.Run("g another record at the offset", func(t *testing.T) {
		t.Parallel()
		r := newRig(t)
		g := r.gateway(0)
		g.serves()
		g.isCurrent()
		g.stop()
		other := *g.log.last
		other.Value = []byte("{}")
		g.log.last = &other
		calls, _ := g.heard()
		r.more(5)
		g.start()
		g.refuses(errLost)
		if now, closed := g.heard(); now != calls || closed != 1 {
			t.Fatalf("%d calls after the loss, streams closed %d times", now-calls, closed)
		}
	})
}

// Case j. After a restart of Kafka the newest record is not proven to be on
// the disk. The next one proves it.
func TestKafkaRestarts(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	g := r.gateway(0)
	g.serves()
	for i := range 3 {
		r.restartKafka()
		g.refuses(errOldRecord)
		g.closed(i + 1)
		r.more(1)
		g.serves()
		g.isCurrent()
	}
}

// Case l. A gateway stands still while Kafka restarts. It sends nothing of a
// record from before the restart, also over several connections.
func TestUnprovenRecordIsNotSent(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	g := r.gateway(0)
	g.serves()
	g.isCurrent()
	g.stop()
	calls, _ := g.heard()
	next := g.log.next
	r.more(5)
	r.restartKafka()
	g.start()
	for range 3 {
		g.refuses(errOldRecord)
		if now, _ := g.heard(); now != calls || g.log.next != next {
			t.Fatalf("%d calls for records that are not proven", now-calls)
		}
		r.conns.cut()
		time.Sleep(20 * time.Millisecond)
	}
	r.more(1)
	g.serves()
	g.isCurrent()
	g.closed(1)
}

// Case m. The end is compared with the position at the time of the question.
func TestRecordsArriveBeforeTheAnswer(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	g := r.gateway(0)
	g.serves()
	g.isCurrent()
	asked, passed := make(chan struct{}), make(chan struct{})
	var once sync.Once
	r.run(r.engine, 20)
	r.answer(func(req kmsg.Request, _ kmsg.Response) error {
		if req, ok := req.(*kmsg.ListOffsetsRequest); ok && req.Topics[0].Partitions[0].Timestamp == -1 {
			once.Do(func() { close(asked); <-passed }) // the end has been read
		}
		return nil
	})
	synced := make(chan error, 1)
	go func() { synced <- g.Sync(t.Context()) }()
	<-asked
	r.write()
	want := r.engine.Books["BTC-USD"].U
	g.wait("the new records are applied", func() bool {
		u, _, err := g.BBO(g.Symbols()[0])
		return err == nil && u == want
	})
	close(passed)
	if err := <-synced; err != nil {
		t.Fatal(err)
	}
	g.isCurrent()
	g.closed(0)
}

// A lost connection alone is no reason to refuse, and no update is missing or
// sent twice.
func TestConnectionIsLost(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	g := r.gateway(0)
	g.serves()
	for range 5 {
		r.conns.cut()
		r.more(3)
		g.serves()
		g.isCurrent()
	}
	g.feed.Lock()
	defer g.feed.Unlock()
	g.endBatches()
	checkOrder(t, g.tap, 1)
}

// Nobody hears of a record before the check has passed, wherever a gateway
// begins to read. Here the newest record is older than the last restart of
// Kafka until another one arrives. What a gateway has read over a connection
// that ends before that does not count.
func TestStartWaitsForTheCheck(t *testing.T) {
	for _, name := range []string{"whole log", "checkpoint", "again from a checkpoint"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			var g *reader
			offset, restored := -1, int64(0)
			if name != "whole log" {
				if name != "checkpoint" {
					g = r.gateway(0)
					g.serves()
					g.stop()
					r.more(20)
				}
				offset = len(r.events) - 1
				restored = r.at(offset).Marks.MaxID
				r.checkpoint(offset)
			}
			for range 3 { // each hello of the run has a higher last_id
				r.connect(r.engine, all)
				r.more(20)
			}
			r.restartKafka()
			first, closed := 0, 0
			if g == nil {
				g = r.gateway(0)
			} else {
				first, _ = g.heard()
				closed = 1
				r.deleteBefore(offset + 1)
				g.start()
			}
			for range 3 {
				g.refuses(errOldRecord)
				if calls, _ := g.heard(); calls != first || g.maxID() > restored {
					t.Fatalf("%d calls for records that are not proven, highest ID %d after %d", calls-first, g.maxID(), restored)
				}
				r.conns.cut()
				time.Sleep(20 * time.Millisecond)
			}
			r.more(110) // a second has to begin after the start
			g.serves()
			g.isCurrent()
			g.closed(closed)
			g.heardOnce(first, offset)
		})
	}
}

// polled counts the records of the log that clients have read.
type polled struct{ atomic.Int64 }

func (p *polled) OnFetchRecordUnbuffered(r *kgo.Record, polled bool) {
	if polled && r.Topic == kafkalog.DefaultTopic {
		p.Add(1)
	}
}

// A connection is lost when the gateway has read the whole log and waits for
// the first answer. It reads the log again.
func TestStartIsInterrupted(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	var read polled
	r.opts = append(r.opts, kgo.WithHooks(&read))
	var ends atomic.Int32
	r.answer(func(req kmsg.Request, _ kmsg.Response) error {
		if req, ok := req.(*kmsg.ListOffsetsRequest); ok && req.Topics[0].Partitions[0].Timestamp == -1 && ends.Add(1) == 2 {
			for deadline := time.Now().Add(10 * time.Second); read.Load() < int64(len(r.events)) && time.Now().Before(deadline); {
				time.Sleep(5 * time.Millisecond)
			}
			time.Sleep(20 * time.Millisecond) // the gateway takes what the client has read
			r.conns.cut()
		}
		return nil
	})
	g := r.gateway(0)
	g.serves()
	g.isCurrent()
	g.closed(0)
	g.heardOnce(0, -1)
	if n := int(read.Load()); n < 2*len(r.events) {
		t.Fatalf("the gateway has read %d records, want %d twice", n, len(r.events))
	}
}

// More records than may wait for the check follow the latest checkpoint, or
// there is none. The gateway waits for the next one.
func TestCheckpointIsFarBack(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.maxHeld = len(r.events) - 20
	r.gateway(0).refuses(errCheckpoint)
	r.checkpoint(5)
	g := r.gateway(0)
	g.refuses(errCheckpoint)
	offset := len(r.events) - 1
	r.checkpoint(offset)
	r.more(110)
	g.serves()
	g.isCurrent()
	g.heardOnce(0, offset)
}

// Kafka has deleted records that a gateway needs. It starts again from a
// checkpoint, and without a fitting one it answers nothing.
func TestGatewayIsBehind(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	g := r.gateway(0)
	g.serves()
	g.stop()
	r.more(50)
	old := len(r.events) - 1
	r.checkpoint(old)
	r.more(50)
	r.deleteBefore(old + 2) // the record after the checkpoint is gone
	g.start()
	g.refuses(errCheckpoint)
	g.closed(1)
	r.checkpoint(old + 1)
	r.more(110)
	g.serves()
	g.isCurrent()
	r.deleteBefore(len(r.events)) // everything that it has read: this is no loss
	r.conns.cut()
	r.more(1)
	g.isCurrent()
	g.closed(1)
}

// The age is the time since the log was seen to grow.
func TestAgeOfTheLog(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	g := r.gateway(3 * time.Second)
	g.refuses(ErrStale) // one question cannot show that the log grows
	for range 25 {
		r.more(1)
		time.Sleep(100 * time.Millisecond)
	}
	if err := g.Err(); err != nil {
		t.Fatalf("the log grows, but %v, age %v", err, g.Age())
	}
	stop := time.Now()
	g.wait("the data is too old", func() bool { g.prove(nil, time.Time{}); return errors.Is(g.Err(), ErrStale) })
	if d := time.Since(stop); d < 900*time.Millisecond || d > 3500*time.Millisecond {
		t.Fatalf("the data was too old %v after the last record", d)
	}
	g.closed(1)
}

// Many readers get the newest state while the log grows, and no ID that one
// of them sees goes back.
func TestConcurrentReaders(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	g := r.gateway(0)
	g.serves()
	ctx, cancel := context.WithCancel(t.Context())
	var readers sync.WaitGroup
	for range 8 {
		readers.Go(func() {
			var u, trade int64
			for ctx.Err() == nil {
				if err := g.Sync(t.Context()); err != nil {
					t.Error(err)
					return
				}
				for _, sym := range g.Symbols()[:1] {
					now, bids, asks, err := g.Depth(sym, 20)
					if err != nil || now < u || !slices.IsSortedFunc(bids, compareBids) || !slices.IsSortedFunc(asks, compareAsks) {
						t.Errorf("depth %d after %d, %v", now, u, err)
					}
					p, err := g.Trades(sym, Range{Limit: 5, FromID: -1, Start: -1, End: -1})
					if err != nil || p.Items[4].ID < trade {
						t.Errorf("trades %v after %d, %v", p.Items, trade, err)
						return
					}
					u, trade = now, p.Items[4].ID
				}
			}
		})
	}
	for range 40 {
		r.more(5)
	}
	cancel()
	readers.Wait()
	g.isCurrent()
	g.closed(0)
}

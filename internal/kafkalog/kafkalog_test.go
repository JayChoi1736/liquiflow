package kafkalog_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/bridge"
	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
)

func parse(t *testing.T, line string) feed.Event {
	t.Helper()
	ev, err := feed.Parse([]byte(line))
	if err != nil {
		t.Fatal(err)
	}
	return ev
}

func TestStateCheckpoint(t *testing.T) {
	st := kafkalog.NewState()
	apply := func(off int64, line string) { st.Apply(parse(t, line), off) }
	apply(0, `{"epoch":"e1","seq":5,"type":"hello","snapshot":true,"symbols":["A","B"]}`)
	apply(1, `{"epoch":"e1","seq":5,"type":"depth","sym":"B","snapshot":true}`)
	apply(2, `{"epoch":"e1","seq":6,"type":"order","sym":"A"}`)
	apply(3, `{"epoch":"e1","seq":7,"type":"bbo","sym":"A"}`)
	apply(4, `{"epoch":"e1","seq":8,"type":"trade","sym":"A"}`)
	cp := st.Checkpoint()
	var got []string
	for _, e := range cp.Events {
		got = append(got, string(e))
	}
	want := []string{
		`{"epoch":"e1","seq":5,"type":"hello","snapshot":true,"symbols":["A","B"]}`,
		`{"epoch":"e1","seq":7,"type":"bbo","sym":"A"}`,
		`{"epoch":"e1","seq":5,"type":"depth","sym":"B","snapshot":true}`,
	}
	if cp.Epoch != "e1" || cp.Offset != 4 || cp.Seq != 8 || fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("checkpoint = %+v\n%v", cp, got)
	}
	apply(5, `{"epoch":"e1","seq":8,"type":"disconnect","snapshot":true}`)
	if cp := st.Checkpoint(); cp.Offset != 5 || len(cp.Events) != 0 {
		t.Fatalf("after disconnect: %+v", cp)
	}
}

// fixture: a fake Kafka with a log written by a real Bridge.
type fixture struct {
	opts           []kgo.Opt
	epoch1, epoch2 string
}

func newFixture(t *testing.T) fixture {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	opts := []kgo.Opt{kgo.SeedBrokers(cluster.ListenAddrs()...)}
	prod, err := kgo.NewClient(append(opts, kgo.DefaultProduceTopic(kafkalog.DefaultTopic))...)
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := kafkalog.EnsureTopics(ctx, prod, kafkalog.DefaultTopic, kafkalog.DefaultCheckpointTopic); err != nil {
		t.Fatal(err)
	}

	b := &bridge.Bridge{Producer: prod}
	// Epoch 1: hello + snapshot at seq 10, live 11..30, then a disconnect.
	b.NewEpoch("")
	e1 := b.Epoch()
	b.Emit(parse(t, `{"seq":10,"type":"hello","snapshot":true,"symbols":["A"]}`))
	b.Emit(parse(t, `{"seq":10,"type":"bbo","sym":"A","snapshot":true}`))
	for seq := 11; seq <= 30; seq++ {
		typ := "trade"
		if seq%5 == 0 {
			typ = "bbo"
		}
		b.Emit(parse(t, fmt.Sprintf(`{"seq":%d,"type":"%s","sym":"A"}`, seq, typ)))
		if seq == 20 {
			if err := prod.Flush(ctx); err != nil {
				t.Fatal(err)
			}
			writeCheckpoint(t, ctx, prod, b) // as of seq 20
		}
	}
	b.Disconnect()
	// Epoch 2 (engine restarted): seq starts over.
	b.NewEpoch("")
	e2 := b.Epoch()
	b.Emit(parse(t, `{"seq":1,"type":"hello","snapshot":true,"symbols":["A"]}`))
	for seq := 2; seq <= 5; seq++ {
		b.Emit(parse(t, fmt.Sprintf(`{"seq":%d,"type":"trade","sym":"A"}`, seq)))
	}
	if err := prod.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	return fixture{opts: opts, epoch1: e1, epoch2: e2}
}

func writeCheckpoint(t *testing.T, ctx context.Context, prod *kgo.Client, b *bridge.Bridge) {
	t.Helper()
	cp, ok := b.Checkpoint()
	if !ok {
		t.Fatal("no checkpoint")
	}
	v, _ := json.Marshal(cp)
	if err := prod.ProduceSync(ctx, &kgo.Record{Topic: kafkalog.DefaultCheckpointTopic,
		Key: kafkalog.Key(kafkalog.DefaultTopic), Value: v}).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

func TestSourceRestoresCheckpointThenReads(t *testing.T) {
	fx := newFixture(t)
	var mu sync.Mutex
	var restored []string
	var restoredSeq uint64
	var log []string
	src := &kafkalog.Source{
		Opts: fx.opts, Topic: kafkalog.DefaultTopic, CheckpointTopic: kafkalog.DefaultCheckpointTopic,
		OnRestore: func(epoch string, seq uint64, events []feed.Event) {
			mu.Lock()
			defer mu.Unlock()
			restoredSeq = seq
			for _, ev := range events {
				restored = append(restored, fmt.Sprintf("%s/%s/%d", ev.Epoch, ev.Type, ev.Seq))
			}
		},
		OnDisconnect: func() { mu.Lock(); log = append(log, "disconnect"); mu.Unlock() },
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- src.Run(ctx, func(ev feed.Event) {
			mu.Lock()
			log = append(log, fmt.Sprintf("%s/%d", ev.Type, ev.Seq))
			mu.Unlock()
		})
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		n := len(log)
		mu.Unlock()
		if n >= 16 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
	mu.Lock()
	defer mu.Unlock()
	wantRestored := []string{fx.epoch1 + "/hello/10", fx.epoch1 + "/bbo/20"}
	if restoredSeq != 20 || fmt.Sprint(restored) != fmt.Sprint(wantRestored) {
		t.Fatalf("restored seq %d %v, want 20 %v", restoredSeq, restored, wantRestored)
	}
	// After the checkpoint (seq 20): 21..30, the disconnect, epoch 2.
	if len(log) != 16 || log[0] != "trade/21" || log[9] != "bbo/30" || log[10] != "disconnect" || log[11] != "hello/1" || log[15] != "trade/5" {
		t.Fatalf("events after checkpoint: %v", log)
	}
}

func TestArchiveOpen(t *testing.T) {
	fx := newFixture(t)
	a := &kafkalog.Archive{Opts: fx.opts, Topic: kafkalog.DefaultTopic}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	next := func(r *kafkalog.Reader) string {
		ev, err := r.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return fmt.Sprintf("%s/%s/%d", ev.Epoch, ev.Type, ev.Seq)
	}
	for _, tc := range []struct {
		epoch string
		after uint64
		want  string
	}{
		{fx.epoch1, 10, fx.epoch1 + "/trade/11"}, // right after the snapshot
		{fx.epoch1, 17, fx.epoch1 + "/trade/18"},
		{fx.epoch1, 29, fx.epoch1 + "/bbo/30"},
		{fx.epoch1, 30, fx.epoch2 + "/hello/1"}, // the marker reuses seq 30; the next epoch follows
		{fx.epoch2, 3, fx.epoch2 + "/trade/4"},
	} {
		r, err := a.Open(ctx, tc.epoch, tc.after)
		if err != nil {
			t.Fatalf("Open(%s, %d): %v", tc.epoch, tc.after, err)
		}
		if got := next(r); got != tc.want {
			t.Errorf("Open(%s, %d) first = %s, want %s", tc.epoch, tc.after, got, tc.want)
		}
		r.Close()
	}
	for _, tc := range []struct {
		epoch string
		after uint64
	}{
		{"0000000000000001", 5}, // older than anything retained
		{fx.epoch1 + "x", 5},    // unknown epoch between the two
		{fx.epoch1, 3},          // before the epoch's first retained event
		{fx.epoch1, 31},         // past the epoch's last event
		{fx.epoch2, 6},          // past the end of the log
	} {
		if _, err := a.Open(ctx, tc.epoch, tc.after); !errors.Is(err, kafkalog.ErrNotRetained) {
			t.Errorf("Open(%s, %d) err = %v, want ErrNotRetained", tc.epoch, tc.after, err)
		}
	}
}

func deleteBefore(t *testing.T, ctx context.Context, opts []kgo.Opt, offset int64) {
	t.Helper()
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	var os kadm.Offsets
	os.Add(kadm.Offset{Topic: kafkalog.DefaultTopic, Partition: 0, At: offset})
	res, err := kadm.NewClient(cl).DeleteRecords(ctx, os)
	if err == nil {
		err = res.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
}

// If retention removed the events right after the checkpoint, the gateway
// must not restore it (its state would miss those events): it stays unready
// for the rest of that epoch and syncs at the next epoch's hello.
func TestSourceRefusesCheckpointBeforeRetainedLog(t *testing.T) {
	fx := newFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	deleteBefore(t, ctx, fx.opts, 15) // the checkpoint is at offset 11
	var restored atomic.Int32
	var mu sync.Mutex
	var got []string
	src := &kafkalog.Source{
		Opts: fx.opts, Topic: kafkalog.DefaultTopic, CheckpointTopic: kafkalog.DefaultCheckpointTopic,
		OnRestore:     func(string, uint64, []feed.Event) { restored.Add(1) },
		RetryInterval: 20 * time.Millisecond,
	}
	runCtx, stop := context.WithTimeout(ctx, 500*time.Millisecond)
	defer stop()
	_ = src.Run(runCtx, func(ev feed.Event) {
		mu.Lock()
		got = append(got, fmt.Sprintf("%s/%s/%d", ev.Epoch, ev.Type, ev.Seq))
		mu.Unlock()
	})
	e2 := fx.epoch2
	want := []string{e2 + "/hello/1", e2 + "/trade/2", e2 + "/trade/3", e2 + "/trade/4", e2 + "/trade/5"}
	if restored.Load() != 0 || fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("restored %d times, emitted %v; want no restore and %v", restored.Load(), got, want)
	}
}

// rawLog is a fake Kafka whose events topic holds exactly the given lines.
func rawLog(t *testing.T, lines ...string) ([]kgo.Opt, *kgo.Client) {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	opts := []kgo.Opt{kgo.SeedBrokers(cluster.ListenAddrs()...)}
	prod, err := kgo.NewClient(append(opts, kgo.DefaultProduceTopic(kafkalog.DefaultTopic))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(prod.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := kafkalog.EnsureTopics(ctx, prod, kafkalog.DefaultTopic, kafkalog.DefaultCheckpointTopic); err != nil {
		t.Fatal(err)
	}
	produce(t, prod, lines...)
	return opts, prod
}

func produce(t *testing.T, prod *kgo.Client, lines ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, l := range lines {
		if err := prod.ProduceSync(ctx, &kgo.Record{Value: []byte(l)}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
}

// runSource runs a Source until stop is called, recording what it does.
type sourceRun struct {
	mu          sync.Mutex
	events      []string
	restores    int
	disconnects int
}

func (r *sourceRun) snapshot() ([]string, int, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.events...), r.restores, r.disconnects
}

func runSource(t *testing.T, opts []kgo.Opt) (*sourceRun, func()) {
	t.Helper()
	r := &sourceRun{}
	src := &kafkalog.Source{
		Opts: opts, Topic: kafkalog.DefaultTopic, CheckpointTopic: kafkalog.DefaultCheckpointTopic,
		OnRestore:     func(string, uint64, []feed.Event) { r.mu.Lock(); r.restores++; r.mu.Unlock() },
		OnDisconnect:  func() { r.mu.Lock(); r.disconnects++; r.mu.Unlock() },
		RetryInterval: 20 * time.Millisecond,
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = src.Run(ctx, func(ev feed.Event) {
			r.mu.Lock()
			r.events = append(r.events, fmt.Sprintf("%s/%d", ev.Type, ev.Seq))
			r.mu.Unlock()
		})
	}()
	return r, func() { cancel(); <-done }
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(3 * time.Second); !cond(); {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A seq gap inside an epoch (the bridge lost a record; Kafka offsets are
// still consecutive) drops gateway state before any later event is served.
func TestSourceStopsAtSeqGap(t *testing.T) {
	opts, _ := rawLog(t,
		`{"epoch":"e1","seq":1,"type":"hello","snapshot":true,"symbols":["A"]}`,
		`{"epoch":"e1","seq":2,"type":"trade","sym":"A"}`,
		`{"epoch":"e1","seq":3,"type":"trade","sym":"A"}`,
		`{"epoch":"e1","seq":5,"type":"trade","sym":"A"}`,
		`{"epoch":"e1","seq":6,"type":"trade","sym":"A"}`,
		`not json`,
	)
	r, stop := runSource(t, opts)
	defer stop()
	eventually(t, "the gap", func() bool { _, _, d := r.snapshot(); return d > 0 })
	time.Sleep(100 * time.Millisecond)
	events, _, disconnects := r.snapshot()
	if fmt.Sprint(events) != "[hello/1 trade/2 trade/3]" || disconnects != 1 {
		t.Fatalf("emitted %v with %d disconnects; want hello/1 trade/2 trade/3, then 1 disconnect", events, disconnects)
	}
}

// Started unsynced (no checkpoint, and the epoch's hello already deleted),
// the source restores a checkpoint written later instead of waiting for a
// hello that may never come.
func TestSourceRestoresCheckpointWrittenWhileUnsynced(t *testing.T) {
	states := captureStates(t)
	opts, prod := rawLog(t,
		`{"epoch":"e1","seq":1,"type":"hello","snapshot":true,"symbols":["A"]}`,
		`{"epoch":"e1","seq":2,"type":"trade","sym":"A"}`,
		`{"epoch":"e1","seq":3,"type":"trade","sym":"A"}`,
	)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	deleteBefore(t, ctx, opts, 1)
	r, stop := runSource(t, opts)
	defer stop()
	time.Sleep(100 * time.Millisecond)
	if events, restores, _ := r.snapshot(); len(events) != 0 || restores != 0 {
		t.Fatalf("emitted %v, restored %d times before any checkpoint", events, restores)
	}
	cp, _ := json.Marshal(kafkalog.Checkpoint{Epoch: "e1", Offset: 2, Seq: 3, Events: []json.RawMessage{
		json.RawMessage(`{"epoch":"e1","seq":1,"type":"hello","snapshot":true,"symbols":["A"]}`),
	}})
	if err := prod.ProduceSync(ctx, &kgo.Record{Topic: kafkalog.DefaultCheckpointTopic,
		Key: kafkalog.Key(kafkalog.DefaultTopic), Value: cp}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	produce(t, prod, `{"epoch":"e1","seq":4,"type":"trade","sym":"A"}`)
	eventually(t, "trade/4", func() bool { e, _, _ := r.snapshot(); return len(e) > 0 })
	if events, restores, _ := r.snapshot(); fmt.Sprint(events) != "[trade/4]" || restores != 1 {
		t.Fatalf("emitted %v after %d restores; want trade/4 after 1", events, restores)
	}
	if got := strings.Join(states(), " "); !strings.Contains(got, "ready/<nil>/checkpoint") {
		t.Fatalf("no ready-from-checkpoint state logged: %s", got)
	}
}

func TestLastEpoch(t *testing.T) {
	fx := newFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if got, err := kafkalog.LastEpoch(ctx, fx.opts, kafkalog.DefaultTopic); err != nil || got != fx.epoch2 {
		t.Fatalf("LastEpoch = %q, %v; want %q", got, err, fx.epoch2)
	}
}

// A reader whose next offset was deleted fails instead of jumping ahead.
func TestReaderFailsOnDeletedOffsets(t *testing.T) {
	fx := newFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	a := &kafkalog.Archive{Opts: fx.opts, Topic: kafkalog.DefaultTopic}
	deleteBefore(t, ctx, fx.opts, 15)
	if _, err := a.Open(ctx, fx.epoch1, 12); !errors.Is(err, kafkalog.ErrNotRetained) {
		t.Fatalf("Open after deletion: %v, want ErrNotRetained", err)
	}
}

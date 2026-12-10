package kafkalog_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
// must not restore it (its state would miss those events) and stays unready.
func TestSourceRefusesCheckpointBeforeRetainedLog(t *testing.T) {
	fx := newFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	deleteBefore(t, ctx, fx.opts, 15) // the checkpoint is at offset 11
	var restored, emitted atomic.Int32
	src := &kafkalog.Source{
		Opts: fx.opts, Topic: kafkalog.DefaultTopic, CheckpointTopic: kafkalog.DefaultCheckpointTopic,
		OnRestore:     func(string, uint64, []feed.Event) { restored.Add(1) },
		RetryInterval: 20 * time.Millisecond,
	}
	runCtx, stop := context.WithTimeout(ctx, 500*time.Millisecond)
	defer stop()
	_ = src.Run(runCtx, func(feed.Event) { emitted.Add(1) })
	if restored.Load() != 0 || emitted.Load() != 0 {
		t.Fatalf("restored %d times, emitted %d events from a broken log", restored.Load(), emitted.Load())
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

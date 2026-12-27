package kafkalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

func delayedTestRecord(at time.Time, offset int64, epoch string, seq uint64, kind, extra string) *kgo.Record {
	return &kgo.Record{Offset: offset, Value: fmt.Appendf(nil,
		`{"epoch":%q,"seq":%d,"type":%q,"ts":%d%s}`, epoch, seq, kind, at.UnixNano(), extra)}
}

func delayedTestRun(t *testing.T, v *delayedView, records ...*kgo.Record) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		for _, r := range records {
			if err := v.release(t.Context(), r); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	return done
}

type delayedCalls struct {
	mu     sync.Mutex
	events []string
}

func (c *delayedCalls) add(event string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, event)
}

func (c *delayedCalls) read() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.events)
}

func TestDelayedOrderAndAtomicRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		origin := time.Now()
		ms, delay := time.Millisecond, time.Second
		var calls delayedCalls
		s := &DelayedSource{Delay: delay, OnDisconnect: func() { calls.add("disconnected") }}
		s.OnRestore = func(epoch string, seq uint64, events []feed.Event) {
			calls.add(fmt.Sprintf("restore/%s/%d", epoch, seq))
			for _, ev := range events {
				calls.add(ev.Type + "/" + ev.Sym)
			}
		}
		v := delayedView{source: s, end: 12, emit: func(ev feed.Event) {
			calls.add(ev.Epoch + "/" + ev.Type)
		}}

		hello := delayedTestRecord(origin.Add(5*time.Nanosecond), 0, "e1", 1, feed.TypeHello, "")
		hello.Timestamp = origin.Add(time.Hour) // only the engine timestamp applies to valid data
		marker := &kgo.Record{Offset: 2, Timestamp: origin.Add(3 * ms), Value: []byte(`{"epoch":"e1","seq":2,"type":"disconnect"}`)}
		late := &kgo.Record{Offset: 10, Timestamp: origin.Add(6 * ms), Value: marker.Value}
		done := delayedTestRun(t, &v, hello,
			delayedTestRecord(origin.Add(2*ms), 1, "e1", 2, feed.TypeTrade, ""), marker,
			delayedTestRecord(origin.Add(3*ms), 3, "e2", 20, feed.TypeHello, `,"snapshot":true,"symbols":["A","B"]`),
			delayedTestRecord(origin.Add(3*ms), 4, "e2", 20, feed.TypeDepth, `,"snapshot":true,"sym":"A"`),
			delayedTestRecord(origin.Add(3*ms), 5, "e2", 20, feed.TypeBBO, `,"snapshot":true,"sym":"A"`),
			delayedTestRecord(origin.Add(4*ms), 6, "e2", 20, feed.TypeBook, `,"snapshot":true,"sym":"B"`),
			delayedTestRecord(origin.Add(4*ms), 7, "e2", 20, feed.TypeDepth, `,"snapshot":true,"sym":"B"`),
			delayedTestRecord(origin.Add(4*ms), 8, "e2", 20, feed.TypeDepth, `,"snapshot":true,"sym":"B"`),
			delayedTestRecord(origin.Add(5*ms), 9, "e2", 20, feed.TypeBBO, `,"snapshot":true,"sym":"B"`), late,
			delayedTestRecord(origin.Add(5*ms), 11, "e2", 21, feed.TypeTrade, ""),
		)
		check := func(at time.Duration, lag int64, want ...string) {
			t.Helper()
			time.Sleep(time.Until(origin.Add(at)))
			synctest.Wait()
			if got := calls.read(); !slices.Equal(got, want) {
				t.Fatalf("at %v: callbacks = %v, want %v", at, got, want)
			}
			if n, ok := s.Lag(); (lag >= 0) != ok || ok && n != lag {
				t.Fatalf("at %v: Lag = (%d,%v), want %d (-1 if unknown)", at, n, ok, lag)
			}
		}
		check(delay+4*time.Nanosecond, -1)
		check(delay+5*time.Nanosecond, 0, "e1/hello")
		check(delay+2*ms, 0, "e1/hello", "e1/trade")
		check(delay+4*ms-1, 1, "e1/hello", "e1/trade")
		check(delay+4*ms, -1, "e1/hello", "e1/trade", "disconnected")
		check(delay+5*ms-1, -1, "e1/hello", "e1/trade", "disconnected")
		restored := []string{"e1/hello", "e1/trade", "disconnected", "restore/e2/20", "hello/", "depth/A", "bbo/A", "depth/B", "bbo/B"}
		check(delay+5*ms, 0, restored...)
		check(delay+7*ms, 2, append(restored, "e2/trade")...)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

func TestDelayedGapsAndMissingTimestampFailClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls delayedCalls
		s := &DelayedSource{Delay: time.Second, OnDisconnect: func() { calls.add("disconnected") }}
		v := delayedView{source: s, emit: func(ev feed.Event) { calls.add(ev.Epoch + "/" + ev.Type) }}
		check := func(want ...string) {
			t.Helper()
			synctest.Wait()
			if got := calls.read(); !slices.Equal(got, want) {
				t.Fatalf("callbacks = %v, want %v", got, want)
			}
		}
		old := time.Now().Add(-time.Minute)
		if err := <-delayedTestRun(t, &v, delayedTestRecord(old, 0, "e1", 1, feed.TypeHello, "")); err != nil {
			t.Fatal(err)
		}
		done := delayedTestRun(t, &v,
			delayedTestRecord(time.Now(), 1, "e1", 3, feed.TypeTrade, ""), // seq 2 missing
			delayedTestRecord(old, 2, "e1", 4, feed.TypeTrade, ""),
			delayedTestRecord(old, 3, "e2", 0, feed.TypeHello, ""),
			delayedTestRecord(old, 5, "e2", 1, feed.TypeTrade, ""), // offset 4 missing
			delayedTestRecord(old, 6, "e3", 0, feed.TypeHello, ""),
			&kgo.Record{Offset: 7, Timestamp: old, Value: []byte(`{"epoch":"e3","seq":1,"type":"trade"}`)},
			delayedTestRecord(old, 8, "e3", 2, feed.TypeTrade, ""),
		)
		time.Sleep(time.Second - 1)
		check("e1/hello")
		time.Sleep(1)
		check("e1/hello", "disconnected", "e2/hello")
		time.Sleep(time.Second - 1)
		check("e1/hello", "disconnected", "e2/hello")
		time.Sleep(1)
		check("e1/hello", "disconnected", "e2/hello", "disconnected", "e3/hello")
		time.Sleep(time.Second - 1)
		check("e1/hello", "disconnected", "e2/hello", "disconnected", "e3/hello")
		time.Sleep(1)
		check("e1/hello", "disconnected", "e2/hello", "disconnected", "e3/hello", "disconnected")
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

func TestDelayedCheckpointWaitsForAllClocks(t *testing.T) {
	for _, clock := range []string{"marks", "checkpoint event", "anchor"} {
		t.Run(clock, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				now, late := time.Now(), time.Now().Add(5*time.Millisecond)
				marks, quote, anchor := now, now, now
				switch clock {
				case "marks":
					marks = late
				case "checkpoint event":
					quote = late
				case "anchor":
					anchor = late
				}
				cp := Checkpoint{Epoch: "e1", Seq: 3, Offset: 10, Marks: Marks{MaxTime: marks.UnixNano()}, Events: []json.RawMessage{
					delayedTestRecord(now, 0, "e1", 1, feed.TypeHello, `,"snapshot":true,"symbols":["A"]`).Value,
					delayedTestRecord(quote, 0, "e1", 2, feed.TypeDepth, `,"sym":"A"`).Value,
				}}
				if incomplete := prepareDelayedCheckpoint(cp); incomplete != nil {
					t.Fatal("checkpoint without BBO accepted a snapshot hello")
				}
				cp.Events = append(cp.Events, delayedTestRecord(quote, 0, "e1", 3, feed.TypeBBO, `,"sym":"A"`).Value)
				candidate := prepareDelayedCheckpoint(cp)
				if candidate == nil {
					t.Fatal("complete checkpoint rejected")
				}
				var calls delayedCalls
				s := &DelayedSource{Delay: time.Second, OnRestore: func(epoch string, seq uint64, events []feed.Event) {
					calls.add(fmt.Sprintf("%s/%d/%d", epoch, seq, len(events)))
				}}
				v := delayedView{source: s, next: 9, end: 11, checkpoint: candidate, emit: func(feed.Event) {
					t.Error("partial epoch was published")
				}}
				done := delayedTestRun(t, &v,
					delayedTestRecord(now, 9, "e1", 2, feed.TypeTrade, ""),
					delayedTestRecord(anchor, 10, "e1", 3, feed.TypeHeartbeat, ""),
				)
				time.Sleep(time.Second + 5*time.Millisecond - 1)
				synctest.Wait()
				if got := calls.read(); len(got) != 0 {
					t.Fatalf("checkpoint restored early: %v", got)
				}
				time.Sleep(1)
				synctest.Wait()
				if got := calls.read(); !slices.Equal(got, []string{"e1/3/3"}) {
					t.Fatalf("checkpoint restore = %v", got)
				}
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

func TestDelayedBootReadsRetainedEpochBeforeFutureCheckpoint(t *testing.T) {
	ctx, opts, prod := delayedKafka(t)
	now := time.Now()
	old := now.Add(-time.Hour)
	future := now.Add(time.Hour)
	futureHello := delayedTestRecord(future, 3, "e2", 0, feed.TypeHello, "")
	delayedProduce(t, ctx, opts, prod, Checkpoint{Epoch: "e2", Offset: 3, Marks: Marks{MaxTime: future.UnixNano()},
		Events: []json.RawMessage{futureHello.Value}},
		delayedTestRecord(old, 0, "e0", 7, feed.TypeTrade, ""), // orphaned prefix
		delayedTestRecord(old, 1, "e1", 0, feed.TypeHello, ""),
		delayedTestRecord(old, 2, "e1", 1, feed.TypeBBO, `,"sym":"A"`), futureHello)
	assertDelayedKafkaStart(t, ctx, opts, "restore/e1/1/2")
}

func TestDelayedRetainedAnchorRestoresCheckpoint(t *testing.T) {
	ctx, opts, prod := delayedKafka(t)
	old := time.Now().Add(-time.Hour)
	hello := delayedTestRecord(old, 0, "e1", 1, feed.TypeHello, `,"snapshot":true,"symbols":["A"]`)
	depth := delayedTestRecord(old, 1, "e1", 1, feed.TypeDepth, `,"snapshot":true,"sym":"A"`)
	bbo := delayedTestRecord(old, 2, "e1", 1, feed.TypeBBO, `,"snapshot":true,"sym":"A"`)
	delayedProduce(t, ctx, opts, prod, Checkpoint{Epoch: "e1", Seq: 1, Offset: 2, Marks: Marks{MaxTime: old.UnixNano()},
		Events: []json.RawMessage{hello.Value, depth.Value, bbo.Value}}, hello, depth, bbo,
		delayedTestRecord(old, 3, "e1", 2, feed.TypeTrade, ""))
	var offsets kadm.Offsets
	offsets.AddOffset(DefaultTopic, Partition, 2, -1)
	res, err := kadm.NewClient(prod).DeleteRecords(ctx, offsets)
	if err != nil || res.Error() != nil {
		t.Fatalf("delete the hello and depth: %v %v", err, res.Error())
	}
	assertDelayedKafkaStart(t, ctx, opts, "restore/e1/2/3")
}

func delayedKafka(t *testing.T) (context.Context, []kgo.Opt, *kgo.Client) {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	opts := []kgo.Opt{kgo.SeedBrokers(cluster.ListenAddrs()...)}
	prod, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(prod.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	if err := EnsureTopics(ctx, prod, DefaultTopic, DefaultCheckpointTopic); err != nil {
		t.Fatal(err)
	}
	return ctx, opts, prod
}

func delayedProduce(t *testing.T, ctx context.Context, opts []kgo.Opt, prod *kgo.Client, checkpoint Checkpoint, records ...*kgo.Record) {
	t.Helper()
	for _, r := range records {
		r.Topic = DefaultTopic
	}
	id, err := topicID(ctx, opts, DefaultTopic)
	if err != nil {
		t.Fatal(err)
	}
	checkpoint.Place.Topic = id
	cp, err := json.Marshal(checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	records = append(records, &kgo.Record{Topic: DefaultCheckpointTopic, Key: Key(DefaultTopic), Value: cp})
	if err := prod.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

func assertDelayedKafkaStart(t *testing.T, ctx context.Context, opts []kgo.Opt, wantEvents ...string) {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	got := make(chan string, 8)
	s := &DelayedSource{Opts: opts, Topic: DefaultTopic, CheckpointTopic: DefaultCheckpointTopic, Delay: time.Second,
		OnRestore: func(epoch string, seq uint64, events []feed.Event) {
			got <- fmt.Sprintf("restore/%s/%d/%d", epoch, seq, len(events))
		}}
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx, func(ev feed.Event) { got <- ev.Type + "/" + ev.Epoch }) }()
	for _, want := range wantEvents {
		select {
		case event := <-got:
			if event != want {
				t.Fatalf("boot callback = %s, want %s", event, want)
			}
		case err := <-done:
			t.Fatalf("Run exited before %s: %v", want, err)
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", want, ctx.Err())
		}
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v, want context canceled", err)
	}
	if event := len(got); event != 0 {
		t.Fatalf("%d unexpected callbacks after old epoch", event)
	}
}

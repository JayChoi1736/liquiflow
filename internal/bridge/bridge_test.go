package bridge

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

func TestStamp(t *testing.T) {
	for in, want := range map[string]string{
		`{"seq":1,"type":"hello"}`: `{"epoch":"ab","seq":1,"type":"hello"}`,
		`{}`:                       `{"epoch":"ab"}`,
		`not json`:                 `not json`,
	} {
		if got := string(Stamp([]byte(in), "ab")); got != want {
			t.Errorf("Stamp(%s) = %s, want %s", in, got, want)
		}
	}
}

func parse(t *testing.T, line string) feed.Event {
	t.Helper()
	ev, err := feed.Parse([]byte(line))
	if err != nil {
		t.Fatal(err)
	}
	return ev
}

// Events reach Kafka in order, keyed by symbol, stamped with the epoch of
// the connection they arrived on.
func TestBridgeProducesInOrderWithEpochs(t *testing.T) {
	const topic = "md.events"
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	producer, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.DefaultProduceTopic(topic))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	b := &Bridge{Producer: producer}
	const prev = "7fffffffffffff00" // a later epoch from an earlier bridge process
	b.NewEpoch(prev)
	first := b.Epoch()
	b.Emit(parse(t, `{"seq":1,"type":"hello","symbols":["A"]}`))
	b.Emit(parse(t, `{"seq":2,"ts":5,"type":"trade","sym":"A","px":100,"qty":3}`))
	b.Disconnect()
	b.NewEpoch("") // engine reconnect
	second := b.Epoch()
	b.Emit(parse(t, `{"seq":1,"type":"hello","symbols":["A"]}`))
	b.Emit(parse(t, `{"seq":1,"type":"bbo","sym":"A","bid":null,"ask":null,"snapshot":true}`))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := producer.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if produced, failed := b.Stats(); produced != 5 || failed != 0 {
		t.Fatalf("stats produced=%d failed=%d", produced, failed)
	}
	if !(prev < first && first < second) || len(first) != 16 {
		t.Fatalf("epochs must increase as fixed-width hex: %q, %q, %q", prev, first, second)
	}
	cp, ok := b.Checkpoint()
	if !ok || cp.Epoch != second || cp.Offset != 4 || cp.Seq != 1 || len(cp.Events) != 2 {
		t.Fatalf("checkpoint = %+v, %v", cp, ok)
	}
	if _, ok := b.Checkpoint(); ok {
		t.Fatal("unchanged state must not produce a second checkpoint")
	}

	consumer, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	var got []*kgo.Record
	for len(got) < 5 && ctx.Err() == nil {
		fetches := consumer.PollFetches(ctx)
		fetches.EachRecord(func(r *kgo.Record) { got = append(got, r) })
	}
	if len(got) != 5 {
		t.Fatalf("consumed %d records", len(got))
	}
	want := []struct {
		epoch, key string
		seq        uint64
	}{{first, "", 1}, {first, "A", 2}, {first, "", 2}, {second, "", 1}, {second, "A", 1}} // marker reuses seq 2
	for i, r := range got {
		var v struct {
			Epoch string `json:"epoch"`
			Seq   uint64 `json:"seq"`
		}
		if err := json.Unmarshal(r.Value, &v); err != nil {
			t.Fatalf("record %d: %v: %s", i, err, r.Value)
		}
		if v.Epoch != want[i].epoch || v.Seq != want[i].seq || string(r.Key) != want[i].key {
			t.Errorf("record %d = epoch %s seq %d key %q, want %+v", i, v.Epoch, v.Seq, r.Key, want[i])
		}
	}
}

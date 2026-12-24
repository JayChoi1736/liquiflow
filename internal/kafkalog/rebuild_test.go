package kafkalog

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

// The offset of a checkpoint says nothing about another topic, also when the
// present log is long enough to have a record there. The bridge then reads the
// whole log, so an engine that would repeat its IDs stays refused.
func TestRebuildUsesOnlyACheckpointOfItsTopic(t *testing.T) {
	present := feed.Place{Cluster: "cluster", Broker: 1, Topic: feed.TopicID{1}} // see broker
	another := feed.Place{Cluster: "cluster", Broker: 1, Topic: feed.TopicID{9}}
	old, whole := Marks{"old", 1000, 100}, Marks{"current", 2001, 202}
	for name, tc := range map[string]struct {
		cp    *Checkpoint
		stale bool
		want  Marks
		epoch string
	}{
		"no checkpoint": {nil, false, whole, "200"},
		"this topic": {&Checkpoint{Offset: 1, Seq: 2, Epoch: "200", Marks: Marks{"current", 2001, 201}, Place: present},
			false, whole, "200"},
		"another topic":                   {&Checkpoint{Offset: 1, Epoch: "100", Marks: old, Place: another, Source: "k1"}, true, whole, "200"},
		"another topic, no source":        {&Checkpoint{Offset: 1, Epoch: "100", Marks: old, Place: another}, true, whole, "200"},
		"another topic, same length":      {&Checkpoint{Offset: 2, Epoch: "100", Marks: old, Place: another}, true, whole, "200"},
		"another topic with higher marks": {&Checkpoint{Offset: 1, Epoch: "300", Marks: Marks{"old", 5000, 900}, Place: another}, true, Marks{"old", 5000, 900}, "300"},
		"no topic, as from an old bridge": {&Checkpoint{Offset: 1, Epoch: "100"}, true, whole, "200"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cluster, err := kfake.NewCluster(kfake.NumBrokers(1))
			if err != nil {
				t.Fatal(err)
			}
			defer cluster.Close()
			opts := []kgo.Opt{kgo.SeedBrokers(cluster.ListenAddrs()...)}
			cl, err := kgo.NewClient(opts...)
			if err != nil {
				t.Fatal(err)
			}
			defer cl.Close()
			if err := EnsureTopics(ctx, cl, "e", "c"); err != nil {
				t.Fatal(err)
			}
			var recs []*kgo.Record
			for _, line := range []string{
				`{"epoch":"200","seq":1,"ts":200,"type":"hello","symbols":["A"],"run":"current","id_base":2000,"last_id":2000}`,
				`{"epoch":"200","seq":2,"ts":201,"type":"trade","sym":"A","tid":2001,"aid":2001}`,
				`{"epoch":"200","seq":3,"ts":202,"type":"heartbeat"}`,
			} {
				recs = append(recs, &kgo.Record{Topic: "e", Value: []byte(line)})
			}
			if tc.cp != nil {
				value, _ := json.Marshal(tc.cp)
				recs = append(recs, &kgo.Record{Topic: "c", Key: Key("e"), Value: value})
			}
			if err := cl.ProduceSync(ctx, recs...).FirstErr(); err != nil {
				t.Fatal(err)
			}
			check := &Check{Topic: "e", CheckpointTopic: "c"}
			check.Use(&broker{end: 3, flush: "1"})

			s, _, stale, err := Rebuild(ctx, opts, check, 0)
			if err != nil {
				t.Fatal(err)
			}
			if s.Marks() != tc.want || s.Offset() != 2 || s.Epoch() != tc.epoch || stale != tc.stale {
				t.Errorf("%+v at offset %d, epoch %s, stale %v; want %+v at 2, %s, %v",
					s.Marks(), s.Offset(), s.Epoch(), stale, tc.want, tc.epoch, tc.stale)
			}
			if err := s.Check(feed.Hello{Run: "next", IDBase: 1500, LastID: 1500, Time: 1000}); err == nil {
				t.Error("a run that begins below trade 2001 was accepted")
			}
			s.LoseSource() // as the bridge does before it replaces the checkpoint
			if cp := s.Checkpoint(); cp.Place != present || cp.Epoch != tc.epoch || cp.Marks != tc.want {
				t.Errorf("the next checkpoint has %+v, epoch %s and %+v", cp.Place, cp.Epoch, cp.Marks)
			}
		})
	}
}

// Package kafkalog reads and writes the market-data event log in Kafka.
//
// lfbridge writes every engine event to one partition of the events topic,
// stamped with an epoch (see internal/bridge). Within that partition,
// records are ordered by (epoch, seq): epochs are fixed-width hex of a
// strictly increasing start time, and seq never decreases within an epoch
// (snapshot events and disconnect markers reuse the current seq). That order
// is what lets the archive find a cursor by binary search.
//
// Because a gateway reading from offset 0 would replay days of events to
// rebuild its book cache, lfbridge also writes checkpoints to a compacted
// topic: the state of a reader (hello, latest depth, bbo and full book per
// symbol) as of an events offset. A gateway restores the latest checkpoint
// and reads on from the next offset.
package kafkalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

// Default topic names.
const (
	DefaultTopic           = "md.events"
	DefaultCheckpointTopic = "md.checkpoints"
)

// Partition is the only events partition: one partition keeps the engine's
// total order, which the cursor (epoch, seq) depends on.
const Partition int32 = 0

// Key is the checkpoint record key for an events topic.
func Key(topic string) []byte { return []byte(topic + "/" + strconv.Itoa(int(Partition))) }

// EnsureTopics creates the events topic (one partition) and the compacted
// checkpoint topic if they do not exist, each with one replica (see Check),
// and checks that the events topic has one partition.
func EnsureTopics(ctx context.Context, cl *kgo.Client, events, checkpoints string) error {
	adm := kadm.NewClient(cl)
	compact := "compact"
	for _, t := range []struct {
		name string
		cfg  map[string]*string
	}{{events, nil}, {checkpoints, map[string]*string{"cleanup.policy": &compact}}} {
		if _, err := adm.CreateTopic(ctx, 1, 1, t.cfg, t.name); err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("create topic %s: %w", t.name, err)
		}
	}
	details, err := adm.ListTopics(ctx, events)
	if err != nil {
		return err
	}
	if d, ok := details[events]; ok && len(d.Partitions) != 1 {
		return fmt.Errorf("topic %s has %d partitions; the event log needs exactly 1", events, len(d.Partitions))
	}
	return nil
}

// LatestCheckpoint reads the checkpoint topic to its end and returns the
// last checkpoint for events. ok is false if there is none.
func LatestCheckpoint(ctx context.Context, opts []kgo.Opt, topic, events string) (cp Checkpoint, ok bool, err error) {
	start, end, err := bounds(ctx, opts, topic)
	if err != nil || end <= start {
		return cp, false, err
	}
	cl, err := kgo.NewClient(append(opts, kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
		topic: {Partition: kgo.NewOffset().At(start)},
	}))...)
	if err != nil {
		return cp, false, err
	}
	defer cl.Close()
	key := string(Key(events))
	for {
		fetches := cl.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			return cp, false, err
		}
		var done bool
		fetches.EachRecord(func(r *kgo.Record) {
			if string(r.Key) == key {
				var c Checkpoint
				if json.Unmarshal(r.Value, &c) == nil {
					cp, ok = c, true
				}
			}
			done = done || r.Offset >= end-1
		})
		if done {
			return cp, ok, nil
		}
	}
}

// topicID returns the ID that Kafka shows for topic, zero if it does not exist.
func topicID(ctx context.Context, opts []kgo.Opt, topic string) (feed.TopicID, error) {
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return feed.TopicID{}, err
	}
	defer cl.Close()
	topics, err := kadm.NewClient(cl).ListTopics(ctx, topic)
	if err != nil {
		return feed.TopicID{}, err
	}
	t := topics[topic]
	if errors.Is(t.Err, kerr.UnknownTopicOrPartition) {
		return feed.TopicID{}, nil
	}
	return feed.TopicID(t.ID), t.Err
}

// bounds returns the log start offset and high watermark of the partition.
func bounds(ctx context.Context, opts []kgo.Opt, topic string) (start, end int64, err error) {
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return 0, 0, err
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	starts, err := adm.ListStartOffsets(ctx, topic)
	if err != nil {
		return 0, 0, err
	}
	ends, err := adm.ListEndOffsets(ctx, topic)
	if err != nil {
		return 0, 0, err
	}
	s, ok1 := starts.Lookup(topic, Partition)
	e, ok2 := ends.Lookup(topic, Partition)
	if !ok1 || !ok2 {
		return 0, 0, nil // topic does not exist yet
	}
	if s.Err != nil {
		if errors.Is(s.Err, kerr.UnknownTopicOrPartition) {
			return 0, 0, nil
		}
		return 0, 0, s.Err
	}
	if e.Err != nil {
		return 0, 0, e.Err
	}
	return s.Offset, e.Offset, nil
}

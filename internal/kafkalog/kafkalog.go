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
// topic: the cached state (hello, latest depth and bbo per symbol) as of an
// events offset. A gateway restores the latest checkpoint and reads on from
// the next offset.
package kafkalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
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

// Checkpoint is the gateway cache as of an events offset.
type Checkpoint struct {
	Epoch string `json:"epoch"`
	// Offset is the events offset of the last event applied, -1 for none.
	Offset int64 `json:"offset"`
	// Seq is the hub seq after that event (last live seq, or hello's).
	Seq uint64 `json:"seq"`
	// Events are hello, then depth and bbo per symbol, as stamped JSON.
	// Empty while the bridge is disconnected from the engine.
	Events []json.RawMessage `json:"events"`
}

// Key is the checkpoint record key for an events topic.
func Key(topic string) []byte { return []byte(topic + "/" + strconv.Itoa(int(Partition))) }

// State follows the event log and produces checkpoints. Apply must be
// called in log order.
type State struct {
	epoch  string
	offset int64
	seq    uint64
	hello  json.RawMessage
	books  map[string]*[2]json.RawMessage // depth, bbo
}

// NewState returns an empty state (no event applied).
func NewState() *State { return &State{offset: -1, books: map[string]*[2]json.RawMessage{}} }

// Offset returns the offset of the last applied event, -1 if none.
func (s *State) Offset() int64 { return s.offset }

// Apply updates the state with ev, read at offset. ev.Raw must be the
// stamped record value.
func (s *State) Apply(ev feed.Event, offset int64) {
	s.offset = offset
	switch ev.Type {
	case feed.TypeHello:
		s.epoch, s.seq, s.hello = ev.Epoch, ev.Seq, ev.Raw
		s.books = map[string]*[2]json.RawMessage{}
		return
	case feed.TypeDisconnect:
		s.epoch, s.hello = ev.Epoch, nil
		s.books = map[string]*[2]json.RawMessage{}
		return
	}
	if s.hello == nil {
		return
	}
	if !ev.Snapshot {
		s.seq = ev.Seq
	}
	switch ev.Type {
	case feed.TypeDepth, feed.TypeBBO:
		b := s.books[ev.Sym]
		if b == nil {
			b = new([2]json.RawMessage)
			s.books[ev.Sym] = b
		}
		if ev.Type == feed.TypeDepth {
			b[0] = ev.Raw
		} else {
			b[1] = ev.Raw
		}
	}
}

// Checkpoint returns a copy of the current state.
func (s *State) Checkpoint() Checkpoint {
	cp := Checkpoint{Epoch: s.epoch, Offset: s.offset, Seq: s.seq, Events: []json.RawMessage{}}
	if s.hello == nil {
		return cp
	}
	cp.Events = append(cp.Events, s.hello)
	syms := make([]string, 0, len(s.books))
	for sym := range s.books {
		syms = append(syms, sym)
	}
	sort.Strings(syms)
	for _, sym := range syms {
		for _, raw := range s.books[sym] {
			if raw != nil {
				cp.Events = append(cp.Events, raw)
			}
		}
	}
	return cp
}

// Parse decodes the checkpoint's events.
func (cp Checkpoint) Parse() ([]feed.Event, error) {
	out := make([]feed.Event, 0, len(cp.Events))
	for _, raw := range cp.Events {
		ev, err := feed.Parse(raw)
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, nil
}

// EnsureTopics creates the events topic (one partition) and the compacted
// checkpoint topic if they do not exist, with the broker's default
// replication factor, and checks that the events topic has one partition.
func EnsureTopics(ctx context.Context, cl *kgo.Client, events, checkpoints string) error {
	adm := kadm.NewClient(cl)
	compact := "compact"
	for _, t := range []struct {
		name string
		cfg  map[string]*string
	}{{events, nil}, {checkpoints, map[string]*string{"cleanup.policy": &compact}}} {
		if _, err := adm.CreateTopic(ctx, 1, -1, t.cfg, t.name); err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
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

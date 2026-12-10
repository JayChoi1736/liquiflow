package kafkalog

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

// Source feeds a gateway from the event log instead of the engine socket:
// it restores the latest checkpoint, then reads every event after it.
type Source struct {
	Opts            []kgo.Opt // at least kgo.SeedBrokers
	Topic           string
	CheckpointTopic string
	// OnRestore receives the checkpoint state before any event is emitted.
	OnRestore func(epoch string, seq uint64, events []feed.Event)
	// OnDisconnect is called for a bridge disconnect marker: the engine is
	// unreachable until the next hello.
	OnDisconnect func()
}

// Run blocks until ctx is cancelled.
func (s *Source) Run(ctx context.Context, emit func(feed.Event)) error {
	from, err := s.restore(ctx)
	if err != nil {
		return err
	}
	cl, err := kgo.NewClient(append(s.Opts,
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{s.Topic: {Partition: kgo.NewOffset().At(from)}}),
		// Retention may have removed from: start at the oldest event left.
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)...)
	if err != nil {
		return err
	}
	defer cl.Close()
	slog.Info("reading event log", "topic", s.Topic, "from_offset", from)
	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		fetches.EachError(func(t string, p int32, err error) {
			if !errors.Is(err, context.Canceled) {
				slog.Warn("event log fetch error", "topic", t, "err", err)
			}
		})
		fetches.EachRecord(func(r *kgo.Record) {
			ev, err := feed.Parse(r.Value)
			if err != nil {
				slog.Warn("skipping malformed event", "offset", r.Offset, "err", err)
				return
			}
			if ev.Type == feed.TypeDisconnect {
				if s.OnDisconnect != nil {
					s.OnDisconnect()
				}
				return
			}
			emit(ev)
		})
	}
}

// restore applies the latest checkpoint and returns the offset to read from.
// It retries until Kafka answers or ctx ends.
func (s *Source) restore(ctx context.Context) (int64, error) {
	for backoff := 250 * time.Millisecond; ; backoff = min(backoff*2, 5*time.Second) {
		cp, ok, err := LatestCheckpoint(ctx, s.Opts, s.CheckpointTopic, s.Topic)
		if err == nil {
			if !ok {
				slog.Info("no checkpoint; reading the event log from its start")
				return 0, nil
			}
			events, err := cp.Parse()
			if err != nil {
				return 0, err
			}
			if s.OnRestore != nil {
				s.OnRestore(cp.Epoch, cp.Seq, events)
			}
			slog.Info("restored checkpoint", "epoch", cp.Epoch, "seq", cp.Seq, "offset", cp.Offset, "events", len(events))
			return cp.Offset + 1, nil
		}
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		slog.Warn("reading checkpoint failed; retrying", "err", err, "in", backoff)
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(backoff):
		}
	}
}

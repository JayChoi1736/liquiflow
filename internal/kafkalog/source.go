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
//
// The gateway never serves state the log cannot vouch for: a checkpoint is
// only restored if the log still holds the event right after it, and if
// offsets ever skip while reading (retention overtook the reader), the
// source resets the gateway and restores again from a newer checkpoint.
type Source struct {
	Opts            []kgo.Opt // at least kgo.SeedBrokers
	Topic           string
	CheckpointTopic string
	// OnRestore receives the checkpoint state before any event is emitted.
	OnRestore func(epoch string, seq uint64, events []feed.Event)
	// OnDisconnect is called when cached state must be dropped: a bridge
	// disconnect marker (the engine is unreachable until the next hello),
	// or a gap in the log.
	OnDisconnect func()
	// RetryInterval is how often to look for a usable checkpoint (default 1s).
	RetryInterval time.Duration
}

var errGap = errors.New("event log offsets skipped")

// Run blocks until ctx is cancelled.
func (s *Source) Run(ctx context.Context, emit func(feed.Event)) error {
	for {
		from, synced, err := s.restore(ctx)
		if err != nil {
			return err
		}
		err = s.read(ctx, from, synced, emit)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		slog.Error("event log reader stopped; resetting and restoring again", "err", err)
		s.disconnect()
	}
}

func (s *Source) disconnect() {
	if s.OnDisconnect != nil {
		s.OnDisconnect()
	}
}

// read emits events from offset from until ctx ends or offsets skip. Until
// synced (state restored, or a hello seen), events are not emitted.
func (s *Source) read(ctx context.Context, from int64, synced bool, emit func(feed.Event)) error {
	cl, err := kgo.NewClient(append(s.Opts,
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{s.Topic: {Partition: kgo.NewOffset().At(from)}}),
		// If retention removes our position, continue at the oldest event:
		// the offset check below then reports the gap.
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)...)
	if err != nil {
		return err
	}
	defer cl.Close()
	slog.Info("reading event log", "topic", s.Topic, "from_offset", from, "synced", synced)
	next := from
	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		fetches.EachError(func(t string, p int32, err error) {
			slog.Warn("event log fetch error", "topic", t, "err", err)
		})
		var gap error
		fetches.EachRecord(func(r *kgo.Record) {
			if gap != nil {
				return
			}
			if r.Offset != next {
				gap = errGap
				slog.Error("event log gap", "expected_offset", next, "offset", r.Offset)
				return
			}
			next++
			ev, err := feed.Parse(r.Value)
			if err != nil {
				slog.Warn("skipping malformed event", "offset", r.Offset, "err", err)
				return
			}
			switch {
			case ev.Type == feed.TypeDisconnect:
				synced = false
				s.disconnect()
			case ev.Type == feed.TypeHello:
				synced = true
				emit(ev)
			case synced:
				emit(ev)
			}
		})
		if gap != nil {
			return gap
		}
	}
}

// restore applies the newest usable checkpoint and returns the offset to
// read from. A checkpoint is usable if the log still holds the event after
// it; until one is, the gateway stays unready and restore keeps looking
// (the bridge writes a new one every few seconds). Without any checkpoint
// it reads the log from its start, unsynced until the next hello.
func (s *Source) restore(ctx context.Context) (from int64, synced bool, err error) {
	retry := s.RetryInterval
	if retry <= 0 {
		retry = time.Second
	}
	for {
		from, synced, ok, err := s.tryRestore(ctx)
		if err == nil && ok {
			return from, synced, nil
		}
		if ctx.Err() != nil {
			return 0, false, ctx.Err()
		}
		if err != nil {
			slog.Warn("reading checkpoint failed; retrying", "err", err, "in", retry)
		}
		select {
		case <-ctx.Done():
			return 0, false, ctx.Err()
		case <-time.After(retry):
		}
	}
}

func (s *Source) tryRestore(ctx context.Context) (from int64, synced, ok bool, err error) {
	start, end, err := bounds(ctx, s.Opts, s.Topic)
	if err != nil {
		return 0, false, false, err
	}
	cp, found, err := LatestCheckpoint(ctx, s.Opts, s.CheckpointTopic, s.Topic)
	if err != nil {
		return 0, false, false, err
	}
	if !found {
		slog.Info("no checkpoint; reading the event log from its start, unsynced until a hello", "start", start)
		return start, false, true, nil
	}
	if next := cp.Offset + 1; next < start || next > end {
		slog.Warn("checkpoint does not continue the retained log; waiting for a newer one",
			"checkpoint_offset", cp.Offset, "log_start", start, "log_end", end)
		return 0, false, false, nil
	}
	events, err := cp.Parse()
	if err != nil {
		return 0, false, false, err
	}
	if s.OnRestore != nil {
		s.OnRestore(cp.Epoch, cp.Seq, events)
	}
	synced = len(events) > 0 && events[0].Type == feed.TypeHello
	slog.Info("restored checkpoint", "epoch", cp.Epoch, "seq", cp.Seq, "offset", cp.Offset, "events", len(events), "synced", synced)
	return cp.Offset + 1, synced, true, nil
}

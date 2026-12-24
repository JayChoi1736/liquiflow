package kafkalog

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

// Source feeds a gateway from the event log instead of the engine socket:
// it restores the latest checkpoint, then reads every event after it.
//
// The gateway never serves state the log cannot vouch for. Events reach
// emit only while the source is synced: after a restored checkpoint or a
// hello, and only while offsets are consecutive and each event continues
// the current epoch's seq. On a disconnect marker, a gap or a malformed
// event the source calls OnDisconnect and stops emitting until it syncs
// again, from the next hello or from a checkpoint written after the point
// where it lost sync, whichever comes first.
type Source struct {
	Opts            []kgo.Opt // at least kgo.SeedBrokers
	Topic           string
	CheckpointTopic string
	// OnRestore receives checkpoint state before the events after it.
	OnRestore func(epoch string, seq uint64, events []feed.Event)
	// OnDisconnect is called when cached state must be dropped: a bridge
	// disconnect marker (the engine is unreachable until the next hello),
	// or a gap in the log.
	OnDisconnect func()
	// RetryInterval is how often to look for a usable checkpoint while
	// unsynced (default 1s).
	RetryInterval time.Duration

	lag atomic.Int64 // consumer lag + 1; 0 until the first fetch reports a high watermark
}

// Lag returns how many records of the events partition the source has not
// read yet: the high watermark of the latest fetch minus the next offset to
// read. ok is false until a fetch has reported a high watermark.
func (s *Source) Lag() (records int64, ok bool) {
	v := s.lag.Load()
	return v - 1, v > 0
}

// consumerLag is highWatermark - next, or -1 if the watermark is unknown.
// It is never negative: a watermark behind the reader (stale fetch metadata)
// means nothing is waiting.
func consumerLag(highWatermark, next int64) int64 {
	if highWatermark < 0 {
		return -1
	}
	return max(0, highWatermark-next)
}

// position is where reading resumes and what the source knows there.
type position struct {
	from   int64  // next offset to read
	synced bool   // state is complete as of from-1
	epoch  string // of the newest hello
	seq    uint64 // when synced: current seq
	lostAt int64  // when unsynced: a checkpoint must cover offsets below this
}

// kindDisconnect is the err_kind of a bridge disconnect marker.
const kindDisconnect = "disconnect_marker"

// Run blocks until ctx is cancelled.
func (s *Source) Run(ctx context.Context, emit func(feed.Event)) error {
	pos, err := s.start(ctx)
	if err != nil {
		return err
	}
	for {
		// read returns when it must restart elsewhere (after a restore).
		if pos, err = s.read(ctx, pos, emit); err != nil {
			return err
		}
	}
}

func (s *Source) retry() time.Duration {
	if s.RetryInterval > 0 {
		return s.RetryInterval
	}
	return time.Second
}

func (s *Source) disconnect() {
	if s.OnDisconnect != nil {
		s.OnDisconnect()
	}
}

// start finds where to begin: after the latest checkpoint if the log still
// continues it, else at the log start, unsynced. A checkpoint without a
// hello also counts, because nothing before it helps: the source reads on
// from there and waits for the next hello.
func (s *Source) start(ctx context.Context) (position, error) {
	for attempt := 1; ; attempt++ {
		pos, ok, err := s.tryRestore(ctx, 0)
		if err == nil && !ok {
			feed.LogState(ctx, slog.LevelInfo, feed.ModeKafka, feed.StateUnready, "topic", s.Topic,
				"err_kind", "no_checkpoint", "reason", "no usable checkpoint; reading the event log until a hello or checkpoint",
				"offset", pos.from)
		}
		if err == nil {
			return pos, nil
		}
		if ctx.Err() != nil {
			return position{}, ctx.Err()
		}
		feed.LogState(ctx, slog.LevelWarn, feed.ModeKafka, feed.StateRetrying, "topic", s.Topic,
			"attempt", attempt, "backoff", s.retry(), "reason", "reading event log bounds or checkpoint failed", "err", err)
		select {
		case <-ctx.Done():
			return position{}, ctx.Err()
		case <-time.After(s.retry()):
		}
	}
}

// tryRestore restores the latest checkpoint if it has a hello, does not name
// another topic, the log still holds the event after it, and it covers every
// offset below lostAt (where sync was lost). ok is false if there is no such
// checkpoint; pos is then where a source without state begins.
func (s *Source) tryRestore(ctx context.Context, lostAt int64) (pos position, ok bool, err error) {
	// The checkpoint first: what it covers is then below the end.
	cp, found, err := LatestCheckpoint(ctx, s.Opts, s.CheckpointTopic, s.Topic)
	if err != nil {
		return position{}, false, err
	}
	start, end, err := bounds(ctx, s.Opts, s.Topic)
	if err != nil {
		return position{}, false, err
	}
	next := cp.Offset + 1
	usable := found && next >= start && next <= end && next >= lostAt
	if usable && cp.Place.Topic != (feed.TopicID{}) { // an older bridge names none
		present, err := topicID(ctx, s.Opts, s.Topic)
		if err != nil {
			return position{}, false, err
		}
		usable = cp.Place.Topic == present
	}
	if !usable {
		return position{from: start, lostAt: start}, false, nil
	}
	events, err := cp.Parse()
	if err != nil {
		return position{}, false, err
	}
	if len(events) == 0 || events[0].Type != feed.TypeHello {
		return position{from: next, epoch: cp.Epoch, lostAt: next}, false, nil // the bridge was disconnected
	}
	if s.OnRestore != nil {
		s.OnRestore(cp.Epoch, cp.Seq, events)
	}
	feed.LogState(ctx, slog.LevelInfo, feed.ModeKafka, feed.StateReady, "topic", s.Topic,
		"source", "checkpoint", "epoch", cp.Epoch, "seq", cp.Seq, "offset", cp.Offset, "events", len(events))
	return position{from: next, synced: true, epoch: cp.Epoch, seq: cp.Seq}, true, nil
}

// read emits events from pos.from until ctx ends (error) or a checkpoint
// is restored while unsynced (the position to continue from).
func (s *Source) read(ctx context.Context, pos position, emit func(feed.Event)) (position, error) {
	cl, err := kgo.NewClient(append(s.Opts,
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{s.Topic: {Partition: kgo.NewOffset().At(pos.from)}}),
		// If retention removes our position, continue at the oldest event:
		// the offset check below then reports the gap.
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)...)
	if err != nil {
		return pos, err
	}
	defer cl.Close()
	feed.LogState(ctx, slog.LevelInfo, feed.ModeKafka, feed.StateConnected, "topic", s.Topic,
		"offset", pos.from, "synced", pos.synced)

	// lose drops gateway state; kind is the err_kind token for why.
	lose := func(offset int64, kind, why string, args ...any) {
		if pos.synced {
			level := slog.LevelError
			if kind == kindDisconnect {
				level = slog.LevelInfo // normal: the bridge reconnects with a new epoch
			}
			feed.LogState(ctx, level, feed.ModeKafka, feed.StateUnready,
				append([]any{"topic", s.Topic, "err_kind", kind, "reason", why, "offset", offset}, args...)...)
			s.disconnect()
		}
		pos.synced = false
		pos.lostAt = max(pos.lostAt, offset+1)
	}
	lastCheck := time.Now()
	fetchFails, restoreFails := 0, 0
	for {
		pctx, cancel := ctx, context.CancelFunc(func() {})
		if !pos.synced {
			pctx, cancel = context.WithTimeout(ctx, s.retry())
		}
		fetches := cl.PollFetches(pctx)
		cancel()
		if ctx.Err() != nil {
			return pos, ctx.Err()
		}
		fetches.EachError(func(t string, p int32, err error) {
			if pctx.Err() == nil {
				fetchFails++
				feed.LogState(ctx, slog.LevelWarn, feed.ModeKafka, feed.StateRetrying, "topic", t,
					"attempt", fetchFails, "reason", "event log fetch failed", "err", err)
			}
		})
		fetches.EachRecord(func(r *kgo.Record) {
			fetchFails = 0
			if r.Offset != pos.from {
				lose(r.Offset, "offset_gap", "offsets skipped", "expected_offset", pos.from)
			}
			pos.from = r.Offset + 1
			ev, err := ParseRecord(r)
			if err != nil {
				lose(r.Offset, "malformed", "malformed event", "err", err.Error())
				return
			}
			switch {
			case ev.Epoch < pos.epoch:
				return // written late by an earlier bridge; counts for nobody
			case ev.Type == feed.TypeDisconnect:
				lose(r.Offset, kindDisconnect, "bridge disconnected from the engine")
				return
			case ev.Type == feed.TypeHello:
				if !pos.synced {
					feed.LogState(ctx, slog.LevelInfo, feed.ModeKafka, feed.StateReady, "topic", s.Topic,
						"source", "hello", "epoch", ev.Epoch, "seq", ev.Seq, "offset", r.Offset)
				}
				pos.synced, pos.epoch, pos.seq = true, ev.Epoch, ev.Seq
			case !pos.synced:
				return
			case ev.Epoch != pos.epoch:
				lose(r.Offset, "epoch_changed", "epoch changed without a hello", "epoch", ev.Epoch)
				return
			case ev.Snapshot:
				// Snapshot events after a hello reuse its seq.
				if ev.Seq != pos.seq {
					lose(r.Offset, "snapshot_seq", "snapshot seq mismatch", "seq", ev.Seq, "want", pos.seq)
					return
				}
			case ev.Seq != pos.seq+1:
				lose(r.Offset, "seq_gap", "seq gap", "seq", ev.Seq, "want", pos.seq+1)
				return
			default:
				pos.seq = ev.Seq
			}
			emit(ev)
		})
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if p.Err == nil && p.Partition == Partition {
				if l := consumerLag(p.HighWatermark, pos.from); l >= 0 {
					s.lag.Store(l + 1)
				}
			}
		})
		if !pos.synced && time.Since(lastCheck) >= s.retry() {
			lastCheck = time.Now()
			next, ok, err := s.tryRestore(ctx, pos.lostAt)
			if err == nil {
				restoreFails = 0
			} else if ctx.Err() == nil {
				restoreFails++
				feed.LogState(ctx, slog.LevelWarn, feed.ModeKafka, feed.StateRetrying, "topic", s.Topic,
					"attempt", restoreFails, "backoff", s.retry(), "reason", "reading checkpoint failed", "err", err)
			}
			if ok {
				return next, nil
			}
		}
	}
}

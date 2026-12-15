package kafkalog

import (
	"context"
	"log/slog"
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
}

// position is where reading resumes and what the source knows there.
type position struct {
	from   int64  // next offset to read
	synced bool   // state is complete as of from-1
	epoch  string // when synced: current epoch and seq
	seq    uint64
	lostAt int64 // when unsynced: a checkpoint must cover offsets below this
}

const reasonDisconnect = "bridge disconnected from the engine"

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
// continues it, else at the log start, unsynced.
func (s *Source) start(ctx context.Context) (position, error) {
	for {
		start, _, err := bounds(ctx, s.Opts, s.Topic)
		if err == nil {
			var pos position
			var ok bool
			if pos, ok, err = s.tryRestore(ctx, start); err == nil {
				if !ok {
					slog.Info("no usable checkpoint; reading the event log from its start, unsynced until a hello or checkpoint", "start", start)
					pos = position{from: start, lostAt: start}
				}
				return pos, nil
			}
		}
		if ctx.Err() != nil {
			return position{}, ctx.Err()
		}
		slog.Warn("reading event log bounds or checkpoint failed; retrying", "err", err)
		select {
		case <-ctx.Done():
			return position{}, ctx.Err()
		case <-time.After(s.retry()):
		}
	}
}

// tryRestore restores the latest checkpoint if it has a hello, the log
// still holds the event after it, and it covers every offset below lostAt
// (where sync was lost). ok is false if there is no such checkpoint.
func (s *Source) tryRestore(ctx context.Context, lostAt int64) (pos position, ok bool, err error) {
	start, end, err := bounds(ctx, s.Opts, s.Topic)
	if err != nil {
		return position{}, false, err
	}
	cp, found, err := LatestCheckpoint(ctx, s.Opts, s.CheckpointTopic, s.Topic)
	if err != nil || !found {
		return position{}, false, err
	}
	next := cp.Offset + 1
	if next < start || next > end || next < lostAt {
		return position{}, false, nil
	}
	events, err := cp.Parse()
	if err != nil {
		return position{}, false, err
	}
	if len(events) == 0 || events[0].Type != feed.TypeHello {
		return position{}, false, nil // the bridge was disconnected
	}
	if s.OnRestore != nil {
		s.OnRestore(cp.Epoch, cp.Seq, events)
	}
	slog.Info("restored checkpoint", "epoch", cp.Epoch, "seq", cp.Seq, "offset", cp.Offset, "events", len(events))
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
	slog.Info("reading event log", "topic", s.Topic, "from_offset", pos.from, "synced", pos.synced)

	lose := func(offset int64, why string, args ...any) {
		if pos.synced {
			level := slog.LevelError
			if why == reasonDisconnect {
				level = slog.LevelInfo // normal: the bridge reconnects with a new epoch
			}
			slog.Log(ctx, level, "gateway unready until the next hello or checkpoint",
				append([]any{"reason", why, "offset", offset}, args...)...)
			s.disconnect()
		}
		pos.synced = false
		pos.lostAt = max(pos.lostAt, offset+1)
	}
	lastCheck := time.Now()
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
				slog.Warn("event log fetch error", "topic", t, "err", err)
			}
		})
		fetches.EachRecord(func(r *kgo.Record) {
			if r.Offset != pos.from {
				lose(r.Offset, "offsets skipped", "expected_offset", pos.from)
			}
			pos.from = r.Offset + 1
			ev, err := feed.Parse(r.Value)
			if err != nil {
				lose(r.Offset, "malformed event", "err", err)
				return
			}
			switch {
			case ev.Type == feed.TypeDisconnect:
				lose(r.Offset, reasonDisconnect)
				return
			case ev.Type == feed.TypeHello:
				pos.synced, pos.epoch, pos.seq = true, ev.Epoch, ev.Seq
			case !pos.synced:
				return
			case ev.Epoch != pos.epoch:
				lose(r.Offset, "epoch changed without a hello", "epoch", ev.Epoch)
				return
			case ev.Snapshot:
				// Snapshot events after a hello reuse its seq.
				if ev.Seq != pos.seq {
					lose(r.Offset, "snapshot seq mismatch", "seq", ev.Seq, "want", pos.seq)
					return
				}
			case ev.Seq != pos.seq+1:
				lose(r.Offset, "seq gap", "seq", ev.Seq, "want", pos.seq+1)
				return
			default:
				pos.seq = ev.Seq
			}
			emit(ev)
		})
		if !pos.synced && time.Since(lastCheck) >= s.retry() {
			lastCheck = time.Now()
			next, ok, err := s.tryRestore(ctx, pos.lostAt)
			if err != nil && ctx.Err() == nil {
				slog.Warn("reading checkpoint failed", "err", err)
			}
			if ok {
				return next, nil
			}
		}
	}
}

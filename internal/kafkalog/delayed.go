package kafkalog

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

// DelayedSource follows one Kafka partition in offset order. Kafka holds
// the backlog; the source waits on one record at a time. Use one Run per
// source and share the resulting feed among subscribers.
type DelayedSource struct {
	Opts                   []kgo.Opt
	Topic, CheckpointTopic string
	Delay                  time.Duration
	// OnRestore replaces state atomically for snapshot hellos and checkpoints.
	// Without it neither can make the feed ready. Epochs are original log epochs.
	OnRestore    func(epoch string, seq uint64, events []feed.Event)
	OnDisconnect func()

	released atomic.Int64 // Unix nanoseconds of the latest released state; zero while unready
}

// Lag is the age beyond the configured delay, measured from published data.
func (s *DelayedSource) Lag() (milliseconds int64, ok bool) {
	ts := s.released.Load()
	if ts == 0 {
		return 0, false
	}
	return max(0, time.Since(time.Unix(0, ts).Add(s.Delay)).Milliseconds()), true
}

const delayedRetry = time.Second

// delayedView owns all mutable playback state. next advances only when an
// offset has matured and its effect (if any) has reached the view.
type delayedView struct {
	source *DelayedSource
	emit   func(feed.Event)
	next   int64
	end    int64
	id     feed.TopicID

	epoch, closedEpoch string
	seq                uint64
	ready              bool
	stage              *delayedSnapshot
	boot               *delayedBootstrap

	anchor     delayedAnchor
	checkpoint *delayedCheckpoint
	lastLookup time.Time
}

type delayedAnchor struct {
	offset int64
	epoch  string
	seq    uint64
}

type delayedCheckpoint struct {
	delayedAnchor
	time   time.Time
	events []feed.Event
}

type delayedSnapshot struct {
	events  []feed.Event // hello followed by the depth and BBO records, in log order
	missing map[string]uint8
	left    int
}

type delayedBootstrap struct {
	hello  feed.Event
	quotes map[delayedQuote]feed.Event
}

type delayedQuote struct{ symbol, kind string }

// Run stops on cancellation or invalid client configuration. Broker errors
// are retried without silently skipping missing offsets.
func (s *DelayedSource) Run(ctx context.Context, emit func(feed.Event)) error {
	if s.Delay < 0 || s.Topic == "" || emit == nil {
		return errors.New("delayed Kafka source requires a topic, non-negative delay and emit callback")
	}
	s.released.Store(0)
	v := delayedView{source: s, emit: emit, next: -1, end: -1, anchor: delayedAnchor{offset: -1}}
	if s.OnRestore != nil {
		v.boot = &delayedBootstrap{}
	}
	for ctx.Err() == nil {
		id, start, end, err := s.delayedBounds(ctx)
		if err == nil {
			if v.next < 0 || v.id != id || v.next < start || v.next > end {
				if v.id != id {
					v.epoch, v.closedEpoch = "", ""
				}
				v.next, v.anchor, v.checkpoint = start, delayedAnchor{offset: -1}, nil
				v.lastLookup = time.Time{}
			}
			v.id, v.end = id, end
			cl, clientErr := kgo.NewClient(append(slices.Clone(s.Opts),
				kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{s.Topic: {Partition: kgo.NewOffset().At(v.next)}}),
				kgo.ConsumeResetOffset(kgo.NoResetOffset()),
				kgo.MaxConcurrentFetches(1), kgo.FetchMaxBytes(1<<20), kgo.FetchMaxPartitionBytes(1<<20),
			)...)
			if clientErr != nil {
				return clientErr
			}
			err = v.read(ctx, cl)
			cl.Close()
		}
		if ctx.Err() != nil {
			break
		}
		feed.LogState(ctx, slog.LevelWarn, feed.ModeKafka, feed.StateRetrying,
			"topic", s.Topic, "source", "delayed", "offset", v.next, "err", err)
		// A fetch failure or an out-of-range offset has no event clock.
		// Keep the already-delayed view until the observed fault is due.
		if v.ready || v.stage != nil || errors.Is(archiveFetchError(err), ErrNotRetained) {
			if err := waitDelayed(ctx, time.Now().Add(s.Delay)); err != nil {
				return err
			}
			v.lose()
		}
		if err := waitDelayed(ctx, time.Now().Add(delayedRetry)); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (s *DelayedSource) delayedBounds(ctx context.Context) (feed.TopicID, int64, int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*delayedRetry)
	defer cancel()
	id, err := topicID(ctx, s.Opts, s.Topic)
	if err != nil {
		return id, 0, 0, err
	}
	start, end, err := bounds(ctx, s.Opts, s.Topic)
	return id, start, end, err
}

func (v *delayedView) read(ctx context.Context, cl *kgo.Client) error {
	for {
		// Retry checkpoint lookup while idle and unready. In particular the
		// bridge can write a checkpoint after we consumed its final record.
		pctx, cancel := ctx, context.CancelFunc(func() {})
		if !v.ready && v.checkpoint == nil && v.source.CheckpointTopic != "" {
			pctx, cancel = context.WithTimeout(ctx, delayedRetry)
		}
		fetches := cl.PollRecords(pctx, 1)
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(firstErr(fetches), context.DeadlineExceeded) {
			v.lookupCheckpoint(ctx)
			if err := v.restoreCheckpoint(ctx); err != nil {
				return err
			}
			continue
		}
		if err := v.releaseFetch(ctx, fetches); err != nil {
			return err
		}
	}
}

func (v *delayedView) releaseFetch(ctx context.Context, fetches kgo.Fetches) error {
	if id := fetchedTopicID(fetches, v.source.Topic); id != (feed.TopicID{}) && id != v.id {
		return ErrNotRetained
	}
	if err := firstErr(fetches); err != nil {
		return err
	}
	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if p.Topic == v.source.Topic && p.Partition == Partition {
			v.end = p.HighWatermark
		}
	})
	for iter := fetches.RecordIter(); !iter.Done(); {
		if err := v.release(ctx, iter.Next()); err != nil {
			return err
		}
	}
	return nil
}

func (v *delayedView) lose() {
	if v.boot != nil {
		*v.boot = delayedBootstrap{}
	} else if v.ready && v.source.OnDisconnect != nil {
		v.source.OnDisconnect()
	}
	v.source.released.Store(0)
	v.ready, v.stage = false, nil
}

func (v *delayedView) release(ctx context.Context, r *kgo.Record) error {
	ev, err := ParseRecord(r)
	when, valid := delayedRecordTime(r, ev, err)
	gap := r.Offset != v.next
	if gap {
		// We don't know the time of a missing record. Use the time we saw
		// the gap as a conservative fence, even if the next event is old.
		when = laterTime(when, time.Now())
	}
	if !v.ready && (!valid || ev.Type != feed.TypeHello) {
		v.lookupCheckpoint(ctx)
		if err := v.restoreCheckpoint(ctx); err != nil {
			return err
		}
	}
	due := when.Add(v.source.Delay)
	if due.After(time.Now()) {
		v.finishBootstrap()
	}
	if err := waitDelayed(ctx, due); err != nil {
		return err
	}
	if gap {
		v.lose()
		if r.Offset < v.next {
			return ErrNotRetained
		}
	}
	v.anchor = delayedAnchor{offset: r.Offset}
	if valid {
		if ev.Type != feed.TypeDisconnect {
			v.anchor.epoch, v.anchor.seq = ev.Epoch, ev.Seq
		}
		v.apply(ev)
	} else if ev.Epoch == "" || ev.Epoch >= v.epoch {
		v.lose()
	}
	if err := v.restoreCheckpoint(ctx); err != nil {
		return err
	}
	v.next = r.Offset + 1
	if v.next >= v.end {
		v.finishBootstrap()
	}
	return nil
}

func delayedRecordTime(r *kgo.Record, ev feed.Event, parseErr error) (time.Time, bool) {
	if parseErr == nil && delayedEventOK(ev) && ev.Type != feed.TypeDisconnect {
		return time.Unix(0, ev.Time), true
	}
	// Kafka stores milliseconds. Treat the end of that millisecond as
	// the timestamp of the legacy marker (or the malformed record).
	when := time.Now()
	if !r.Timestamp.IsZero() && r.Timestamp.UnixMilli() >= 0 {
		when = time.UnixMilli(r.Timestamp.UnixMilli()).Add(time.Millisecond)
	}
	if parseErr != nil {
		// A bad header or envelope can still carry a usable time fence.
		var stamp struct {
			Time int64 `json:"ts"`
		}
		if json.Unmarshal(r.Value, &stamp) == nil {
			ev.Time = stamp.Time
		}
	}
	marker := parseErr == nil && ev.Type == feed.TypeDisconnect && ev.Epoch != ""
	if ev.Time > 0 {
		when = laterTime(when, time.Unix(0, ev.Time))
	} else if !marker {
		// Missing data time is not proof that the change is already due.
		when = laterTime(when, time.Now())
	}
	return when, marker
}

func delayedEventOK(ev feed.Event) bool {
	if ev.Time <= 0 || ev.Epoch == "" {
		return false
	}
	switch ev.Type {
	case feed.TypeHello:
		_, err := feed.ParseHello(ev.Raw)
		return err == nil
	case feed.TypeDepth, feed.TypeBBO:
		return ev.Sym != ""
	case feed.TypeBook:
		return ev.Snapshot
	case feed.TypeOrder, feed.TypeTrade, feed.TypeLevel, feed.TypeHeartbeat:
		return !ev.Snapshot
	}
	return false
}

func waitDelayed(ctx context.Context, when time.Time) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		d := time.Until(when)
		if d <= 0 {
			return nil
		}
		t := time.NewTimer(d)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}

func laterTime(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

func (v *delayedView) apply(ev feed.Event) {
	switch {
	case ev.Epoch < v.epoch:
		return
	case ev.Type == feed.TypeDisconnect:
		v.epoch, v.closedEpoch = ev.Epoch, ev.Epoch
		v.lose()
		return
	case ev.Type == feed.TypeHello:
		if ev.Epoch == v.epoch {
			return // the bridge assigns every hello a new epoch
		}
		v.epoch, v.seq = ev.Epoch, ev.Seq
		if !ev.Snapshot {
			v.stage, v.ready = nil, true
			v.publish(ev)
			return
		}
		v.lose()
		if v.source.OnRestore != nil {
			v.stage = newDelayedSnapshot(ev)
			v.finishSnapshot()
		}
		return
	case ev.Epoch != v.epoch:
		v.epoch = ev.Epoch
		v.lose() // epoch change without a hello
		return
	case !v.ready && v.stage == nil:
		return
	}
	if ev.Snapshot {
		if ev.Seq != v.seq {
			v.lose()
		} else if v.stage != nil {
			v.stage.add(ev)
			v.finishSnapshot()
		}
		return
	}
	if v.stage != nil || ev.Seq != v.seq+1 {
		v.lose()
		return
	}
	v.seq = ev.Seq
	v.publish(ev)
}

func (v *delayedView) publish(ev feed.Event) {
	if v.boot != nil {
		switch ev.Type {
		case feed.TypeHello:
			v.boot.hello, v.boot.quotes = ev, make(map[delayedQuote]feed.Event)
		case feed.TypeDepth, feed.TypeBBO:
			v.boot.quotes[delayedQuote{ev.Sym, ev.Type}] = ev
		}
	} else {
		v.emit(ev)
	}
	v.source.released.Store(max(v.source.released.Load(), ev.Time))
}

func (v *delayedView) restore(events []feed.Event) {
	if v.boot != nil {
		for _, ev := range events {
			v.publish(ev)
		}
		return
	}
	v.source.OnRestore(v.epoch, v.seq, events)
	for _, ev := range events {
		v.source.released.Store(max(v.source.released.Load(), ev.Time))
	}
}

// Do not advertise an intermediate point in the log during startup.
func (v *delayedView) finishBootstrap() {
	if v.boot == nil {
		return
	}
	boot := v.boot
	v.boot = nil
	if v.ready {
		events := make([]feed.Event, 0, 1+len(boot.quotes))
		events = append(events, boot.hello)
		for _, ev := range boot.quotes {
			events = append(events, ev)
		}
		v.restore(events)
	}
}

func newDelayedSnapshot(hello feed.Event) *delayedSnapshot {
	s := &delayedSnapshot{events: []feed.Event{hello}, missing: make(map[string]uint8, len(hello.Symbols))}
	for _, sym := range hello.Symbols {
		s.missing[sym] = 3 // depth (1) and BBO (2)
	}
	s.left = 2 * len(s.missing)
	return s
}

func (s *delayedSnapshot) add(ev feed.Event) {
	var bit uint8
	switch ev.Type {
	case feed.TypeDepth:
		bit = 1
	case feed.TypeBBO:
		bit = 2
	default:
		return // book is internal and not needed by the client view
	}
	if s.missing[ev.Sym]&bit != 0 {
		s.missing[ev.Sym] &^= bit
		s.left--
		s.events = append(s.events, ev)
	}
}

func (v *delayedView) finishSnapshot() {
	if v.stage.left == 0 {
		v.restore(v.stage.events)
		v.stage, v.ready = nil, true
	}
}

func (v *delayedView) lookupCheckpoint(ctx context.Context) {
	s := v.source
	if v.checkpoint != nil || s.OnRestore == nil || s.CheckpointTopic == "" || time.Since(v.lastLookup) < delayedRetry {
		return
	}
	v.lastLookup = time.Now()
	ctx, cancel := context.WithTimeout(ctx, delayedRetry)
	defer cancel()
	cp, found, err := LatestCheckpoint(ctx, slices.Clone(s.Opts), s.CheckpointTopic, s.Topic)
	if err != nil || !found || cp.Offset < 0 || cp.Offset >= v.end || cp.Offset < v.next && cp.Offset != v.anchor.offset ||
		cp.Place.Topic != (feed.TopicID{}) && cp.Place.Topic != v.id || cp.Epoch < v.epoch || cp.Epoch <= v.closedEpoch {
		return
	}
	v.checkpoint = prepareDelayedCheckpoint(cp)
}

func prepareDelayedCheckpoint(cp Checkpoint) *delayedCheckpoint {
	events, err := cp.Parse()
	if err != nil || len(events) == 0 || events[0].Type != feed.TypeHello {
		return nil
	}
	out := newDelayedSnapshot(events[0])
	maxTime := cp.Marks.MaxTime
	for i, ev := range events {
		if !delayedEventOK(ev) || ev.Epoch != cp.Epoch || ev.Seq > cp.Seq || (i > 0 && ev.Type == feed.TypeHello) {
			return nil
		}
		maxTime = max(maxTime, ev.Time)
		if i > 0 {
			out.add(ev)
		}
	}
	if events[0].Snapshot && out.left != 0 {
		return nil
	}
	return &delayedCheckpoint{
		delayedAnchor: delayedAnchor{offset: cp.Offset, epoch: cp.Epoch, seq: cp.Seq},
		time:          time.Unix(0, maxTime), events: out.events,
	}
}

// The candidate is frozen while we walk the log. In particular it is not
// swapped for a newer checkpoint on every poll of a perpetually busy topic.
func (v *delayedView) restoreCheckpoint(ctx context.Context) error {
	cp := v.checkpoint
	if cp == nil {
		return nil
	}
	if v.ready || cp.epoch < v.epoch || cp.epoch <= v.closedEpoch {
		v.checkpoint = nil
		return nil
	}
	if cp.offset <= v.anchor.offset {
		v.checkpoint = nil
	} else {
		return nil
	}
	if cp.delayedAnchor != v.anchor {
		return nil
	}
	if err := waitDelayed(ctx, cp.time.Add(v.source.Delay)); err != nil {
		return err
	}
	v.epoch, v.seq, v.stage, v.ready = cp.epoch, cp.seq, nil, true
	v.restore(cp.events)
	v.source.released.Store(max(v.source.released.Load(), cp.time.UnixNano()))
	return nil
}

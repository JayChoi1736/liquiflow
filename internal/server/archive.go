package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/coder/websocket"

	"github.com/JayChoi1736/liquiflow/internal/delaywire"
	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
	"github.com/JayChoi1736/liquiflow/internal/metrics"
)

// Archive serves replay cursors older than the hub's journal from the event
// log (kafkalog.Archive in production). Open fails with
// kafkalog.ErrNotRetained when the log cannot serve the cursor.
type Archive interface {
	Open(ctx context.Context, epoch string, after uint64) (ArchiveReader, error)
}

// ArchiveReader returns logged events in order.
type ArchiveReader interface {
	Next(ctx context.Context) (feed.Event, error)
	Close()
}

// KafkaArchive adapts *kafkalog.Archive to Archive.
type KafkaArchive struct{ *kafkalog.Archive }

func (a KafkaArchive) Open(ctx context.Context, epoch string, after uint64) (ArchiveReader, error) {
	return a.Archive.Open(ctx, epoch, after)
}

// maxArchiveReplays bounds concurrent replays from the event log, each of
// which holds a Kafka consumer.
const maxArchiveReplays = 32

// cursorWait is how long a replay waits for this gateway to reach a cursor
// another gateway (reading the same log) has already passed.
const cursorWait = 2 * time.Second

const cursorCheckLookupTimeout = 2 * time.Second

// replay is where a replay stream starts: a live subscription, or an
// archive reader that catchUp turns into one.
type replay struct {
	sub          *hub.Subscriber
	reader       ArchiveReader
	epoch        string
	archiveEpoch string
	after        uint64
}

func (rp *replay) close(h *hub.Hub) {
	if rp == nil {
		return
	}
	if rp.reader != nil {
		rp.reader.Close()
	}
	if rp.sub != nil {
		h.Unsubscribe(rp.sub)
	}
}

// replayFrom resolves a cursor before the response is committed: from the
// journal, else (with an archive) from the event log. It returns an HTTP
// status on failure.
func (s *Server) replayFrom(r *http.Request, f hub.Filter) (*replay, int) {
	q := r.URL.Query()
	str := r.Header.Get("Last-Event-ID")
	if str == "" {
		str = q.Get("after")
	}
	return s.resolveReplay(r.Context(), f, q.Get("epoch"), str, false)
}

func (s *Server) resolveReplay(ctx context.Context, f hub.Filter, epoch, after string, checkOnly bool) (*replay, int) {
	original, sameTier := archiveEpoch(s.delay, epoch)
	if epoch != "" && !sameTier {
		return nil, http.StatusConflict
	}
	seq, err := strconv.ParseUint(after, 10, 64)
	if epoch == "" || err != nil {
		return nil, http.StatusBadRequest
	}
	deadline := time.Now().Add(cursorWait)
	for {
		var sub *hub.Subscriber
		if checkOnly {
			if ctx.Err() != nil {
				return nil, http.StatusServiceUnavailable
			}
			err = s.Hub.CheckAfter(f, epoch, seq)
		} else {
			sub, err = s.Hub.SubscribeAfter(f, epoch, seq)
		}
		behind := (s.delay != 0 || s.Archive != nil) && s.behind(err, epoch)
		switch {
		case err == nil:
			if checkOnly {
				return nil, 0
			}
			return &replay{sub: sub}, 0
		case behind && s.delay != 0:
			// The shared log may contain delayed events not yet published here.
			return nil, http.StatusServiceUnavailable
		case behind && time.Now().Before(deadline):
			// Another gateway is further along the same log; let this one catch up.
			select {
			case <-ctx.Done():
				if checkOnly {
					return nil, http.StatusServiceUnavailable
				}
				return nil, http.StatusConflict
			case <-time.After(20 * time.Millisecond):
			}
			continue
		case behind || (s.Archive != nil && errors.Is(err, hub.ErrCursorExpired)):
			if s.delay != 0 {
				current, frontier := s.Hub.Cursor()
				if current != epoch || seq > frontier {
					return nil, http.StatusConflict
				}
			}
			if !s.acquireSlot() {
				return nil, http.StatusServiceUnavailable
			}
			lookup := ctx
			cancel := func() {}
			if checkOnly {
				lookup, cancel = context.WithTimeout(ctx, cursorCheckLookupTimeout)
			}
			rd, err := s.Archive.Open(lookup, original, seq)
			lookupErr := lookup.Err()
			cancel()
			if err != nil {
				<-s.archiveSlots()
				if checkOnly && lookupErr != nil {
					return nil, http.StatusServiceUnavailable
				}
				if errors.Is(err, kafkalog.ErrNotRetained) {
					return nil, http.StatusConflict
				}
				if !behind && s.delay == 0 {
					slog.Warn("event log replay unavailable", "err", err)
				}
				return nil, http.StatusServiceUnavailable
			}
			reader := slotReader{rd, s.archiveSlots()}
			if behind || checkOnly {
				reader.Close()
				if behind || lookupErr != nil || ctx.Err() != nil {
					return nil, http.StatusServiceUnavailable
				}
				return nil, 0
			}
			return &replay{reader: reader, epoch: epoch, archiveEpoch: original, after: seq}, 0
		}
		return nil, http.StatusConflict
	}
}

// behind reports whether a SubscribeAfter failure may only mean that this
// gateway has not yet read as far as the cursor: the cursor is ahead in the
// current epoch, or from a later epoch (log epochs sort by time), or the hub
// has no state yet (starting, or between epochs).
func (s *Server) behind(err error, epoch string) bool {
	if errors.Is(err, hub.ErrCursorAhead) {
		return true
	}
	if !errors.Is(err, hub.ErrEpochMismatch) {
		return false
	}
	current, _ := s.Hub.Cursor()
	// A matching delayed epoch may have appeared since the failed check.
	return current == "" || current < epoch || (s.delay != 0 && current == epoch)
}

func (s *Server) archiveSlots() chan struct{} {
	if s.parent != nil {
		return s.parent.archiveSlots()
	}
	s.archiveOnce.Do(func() { s.archiveSem = make(chan struct{}, maxArchiveReplays) })
	return s.archiveSem
}

// acquireSlot takes a shared archive slot. Only live rejections are counted.
func (s *Server) acquireSlot() bool {
	select {
	case s.archiveSlots() <- struct{}{}:
		return true
	default:
		if s.parent == nil {
			s.archiveRejected.Add(1)
		}
		return false
	}
}

// metrics returns the gateway's /metrics samples. Both slot gauges come from
// one len() read, so in_use + available always equals maxArchiveReplays.
func (s *Server) metrics() []metrics.Metric {
	inUse := int64(len(s.archiveSlots()))
	st := s.Hub.Stats()
	ms := []metrics.Metric{
		{Name: "liquiflow_subscribers", Type: "gauge", Help: "Subscribers currently registered with the hub; the same count as /healthz subscribers.", Value: int64(st.Subscribers)},
		{Name: "liquiflow_dropped_subscribers_total", Type: "counter", Help: "Subscribers dropped because their queue was full; the same count as /healthz dropped_subscribers.", Value: int64(st.Dropped)},
		{Name: "liquiflow_interval_replaced_messages_total", Type: "counter", Help: "Quote events overwritten in an interval window, counted once per interval cohort.", Value: int64(s.Hub.IntervalReplaced())},
		{Name: "liquiflow_archive_replay_slots_in_use", Type: "gauge", Help: "Archive (event log) replay slots in use: open archive replays plus in-progress cursor lookups.", Value: inUse},
		{Name: "liquiflow_archive_replay_slots_available", Type: "gauge", Help: "Free archive replay slots; in_use + available is the fixed limit.", Value: maxArchiveReplays - inUse},
		{Name: "liquiflow_archive_replay_slot_rejections_total", Type: "counter", Help: "Live replay requests answered 503 because every archive replay slot was in use.", Value: int64(s.archiveRejected.Load())},
	}
	if s.KafkaLag != nil {
		if lag, ok := s.KafkaLag(); ok {
			ms = append(ms, metrics.Metric{Name: "liquiflow_kafka_consumer_lag_records", Type: "gauge", Help: "Event log records not yet read by this gateway: partition high watermark minus the next offset to read, as of the latest fetch.", Value: lag})
		}
	}
	if d := s.Delayed; d != nil {
		st := d.health()
		var ready int64
		if st.Ready {
			ready = 1
		}
		ms = append(ms, metrics.Metric{Name: "liquiflow_delayed_ready", Type: "gauge", Help: "Whether the delayed feed has a snapshot.", Value: ready})
		if st.LagMS != nil {
			ms = append(ms, metrics.Metric{Name: "liquiflow_delayed_lag_ms", Type: "gauge", Help: "Age of the latest released delayed state beyond the configured delay, in milliseconds.", Value: *st.LagMS})
		}
	}
	if s.Fanout != nil {
		ms = append(ms, s.Fanout.Metrics()...)
	}
	if s.Market != nil {
		ms = append(ms, s.Market.Metrics()...)
	}
	return ms
}

// slotReader releases its archive slot on Close.
type slotReader struct {
	ArchiveReader
	slots chan struct{}
}

func (r slotReader) Close() {
	r.ArchiveReader.Close()
	<-r.slots
}

var (
	errEpochEnded      = errors.New("epoch ended")
	errLogGap          = errors.New("event log replay skipped events")
	errReplayDelivery  = errors.New("replay delivery failed")
	errDelayedBoundary = errors.New("archive event not in delayed feed")
)

type replaySignal struct {
	Code   websocket.StatusCode `json:"code"`
	Reason string               `json:"error"`
}

func replayEnd(err error) replaySignal {
	switch {
	case errors.Is(err, errReplayDelivery):
		return replaySignal{}
	case errors.Is(err, errEpochEnded), errors.Is(err, errLogGap), errors.Is(err, kafkalog.ErrNotRetained):
		return replaySignal{4409, "snapshot required"}
	default:
		return replaySignal{websocket.StatusTryAgainLater, "replay interrupted"}
	}
}

// catchUp sends logged events after rp's cursor until the hub's journal
// covers the position, then returns a live subscription that continues
// without a gap or duplicate. flush is called after each batch.
func (s *Server) catchUp(ctx context.Context, rp *replay, f hub.Filter, send func([]byte) error, flush func() error) error {
	last := rp.after
	for {
		sub, err := s.Hub.SubscribeAfter(f, rp.epoch, last)
		switch {
		case err == nil:
			rp.sub = sub
			rp.reader.Close()
			rp.reader = nil
			return nil
		case errors.Is(err, hub.ErrCursorAhead):
			if s.delay != 0 {
				return errEpochEnded
			}
			// The archive reader is ahead of this gateway's own consumer.
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(10 * time.Millisecond):
			}
			continue
		case !errors.Is(err, hub.ErrCursorExpired):
			return errEpochEnded
		}
		bctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond) // short: an idle reader means the hub may cover us now
		for i := 0; i < 1024; i++ {
			if s.delay != 0 {
				current, frontier := s.Hub.Cursor()
				if current != rp.epoch {
					cancel()
					return errEpochEnded
				}
				if last >= frontier {
					break // The next seq is not published. Switch to the hub.
				}
			}
			ev, err := rp.reader.Next(bctx)
			if err != nil {
				idle := errors.Is(err, context.DeadlineExceeded) && bctx.Err() == context.DeadlineExceeded
				cancel()
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if idle {
					break // idle reader: retry the hub
				}
				if epoch, _ := s.Hub.Cursor(); epoch != rp.epoch {
					return errEpochEnded
				}
				if s.delay != 0 {
					// Without an event to check, do not infer a gap from the log.
					return errDelayedBoundary
				}
				return err
			}
			if s.delay != 0 {
				current, frontier := s.Hub.Cursor()
				if current != rp.epoch {
					cancel()
					return errEpochEnded
				}
				// Do not let an unpublished epoch, seq, or event time shape
				// the epoch/gap signal or reach the client as data.
				if ev.Epoch != rp.archiveEpoch || ev.Seq > frontier || ev.Time <= 0 || time.Unix(0, ev.Time).Add(s.delay).After(time.Now()) {
					cancel()
					return errDelayedBoundary
				}
			}
			if ev.Epoch != rp.archiveEpoch || ev.Type == feed.TypeDisconnect || ev.Type == feed.TypeHello {
				cancel()
				return errEpochEnded
			}
			if ev.Snapshot {
				continue
			}
			// Check continuity on the unfiltered log, before the filter.
			if ev.Seq != last+1 {
				cancel()
				if s.delay == 0 {
					slog.Warn("event log replay gap", "epoch", rp.epoch, "expected_seq", last+1, "seq", ev.Seq)
				}
				return errLogGap
			}
			last = ev.Seq
			if f.Match(&ev) {
				if s.delay != 0 {
					ev = delaywire.Event(s.delay, ev)
				}
				if err := send(ev.Raw); err != nil {
					cancel()
					return fmt.Errorf("%w: %w", errReplayDelivery, err)
				}
			}
		}
		cancel()
		if err := flush(); err != nil {
			return fmt.Errorf("%w: %w", errReplayDelivery, err)
		}
	}
}

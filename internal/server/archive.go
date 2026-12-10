package server

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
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

// replay is where a replay stream starts: a live subscription, or an
// archive reader that catchUp turns into one.
type replay struct {
	sub    *hub.Subscriber
	reader ArchiveReader
	epoch  string
	after  uint64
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
	epoch := q.Get("epoch")
	str := r.Header.Get("Last-Event-ID")
	if str == "" {
		str = q.Get("after")
	}
	seq, err := strconv.ParseUint(str, 10, 64)
	if epoch == "" || err != nil {
		return nil, http.StatusBadRequest
	}
	deadline := time.Now().Add(cursorWait)
	for {
		sub, err := s.Hub.SubscribeAfter(f, epoch, seq)
		switch {
		case err == nil:
			return &replay{sub: sub}, 0
		case s.Archive != nil && errors.Is(err, hub.ErrCursorAhead) && time.Now().Before(deadline):
			// Another gateway is further along the same log; let this one catch up.
			select {
			case <-r.Context().Done():
				return nil, http.StatusConflict
			case <-time.After(20 * time.Millisecond):
			}
			continue
		case s.Archive != nil && errors.Is(err, hub.ErrCursorExpired):
			select {
			case s.archiveSlots() <- struct{}{}:
			default:
				return nil, http.StatusServiceUnavailable
			}
			rd, err := s.Archive.Open(r.Context(), epoch, seq)
			if err != nil {
				<-s.archiveSlots()
				if errors.Is(err, kafkalog.ErrNotRetained) {
					return nil, http.StatusConflict
				}
				slog.Warn("event log replay unavailable", "err", err)
				return nil, http.StatusServiceUnavailable
			}
			return &replay{reader: slotReader{rd, s.archiveSlots()}, epoch: epoch, after: seq}, 0
		}
		return nil, http.StatusConflict
	}
}

func (s *Server) archiveSlots() chan struct{} {
	s.archiveOnce.Do(func() { s.archiveSem = make(chan struct{}, maxArchiveReplays) })
	return s.archiveSem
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

var errEpochEnded = errors.New("epoch ended")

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
			ev, err := rp.reader.Next(bctx)
			if err != nil {
				if ctx.Err() != nil {
					cancel()
					return ctx.Err()
				}
				break // idle: retry the hub
			}
			if ev.Epoch != rp.epoch || ev.Type == feed.TypeDisconnect || ev.Type == feed.TypeHello {
				cancel()
				return errEpochEnded
			}
			if ev.Snapshot || ev.Seq <= last {
				continue
			}
			last = ev.Seq
			if f.Match(&ev) {
				if err := send(ev.Raw); err != nil {
					cancel()
					return err
				}
			}
		}
		cancel()
		if err := flush(); err != nil {
			return err
		}
	}
}

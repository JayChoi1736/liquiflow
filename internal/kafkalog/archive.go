package kafkalog

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

// ErrNotRetained means the log no longer holds (or never held) the events
// right after a cursor.
var ErrNotRetained = errors.New("cursor not retained in the event log")

// Archive serves replay from the event log for cursors older than a
// gateway's in-memory journal, e.g. after a gateway restart or from another
// gateway.
type Archive struct {
	Opts  []kgo.Opt // at least kgo.SeedBrokers
	Topic string
}

// Reader returns events in log order.
type Reader struct {
	cl  *kgo.Client
	buf []*kgo.Record
}

// Next returns the next event. It blocks until one is available or ctx ends.
func (r *Reader) Next(ctx context.Context) (feed.Event, error) {
	for len(r.buf) == 0 {
		fetches := r.cl.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			return feed.Event{}, err
		}
		if err := firstErr(fetches); err != nil {
			return feed.Event{}, err
		}
		r.buf = fetches.Records()
	}
	rec := r.buf[0]
	r.buf = r.buf[1:]
	return feed.Parse(rec.Value)
}

// Close releases the reader.
func (r *Reader) Close() { r.cl.Close() }

// key orders records: epochs are fixed-width hex, so string order is time order.
type key struct {
	epoch string
	seq   uint64
}

func (a key) after(b key) bool {
	if c := strings.Compare(a.epoch, b.epoch); c != 0 {
		return c > 0
	}
	return a.seq > b.seq
}

// Open returns a reader positioned at the first event after (epoch, after).
// It fails with ErrNotRetained unless the log still holds an event of epoch
// at or before after, so a reader never silently skips events.
func (a *Archive) Open(ctx context.Context, epoch string, after uint64) (*Reader, error) {
	start, end, err := bounds(ctx, a.Opts, a.Topic)
	if err != nil {
		return nil, err
	}
	cursor := key{epoch, after}
	// First offset in [start, end) whose key is after the cursor.
	lo, hi := start, end
	for lo < hi {
		mid := lo + (hi-lo)/2
		k, err := a.keyAt(ctx, mid)
		if err != nil {
			return nil, err
		}
		if k.after(cursor) {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	if lo == start {
		return nil, ErrNotRetained // nothing at or before the cursor is left
	}
	if prev, err := a.keyAt(ctx, lo-1); err != nil {
		return nil, err
	} else if prev.epoch != epoch {
		return nil, ErrNotRetained // epoch unknown, or its start was deleted
	}
	cl, err := kgo.NewClient(append(a.Opts, kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
		a.Topic: {Partition: kgo.NewOffset().At(lo)},
	}))...)
	if err != nil {
		return nil, err
	}
	return &Reader{cl: cl}, nil
}

// keyAt reads the record at offset. A fresh client per probe keeps reads
// exact (no buffered fetch from an earlier position); a search costs about
// log2(log size) probes and runs only for cursors the journal cannot serve.
func (a *Archive) keyAt(ctx context.Context, offset int64) (key, error) {
	cl, err := kgo.NewClient(append(a.Opts, kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
		a.Topic: {Partition: kgo.NewOffset().At(offset)},
	}))...)
	if err != nil {
		return key{}, err
	}
	defer cl.Close()
	for {
		fetches := cl.PollRecords(ctx, 1)
		if err := ctx.Err(); err != nil {
			return key{}, err
		}
		if err := firstErr(fetches); err != nil {
			return key{}, err
		}
		for _, r := range fetches.Records() {
			if r.Offset < offset {
				continue
			}
			ev, err := feed.Parse(r.Value)
			if err != nil {
				return key{}, fmt.Errorf("offset %d: %w", r.Offset, err)
			}
			return key{ev.Epoch, ev.Seq}, nil
		}
	}
}

func firstErr(fetches kgo.Fetches) error {
	var err error
	fetches.EachError(func(_ string, _ int32, e error) {
		if err == nil {
			err = e
		}
	})
	return err
}

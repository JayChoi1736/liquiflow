package kafkalog

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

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

// Reader returns events in log order, from consecutive offsets.
type Reader struct {
	cl      *kgo.Client
	topic   string
	topicID feed.TopicID // ID of the topic that held the replay cursor, if supported
	buf     []*kgo.Record
	next    int64 // offset the next record must have
}

func newReader(opts []kgo.Opt, topic string, offset int64) (*Reader, error) {
	cl, err := kgo.NewClient(append(opts,
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {Partition: kgo.NewOffset().At(offset)}}),
		// Never jump elsewhere if offset is (or becomes) out of range.
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
	)...)
	if err != nil {
		return nil, err
	}
	return &Reader{cl: cl, topic: topic, next: offset}, nil
}

// Next blocks for the next event or error. After a non-context error the
// caller must close this reader, even if reopening from a cursor may work.
func (r *Reader) Next(ctx context.Context) (feed.Event, error) {
	for len(r.buf) == 0 {
		fetches := r.cl.PollFetches(ctx)
		if err := r.fetchError(ctx, fetches); err != nil {
			return feed.Event{}, err
		}
		r.buf = fetches.Records()
	}
	rec := r.buf[0]
	r.buf = r.buf[1:]
	if rec.Offset != r.next {
		return feed.Event{}, fmt.Errorf("%w: expected offset %d, got %d", ErrNotRetained, r.next, rec.Offset)
	}
	r.next++
	ev, err := ParseRecord(rec)
	if err != nil {
		return feed.Event{}, &malformedError{rec.Offset, err}
	}
	return ev, nil
}

func (r *Reader) fetchError(ctx context.Context, fetches kgo.Fetches) error {
	err := firstErr(fetches)
	if r.topicID == (feed.TopicID{}) {
		return archiveFetchError(err)
	}
	if r.replacedBy(fetchedTopicID(fetches, r.topic)) {
		return fmt.Errorf("%w: topic %q was replaced", ErrNotRetained, r.topic)
	}
	if errors.Is(err, kerr.UnknownTopicID) || errors.Is(err, kerr.UnknownTopicOrPartition) || errors.Is(err, kerr.InconsistentTopicID) {
		// The broker may not have current metadata. Check the ID by name,
		// bypassing the cache, before treating the error as a replacement.
		req := kmsg.NewPtrMetadataRequest()
		req.Topics = []kmsg.MetadataRequestTopic{{Topic: &r.topic}}
		if resp, lookupErr := req.RequestWith(ctx, r.cl); lookupErr == nil {
			for _, topic := range resp.Topics {
				if topic.ErrorCode == 0 && topic.Topic != nil && *topic.Topic == r.topic && r.replacedBy(topic.TopicID) {
					return fmt.Errorf("%w: topic %q was replaced: %w", ErrNotRetained, r.topic, err)
				}
			}
		}
	}
	return archiveFetchError(err)
}

func (r *Reader) replacedBy(id feed.TopicID) bool {
	return id != (feed.TopicID{}) && id != r.topicID
}

func fetchedTopicID(fetches kgo.Fetches, name string) feed.TopicID {
	for _, fetch := range fetches {
		for _, topic := range fetch.Topics {
			if topic.Topic == name && topic.TopicID != ([16]byte{}) {
				return topic.TopicID
			}
		}
	}
	return feed.TopicID{}
}

func archiveFetchError(err error) error {
	var lost *kgo.ErrDataLoss
	var tooLarge *kgo.ErrDecompressTooLarge
	if errors.Is(err, kerr.OffsetOutOfRange) || errors.Is(err, kerr.CorruptMessage) ||
		errors.As(err, &lost) || errors.As(err, &tooLarge) {
		return fmt.Errorf("%w: %w", ErrNotRetained, err)
	}
	return err
}

// malformedError reports a record that is not an event.
type malformedError struct {
	offset int64
	err    error
}

func (e *malformedError) Error() string {
	return fmt.Sprintf("event log offset %d: %v", e.offset, e.err)
}

func (e *malformedError) Is(target error) bool { return target == ErrNotRetained }

// Close releases the reader.
func (r *Reader) Close() { r.cl.Close() }

// key orders records: epochs are fixed-width hex, so string order is time order.
type key struct {
	epoch string
	seq   uint64
}

type archiveKey struct {
	key
	topicID feed.TopicID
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
	prev, err := a.keyAt(ctx, lo-1)
	if err != nil {
		return nil, err
	}
	if prev.epoch != epoch || prev.seq != after {
		// Epoch unknown or its start deleted, or the cursor is past the
		// epoch's last event (no gateway handed it out from this log).
		return nil, ErrNotRetained
	}
	// Surface broker errors during replay instead of treating their retry as an idle poll.
	opts := append([]kgo.Opt{kgo.KeepRetryableFetchErrors()}, a.Opts...)
	r, err := newReader(opts, a.Topic, lo)
	if err != nil {
		return nil, err
	}
	r.topicID = prev.topicID
	return r, nil
}

// keyAt reads the record at offset. A fresh client per probe keeps reads
// exact (no buffered fetch from an earlier position); a search costs about
// log2(log size) probes and runs only for cursors the journal cannot serve.
func (a *Archive) keyAt(ctx context.Context, offset int64) (archiveKey, error) {
	return keyAt(ctx, a.Opts, a.Topic, offset)
}

func keyAt(ctx context.Context, opts []kgo.Opt, topic string, offset int64) (archiveKey, error) {
	cl, err := kgo.NewClient(append(opts,
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {Partition: kgo.NewOffset().At(offset)}}),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
	)...)
	if err != nil {
		return archiveKey{}, err
	}
	defer cl.Close()
	for {
		fetches := cl.PollRecords(ctx, 1)
		if err := ctx.Err(); err != nil {
			return archiveKey{}, err
		}
		if err := firstErr(fetches); err != nil {
			return archiveKey{}, err
		}
		for _, r := range fetches.Records() {
			if r.Offset != offset {
				return archiveKey{}, fmt.Errorf("%w: expected offset %d, got %d", ErrNotRetained, offset, r.Offset)
			}
			ev, err := feed.Parse(r.Value)
			if err != nil {
				return archiveKey{}, fmt.Errorf("offset %d: %w", r.Offset, err)
			}
			return archiveKey{key{ev.Epoch, ev.Seq}, fetchedTopicID(fetches, topic)}, nil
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

// LastEpoch returns the epoch of the newest record in the events topic, ""
// if it is empty. A restarted bridge issues epochs after it even if the
// clock went backwards.
func LastEpoch(ctx context.Context, opts []kgo.Opt, topic string) (string, error) {
	start, end, err := bounds(ctx, opts, topic)
	if err != nil || end <= start {
		return "", err
	}
	k, err := keyAt(ctx, opts, topic, end-1)
	return k.epoch, err
}

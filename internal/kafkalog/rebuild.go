package kafkalog

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

// Rebuild returns the state after the last record of the log, from the latest
// checkpoint and the records after it. If that checkpoint does not name this
// topic, or its offset does not fit, stale is set: only its marks count, the
// state comes from every record that Kafka still has, and the checkpoint must be
// replaced before new records reach its offset. If the log has a source, lost
// says why these records do not prove that nothing of the source is missing; it
// is "" if they do. acked is the offset after the last record that Kafka has
// ever acknowledged to this program.
func Rebuild(ctx context.Context, opts []kgo.Opt, c *Check, acked int64) (s *State, lost string, stale bool, err error) {
	// The checkpoint first: what it covers is then below the end.
	cp, found, err := LatestCheckpoint(ctx, opts, c.CheckpointTopic, c.Topic)
	if err != nil {
		return nil, "", false, fmt.Errorf("read the latest checkpoint: %w", err)
	}
	start, end, _, err := c.Bounds(ctx)
	switch {
	case errors.Is(err, ErrPlace):
		lost = err.Error()
	case err != nil:
		return nil, "", false, err
	case end < acked:
		lost = fmt.Sprintf("the log ends at %d, but Kafka has acknowledged records up to %d", end, acked)
	}

	place := c.Place()
	s = NewState()
	from := start
	switch {
	case !found && start == 0:
	case !found:
		lost = fmt.Sprintf("there is no checkpoint and the log begins at %d", start)
	// An offset means nothing in another topic, also if it has a record there.
	case cp.Place.Topic == place.Topic && cp.Offset < end && start <= cp.Offset+1:
		if s, err = RestoreState(cp); err != nil {
			return nil, "", false, fmt.Errorf("checkpoint at offset %d: %w", cp.Offset, err)
		}
		from = cp.Offset + 1
	default:
		stale = true
		lost = fmt.Sprintf("the checkpoint is at %d of topic %s, but the log has the offsets %d to %d of topic %s",
			cp.Offset, cp.Place.Topic, start, end-1, place.Topic)
	}
	unread, err := readTo(ctx, opts, c.Topic, from, end, s, !found)
	if err != nil {
		return nil, "", false, err
	}
	if stale {
		s.Raise(cp.Marks)
		s.newestEpoch = max(s.newestEpoch, cp.Epoch)
	}
	if lost == "" {
		lost = unread
	}
	source, recorded := s.Source()
	if lost == "" && recorded != place {
		lost = fmt.Sprintf("the log was recorded at %+v and is now at %+v", recorded, place)
	}
	// Without a source there is nothing to lose. A checkpoint without one has
	// ended the source of the records around it. After it has turned out to be
	// from another log, a hello that names another place has no source either.
	none := source == "" || stale && recorded != place
	if none && cp.Source == "" && (found || !s.sourced) {
		lost = ""
	}
	s.place = place
	return s, lost, stale, nil
}

// ReadTo applies the records from the next offset of s up to end.
func ReadTo(ctx context.Context, opts []kgo.Opt, topic string, s *State, end int64) (lost string, err error) {
	return readTo(ctx, opts, topic, s.Offset()+1, end, s, false)
}

// readTo applies the records in [from, end) to s. lost names a record that
// is not what the bridge writes. If first is set, the first one must be hello.
func readTo(ctx context.Context, opts []kgo.Opt, topic string, from, end int64, s *State, first bool) (lost string, err error) {
	if from >= end {
		s.offset = max(s.offset, end-1)
		return "", nil
	}
	r, err := newReader(opts, topic, from)
	if err != nil {
		return "", err
	}
	defer r.Close()
	for offset := from; offset < end; offset++ {
		ev, err := r.Next(ctx)
		var bad *malformedError
		switch {
		case errors.As(err, &bad):
			lost = err.Error()
			s.Skip(offset)
			continue
		case err != nil:
			return "", fmt.Errorf("read the log at offset %d: %w", offset, err)
		case first && offset == from && ev.Type != feed.TypeHello:
			lost = "the log does not begin with a hello"
		}
		s.Apply(ev, offset)
	}
	return lost, nil
}

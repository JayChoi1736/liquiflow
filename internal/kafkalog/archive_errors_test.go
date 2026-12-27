package kafkalog

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestArchiveFetchErrorPreservesCursorOnlyWithoutEvidenceOfLoss(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		lost bool
	}{
		{"request timeout", kerr.RequestTimedOut, false},
		{"broker unavailable", kerr.BrokerNotAvailable, false},
		{"poll deadline", context.DeadlineExceeded, false},
		{"offset out of range", kerr.OffsetOutOfRange, true},
		{"unconfirmed topic ID", kerr.UnknownTopicID, false},
		{"unconfirmed topic name", kerr.UnknownTopicOrPartition, false},
		{"inconsistent topic ID", kerr.InconsistentTopicID, false},
		{"truncated log", &kgo.ErrDataLoss{}, true},
		{"corrupt batch", kerr.CorruptMessage, true},
		{"unreadable batch", &kgo.ErrDecompressTooLarge{}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := archiveFetchError(fmt.Errorf("fetch: %w", tc.err))
			if !errors.Is(err, tc.err) || errors.Is(err, ErrNotRetained) != tc.lost {
				t.Fatalf("fetch error = %v, want original error and ErrNotRetained = %t", err, tc.lost)
			}
		})
	}

	err := &malformedError{offset: 7, err: errors.New("bad event JSON")}
	if !errors.Is(err, ErrNotRetained) {
		t.Fatalf("malformed record = %v, want ErrNotRetained", err)
	}
}

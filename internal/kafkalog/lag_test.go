package kafkalog_test

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
)

// The source reports its lag as high watermark minus the next offset: unknown
// before the first fetch, positive while records wait, 0 once caught up.
func TestSourceReportsConsumerLag(t *testing.T) {
	lines := []string{`{"epoch":"e1","seq":1,"type":"hello","snapshot":true,"symbols":["A"]}`}
	for seq := 2; seq <= 6; seq++ {
		lines = append(lines, fmt.Sprintf(`{"epoch":"e1","seq":%d,"type":"trade","sym":"A"}`, seq))
	}
	opts, prod := rawLog(t, lines...) // one record per batch (ProduceSync each)
	// One batch per fetch, so lag is observed between records.
	src := &kafkalog.Source{
		Opts:  append(opts, kgo.FetchMaxBytes(1), kgo.FetchMaxPartitionBytes(1)),
		Topic: kafkalog.DefaultTopic, CheckpointTopic: kafkalog.DefaultCheckpointTopic,
	}
	if _, ok := src.Lag(); ok {
		t.Fatal("lag known before any fetch")
	}
	var mu sync.Mutex
	var seen []int64 // lag when each event is emitted, -1 if unknown
	n := 0
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = src.Run(ctx, func(ev feed.Event) {
			lag, ok := src.Lag()
			if !ok {
				lag = -1
			}
			mu.Lock()
			seen = append(seen, lag)
			n++
			mu.Unlock()
		})
	}()
	defer func() { cancel(); <-done }()
	caughtUp := func(want int) func() bool {
		return func() bool {
			mu.Lock()
			defer mu.Unlock()
			lag, ok := src.Lag()
			return n == want && ok && lag == 0
		}
	}
	eventually(t, "all 6 events and lag 0", caughtUp(6))
	mu.Lock()
	// Event at offset i is read after a fetch that ended at offset i-1, when
	// 6-i records were unread; the lag can only be lower if a fetch held more.
	for i, lag := range seen[1:] {
		if lag < 0 || lag > int64(len(lines)-(i+1)) {
			t.Fatalf("lag before offset %d = %d, want 0..%d (all: %v)", i+1, lag, len(lines)-(i+1), seen)
		}
	}
	if seen[1] == 0 {
		t.Fatalf("lag never positive while records were unread: %v", seen)
	}
	mu.Unlock()

	produce(t, prod, `{"epoch":"e1","seq":7,"type":"trade","sym":"A"}`, `{"epoch":"e1","seq":8,"type":"trade","sym":"A"}`)
	eventually(t, "8 events and lag 0 again", caughtUp(8))
}

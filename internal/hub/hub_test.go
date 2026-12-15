package hub

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

func ev(t *testing.T, line string) feed.Event {
	t.Helper()
	e, err := feed.Parse([]byte(line))
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func drain(s *Subscriber) []string {
	var out []string
	for {
		select {
		case m, ok := <-s.C:
			if !ok {
				return out
			}
			out = append(out, string(m))
		default:
			return out
		}
	}
}

func TestSnapshotThenLive(t *testing.T) {
	h := New(16)
	h.Publish(ev(t, `{"seq":1,"type":"hello","symbols":["A","B"]}`))
	h.Publish(ev(t, `{"seq":2,"type":"depth","sym":"A","bids":[],"asks":[]}`))
	h.Publish(ev(t, `{"seq":3,"type":"bbo","sym":"A","bid":null,"ask":null}`))
	h.Publish(ev(t, `{"seq":4,"type":"depth","sym":"B","bids":[],"asks":[]}`))
	h.Publish(ev(t, `{"seq":5,"type":"trade","sym":"A","px":1,"qty":1}`))

	s := h.Subscribe(Filter{Symbols: map[string]bool{"A": true}})
	h.Publish(ev(t, `{"seq":6,"type":"trade","sym":"B","px":1,"qty":1}`))
	h.Publish(ev(t, `{"seq":7,"type":"trade","sym":"A","px":2,"qty":1}`))

	got := drain(s)
	want := []string{
		`{"seq":1,"type":"hello","symbols":["A","B"]}`,
		`{"seq":2,"type":"depth","sym":"A","bids":[],"asks":[]}`,
		`{"seq":3,"type":"bbo","sym":"A","bid":null,"ask":null}`,
		`{"seq":7,"type":"trade","sym":"A","px":2,"qty":1}`,
	}
	if len(got) != len(want) {
		t.Fatalf("got %d events %v, want %d", len(got), got, len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("event %d = %s, want %s", i, got[i], want[i])
		}
	}
}

func TestTypeFilter(t *testing.T) {
	h := New(16)
	s := h.Subscribe(Filter{Types: map[string]bool{"trade": true}})
	h.Publish(ev(t, `{"seq":1,"type":"bbo","sym":"A"}`))
	h.Publish(ev(t, `{"seq":2,"type":"trade","sym":"A"}`))
	if got := drain(s); len(got) != 1 {
		t.Fatalf("got %v, want only the trade", got)
	}
}

func TestSlowConsumerDropped(t *testing.T) {
	h := New(2)
	s := h.Subscribe(Filter{})
	for range 5 {
		h.Publish(ev(t, `{"seq":1,"type":"trade","sym":"A"}`))
	}
	drain(s)
	if _, ok := <-s.C; ok {
		t.Fatal("expected channel closed")
	}
	if !errors.Is(s.Err(), ErrSlowConsumer) {
		t.Fatalf("err = %v, want ErrSlowConsumer", s.Err())
	}
	if st := h.Stats(); st.Subscribers != 0 || st.Dropped != 1 {
		t.Fatalf("stats = %+v", st)
	}
	h.Unsubscribe(s) // must not panic on double removal
}

// Cached state is replayed in symbol order with the seqs it was published
// with, ahead of live events, and live events for other symbols/types skip
// seqs on a filtered subscriber.
func TestFilteredSubscribeCachedOrderAndSkips(t *testing.T) {
	h := New(32)
	for _, line := range []string{
		`{"seq":1,"type":"hello","symbols":["A","B","C"]}`,
		`{"seq":2,"type":"bbo","sym":"B"}`,
		`{"seq":3,"type":"bbo","sym":"A"}`,
		`{"seq":4,"type":"depth","sym":"A"}`,
		`{"seq":5,"type":"trade","sym":"B"}`,
	} {
		h.Publish(ev(t, line))
	}
	s := h.Subscribe(Filter{Symbols: map[string]bool{"A": true, "B": true}, Types: map[string]bool{"trade": true, "bbo": true}})
	defer h.Unsubscribe(s)
	for _, line := range []string{
		`{"seq":6,"type":"order","sym":"A"}`,
		`{"seq":7,"type":"trade","sym":"C"}`,
		`{"seq":8,"type":"trade","sym":"A"}`,
		`{"seq":9,"type":"bbo","sym":"B"}`,
		`{"seq":10,"type":"trade","sym":"B"}`,
	} {
		h.Publish(ev(t, line))
	}
	var got []uint64
	for _, raw := range drain(s) {
		got = append(got, ev(t, raw).Seq)
	}
	want := []uint64{1, 3, 2, 8, 9, 10} // hello, cached A then B bbo, live
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("seqs %v, want %v", got, want)
	}
}

func TestReplayOrderedAndAtomic(t *testing.T) {
	h := NewWithJournal(3, 8, 1024)
	h.Publish(ev(t, `{"seq":1,"type":"hello","symbols":["A","B"]}`))
	epoch, _ := h.Cursor()
	for i := 2; i <= 4; i++ {
		h.Publish(ev(t, fmt.Sprintf(`{"seq":%d,"type":"trade","sym":"A"}`, i)))
	}
	s, err := h.SubscribeAfter(Filter{Types: map[string]bool{"trade": true}}, epoch, 2)
	if err != nil {
		t.Fatal(err)
	}
	h.Publish(ev(t, `{"seq":5,"type":"trade","sym":"A"}`))
	got := drain(s)
	if len(got) != 3 || got[0] != `{"seq":3,"type":"trade","sym":"A"}` || got[1] != `{"seq":4,"type":"trade","sym":"A"}` || got[2] != `{"seq":5,"type":"trade","sym":"A"}` {
		t.Fatalf("replay = %v", got)
	}
}

func TestReplayEvictionRestartAndCapacity(t *testing.T) {
	h := NewWithJournal(2, 3, 120)
	h.Publish(ev(t, `{"seq":1,"type":"hello","symbols":["A"]}`))
	epoch, _ := h.Cursor()
	for i := 2; i <= 5; i++ {
		h.Publish(ev(t, fmt.Sprintf(`{"seq":%d,"type":"trade","sym":"A","padding":"xxxxxxxx"}`, i)))
	}
	if _, err := h.SubscribeAfter(Filter{}, epoch, 1); !errors.Is(err, ErrReplayUnavailable) {
		t.Fatalf("evicted: %v", err)
	}
	if _, err := h.SubscribeAfter(Filter{}, epoch, 2); !errors.Is(err, ErrReplayUnavailable) {
		t.Fatalf("queue capacity: %v", err)
	}
	s, err := h.SubscribeAfter(Filter{}, epoch, 4)
	if err != nil || len(drain(s)) != 1 {
		t.Fatalf("in range: %v", err)
	}
	h.Reset()
	h.Publish(ev(t, `{"seq":1,"type":"hello","symbols":["A"]}`))
	if _, err := h.SubscribeAfter(Filter{}, epoch, 4); !errors.Is(err, ErrReplayUnavailable) {
		t.Fatalf("restart: %v", err)
	}
}

func TestReplayCapacityAndFilter(t *testing.T) {
	h := NewWithJournal(2, 10, 1024)
	h.Publish(ev(t, `{"seq":1,"type":"hello"}`))
	epoch, _ := h.Cursor()
	for i := 2; i <= 5; i++ {
		h.Publish(ev(t, fmt.Sprintf(`{"seq":%d,"type":"trade","sym":"A"}`, i)))
	}
	if _, err := h.SubscribeAfter(Filter{}, epoch, 1); !errors.Is(err, ErrReplayUnavailable) {
		t.Fatalf("capacity: %v", err)
	}
	s, err := h.SubscribeAfter(Filter{Symbols: map[string]bool{"B": true}}, epoch, 1)
	if err != nil || len(drain(s)) != 0 {
		t.Fatalf("filtered replay: %v", err)
	}
	h.Publish(ev(t, `{"seq":6,"type":"trade","sym":"B"}`))
	if len(drain(s)) != 1 {
		t.Fatal("filtered subscriber missed live event")
	}
}

func TestReplaySnapshotHelloHighSeq(t *testing.T) {
	h := NewWithJournal(2, 10, 1024)
	h.Publish(ev(t, `{"seq":100,"type":"hello","snapshot":true}`))
	epoch, seq := h.Cursor()
	if seq != 100 {
		t.Fatalf("snapshot hello seq = %d", seq)
	}
	h.Publish(ev(t, `{"seq":101,"type":"trade"}`))
	s, err := h.SubscribeAfter(Filter{}, epoch, 100)
	if err != nil || len(drain(s)) != 1 {
		t.Fatalf("replay after snapshot: %v", err)
	}
}

func TestReplayGapInvalidatesOldEpoch(t *testing.T) {
	h := NewWithJournal(8, 8, 1024)
	h.Publish(ev(t, `{"seq":1,"type":"hello"}`))
	old, _ := h.Cursor()
	h.Publish(ev(t, `{"seq":2,"type":"trade"}`))
	h.Publish(ev(t, `{"seq":4,"type":"trade"}`))
	if _, err := h.SubscribeAfter(Filter{}, old, 2); !errors.Is(err, ErrReplayUnavailable) {
		t.Fatalf("gap: %v", err)
	}
	fresh, _ := h.Cursor()
	if old == fresh {
		t.Fatal("gap retained epoch")
	}
}

func TestReplayOversizedEventBreaksContinuity(t *testing.T) {
	h := NewWithJournal(8, 8, 40)
	h.Publish(ev(t, `{"seq":1,"type":"hello"}`))
	epoch, _ := h.Cursor()
	h.Publish(ev(t, `{"seq":2,"type":"trade"}`))
	h.Publish(ev(t, `{"seq":3,"type":"trade","padding":"long-event-exceeds-the-limit"}`))
	if n, b := h.JournalUsage(); n != 0 || b != 0 {
		t.Fatalf("oversized journal %d %d", n, b)
	}
	if _, err := h.SubscribeAfter(Filter{}, epoch, 2); !errors.Is(err, ErrReplayUnavailable) {
		t.Fatalf("oversized gap: %v", err)
	}
}

func TestReplayByteBoundAndSlowConsumer(t *testing.T) {
	h := NewWithJournal(2, 100, 75)
	h.Publish(ev(t, `{"seq":1,"type":"hello"}`))
	epoch, _ := h.Cursor()
	for i := 2; i <= 20; i++ {
		h.Publish(ev(t, fmt.Sprintf(`{"seq":%d,"type":"trade"}`, i)))
	}
	if n, bytes := h.JournalUsage(); n > 3 || bytes > 75 {
		t.Fatalf("journal usage: %d %d", n, bytes)
	}
	if _, err := h.SubscribeAfter(Filter{}, epoch, 2); !errors.Is(err, ErrReplayUnavailable) {
		t.Fatalf("old cursor: %v", err)
	}
	s, err := h.SubscribeAfter(Filter{}, epoch, 20)
	if err != nil {
		t.Fatal(err)
	}
	for i := 21; i <= 24; i++ {
		h.Publish(ev(t, fmt.Sprintf(`{"seq":%d,"type":"trade"}`, i)))
	}
	if !errors.Is(s.Err(), ErrSlowConsumer) {
		t.Fatalf("slow subscriber: %v", s.Err())
	}
}

// A replay that fills the live queue's worth of slots must still leave the
// full live queue free, like a snapshot subscription.
func TestReplayLeavesLiveQueueRoom(t *testing.T) {
	h := NewWithJournal(2, 10, 1024)
	h.Publish(ev(t, `{"seq":1,"type":"hello"}`))
	epoch, _ := h.Cursor()
	h.Publish(ev(t, `{"seq":2,"type":"trade"}`))
	h.Publish(ev(t, `{"seq":3,"type":"trade"}`))
	s, err := h.SubscribeAfter(Filter{}, epoch, 1) // replays 2 == queueLen
	if err != nil {
		t.Fatal(err)
	}
	h.Publish(ev(t, `{"seq":4,"type":"trade"}`))
	h.Publish(ev(t, `{"seq":5,"type":"trade"}`))
	if got := drain(s); len(got) != 4 {
		t.Fatalf("got %d events, want 4 (2 replayed + 2 live): %v", len(got), got)
	}
	if s.Err() != nil {
		t.Fatalf("dropped: %v", s.Err())
	}
}

// A gateway reading the Kafka log takes the epoch from the events, so every
// gateway on the same log agrees on cursors; Restore loads a checkpoint.
func TestEpochFromLogAndRestore(t *testing.T) {
	h := NewWithJournal(8, 4, 1<<20)
	h.Publish(ev(t, `{"epoch":"e1","seq":1,"type":"hello","symbols":["A"]}`))
	if epoch, _ := h.Cursor(); epoch != "e1" {
		t.Fatalf("epoch %q, want e1 from the hello", epoch)
	}

	h.Restore("e2", 50, []feed.Event{
		ev(t, `{"epoch":"e2","seq":40,"type":"hello","snapshot":true,"symbols":["A"]}`),
		ev(t, `{"epoch":"e2","seq":48,"type":"bbo","sym":"A"}`),
	})
	if epoch, seq := h.Cursor(); epoch != "e2" || seq != 50 {
		t.Fatalf("cursor after restore = %s %d", epoch, seq)
	}
	if _, bbo, err := h.Snapshot("A"); err != nil || string(bbo) != `{"epoch":"e2","seq":48,"type":"bbo","sym":"A"}` {
		t.Fatalf("snapshot after restore: %s %v", bbo, err)
	}
	// Live events continue the restored seq without being treated as a gap.
	for i := 51; i <= 56; i++ {
		h.Publish(ev(t, fmt.Sprintf(`{"epoch":"e2","seq":%d,"type":"trade","sym":"A"}`, i)))
	}
	for _, tc := range []struct {
		epoch string
		seq   uint64
		want  error
	}{
		{"e1", 55, ErrEpochMismatch},
		{"e2", 57, ErrCursorAhead},
		{"e2", 50, ErrCursorExpired}, // journal holds 53..56
	} {
		if _, err := h.SubscribeAfter(Filter{}, tc.epoch, tc.seq); !errors.Is(err, tc.want) || !errors.Is(err, ErrReplayUnavailable) {
			t.Errorf("SubscribeAfter(%s, %d) = %v, want %v", tc.epoch, tc.seq, err, tc.want)
		}
	}
	s, err := h.SubscribeAfter(Filter{}, "e2", 54)
	if err != nil || len(drain(s)) != 2 {
		t.Fatalf("in-journal replay: %v", err)
	}

	h.Restore("e3", 7, nil) // bridge was disconnected at the checkpoint
	if st := h.Stats(); st.EngineReady {
		t.Fatal("a checkpoint without hello must not report ready")
	}
}

// A subscriber that connected before the checkpoint was restored gets the
// restored snapshot before any live event.
func TestRestoreSendsSnapshotToEarlySubscribers(t *testing.T) {
	h := NewWithJournal(8, 4, 1<<20)
	s := h.Subscribe(Filter{})
	h.Restore("e1", 2, []feed.Event{
		ev(t, `{"epoch":"e1","seq":1,"type":"hello","snapshot":true,"symbols":["A"]}`),
		ev(t, `{"epoch":"e1","seq":2,"type":"depth","sym":"A"}`),
	})
	h.Publish(ev(t, `{"epoch":"e1","seq":3,"type":"trade","sym":"A"}`))
	got := drain(s)
	if len(got) != 3 || !strings.Contains(got[0], "hello") || !strings.Contains(got[1], "depth") || !strings.Contains(got[2], "trade") {
		t.Fatalf("subscriber got %v, want hello, depth, trade", got)
	}
}

// A new epoch's hello drops books from the previous epoch, even without a
// disconnect marker in between (the bridge crashed).
func TestHelloDropsOldEpochBooks(t *testing.T) {
	h := New(8)
	h.Publish(ev(t, `{"epoch":"e1","seq":1,"type":"hello","symbols":["A"]}`))
	h.Publish(ev(t, `{"epoch":"e1","seq":2,"type":"depth","sym":"A"}`))
	h.Publish(ev(t, `{"epoch":"e2","seq":1,"type":"hello","snapshot":true,"symbols":["B"]}`))
	if depth, _, err := h.Snapshot("A"); err == nil && depth != nil {
		t.Fatalf("A still served from the old epoch: %s", depth)
	}
}

// With a queue of 1, subscribers that wait for state (SubscribeReady) and
// subscribers after the restore both get the whole restored snapshot.
func TestSubscribeReadyGetsWholeRestoredSnapshot(t *testing.T) {
	h := New(1)
	early := make(chan *Subscriber)
	go func() {
		s, err := h.SubscribeReady(context.Background(), Filter{})
		if err != nil {
			t.Error(err)
		}
		early <- s
	}()
	time.Sleep(20 * time.Millisecond)
	h.Restore("e1", 3, []feed.Event{
		ev(t, `{"epoch":"e1","seq":1,"type":"hello","snapshot":true,"symbols":["A"]}`),
		ev(t, `{"epoch":"e1","seq":2,"type":"depth","sym":"A"}`),
		ev(t, `{"epoch":"e1","seq":3,"type":"bbo","sym":"A"}`),
	})
	subs := []*Subscriber{<-early, h.Subscribe(Filter{})}
	for i, s := range subs {
		if got := drain(s); len(got) != 3 {
			t.Errorf("subscriber %d got %d messages, want 3", i, len(got))
		}
	}
	if n := h.Stats().Subscribers; n != 2 {
		t.Fatalf("%d subscribers registered, want 2", n)
	}

	// Waiting ends with ctx.
	h.Reset()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := h.SubscribeReady(ctx, Filter{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("SubscribeReady on an unready hub: %v", err)
	}
}

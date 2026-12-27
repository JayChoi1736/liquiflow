package hub

import (
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

func intervalEvent(typ, sym, data string, seq uint64) feed.Event {
	return feed.Event{Type: typ, Sym: sym, Raw: []byte(data), Seq: seq}
}

func intervalHello(epoch, label string, symbols ...string) feed.Event {
	return feed.Event{Type: feed.TypeHello, Raw: []byte(label), Seq: 1, Epoch: epoch, Symbols: symbols}
}

func wantIntervalEvents(t *testing.T, sub *Subscriber, want ...string) {
	t.Helper()
	if got := drain(sub); !slices.Equal(got, want) {
		t.Fatalf("events = %q, want %q", got, want)
	}
}

func TestIntervalIdleWindowOrderAndCurrentSnapshot(t *testing.T) {
	for _, tc := range []struct {
		interval Interval
		length   time.Duration
	}{{Interval100ms, 100 * time.Millisecond}, {Interval250ms, 250 * time.Millisecond}, {Interval1s, time.Second}} {
		t.Run(tc.length.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := New(32)
				h.Publish(intervalHello("e1", "hello", "A", "B"))
				f := LiveFilter{Interval: tc.interval}
				first, second, raw := h.SubscribeLive(f), h.SubscribeLive(f), h.Subscribe(Filter{})
				for _, sub := range []*Subscriber{first, second, raw} {
					defer h.Unsubscribe(sub)
					wantIntervalEvents(t, sub, "hello")
				}
				replay, err := h.SubscribeAfter(Filter{}, "e1", 1)
				if err != nil {
					t.Fatal(err)
				}
				defer h.Unsubscribe(replay)

				h.Publish(intervalEvent(feed.TypeTrade, "A", "trade 1", 2)) // opens the window
				time.Sleep(tc.length / 2)
				old := intervalEvent(feed.TypeBBO, "A", "old bbo A", 2)
				old.Snapshot = true
				h.Publish(old)
				depth := intervalEvent(feed.TypeDepth, "A", "depth A", 2)
				depth.Snapshot = true
				h.Publish(depth)
				h.Publish(intervalEvent(feed.TypeOrder, "A", "order", 3))
				h.Publish(intervalEvent(feed.TypeBBO, "B", "bbo B", 4))
				latest := intervalEvent(feed.TypeBBO, "A", "latest bbo A", 2)
				latest.Snapshot = true
				h.Publish(latest)
				h.Publish(intervalEvent(feed.TypeTrade, "A", "trade 2", 5))
				d, b, err := h.Snapshot("A")
				if err != nil || string(d) != "depth A" || string(b) != "latest bbo A" {
					t.Fatalf("snapshot = %q, %q, %v", d, b, err)
				}
				wantRaw := []string{"trade 1", "old bbo A", "depth A", "order", "bbo B", "latest bbo A", "trade 2"}
				wantIntervalEvents(t, raw, wantRaw...)
				wantIntervalEvents(t, replay, wantRaw...)
				if got := h.IntervalReplaced(); got != 1 {
					t.Fatalf("replaced = %d, want one overwrite shared by both clients", got)
				}

				time.Sleep(tc.length/2 - time.Nanosecond)
				wantIntervalEvents(t, first)
				wantIntervalEvents(t, second)
				time.Sleep(time.Nanosecond)
				synctest.Wait()
				for _, sub := range []*Subscriber{first, second} {
					wantIntervalEvents(t, sub, "trade 1", "depth A", "order", "bbo B", "latest bbo A", "trade 2")
				}
			})
		})
	}
}

func TestIntervalSnapshotIsLiveRegistrationCut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := New(16)
		h.Publish(intervalHello("e1", "hello", "A"))
		f := LiveFilter{Interval: Interval100ms}
		first := h.SubscribeLive(f)
		defer h.Unsubscribe(first)
		wantIntervalEvents(t, first, "hello")
		h.Publish(intervalEvent(feed.TypeTrade, "A", "pre-join trade", 2))
		h.Publish(intervalEvent(feed.TypeDepth, "A", "pre-join depth", 3))
		h.Publish(intervalEvent(feed.TypeBBO, "A", "pre-join bbo", 4))
		time.Sleep(50 * time.Millisecond)
		second, err := h.SubscribeLiveReady(t.Context(), f)
		if err != nil {
			t.Fatal(err)
		}
		defer h.Unsubscribe(second)
		wantIntervalEvents(t, second, "hello", "pre-join depth", "pre-join bbo")
		h.Publish(intervalEvent(feed.TypeOrder, "A", "post-join order", 5))
		h.Publish(intervalEvent(feed.TypeBBO, "A", "post-join bbo", 6))
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		wantIntervalEvents(t, first, "pre-join trade", "pre-join depth", "post-join order", "post-join bbo")
		wantIntervalEvents(t, second, "post-join order", "post-join bbo")
	})
}

func TestIntervalFlushesBeforeHelloResetAndRestore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := New(16)
		h.Publish(intervalHello("e1", "hello A", "OLD"))
		sub := h.SubscribeLive(LiveFilter{Filter: Filter{SymbolGlobs: []string{"NEW-*"}}, Interval: Interval250ms})
		defer h.Unsubscribe(sub)
		wantIntervalEvents(t, sub, "hello A")
		h.Publish(intervalEvent(feed.TypeBBO, "OLD", "nonmatching quote", 2))
		h.Publish(intervalEvent(feed.TypeHeartbeat, "", "global heartbeat", 3))
		h.Reset()
		wantIntervalEvents(t, sub, "global heartbeat")
		h.Publish(intervalHello("e2", "hello B", "NEW-B"))
		wantIntervalEvents(t, sub, "hello B")
		h.Publish(intervalEvent(feed.TypeOrder, "NEW-B", "order B", 2))
		h.Publish(intervalEvent(feed.TypeBBO, "NEW-B", "quote B", 3))
		h.Publish(intervalHello("e3", "hello C", "NEW-C"))
		wantIntervalEvents(t, sub, "order B", "quote B", "hello C")
		h.Publish(intervalEvent(feed.TypeTrade, "NEW-C", "trade C", 2))
		h.Restore("e4", 8, []feed.Event{
			intervalHello("e4", "restored hello", "NEW-D"),
			intervalEvent(feed.TypeDepth, "NEW-D", "restored depth", 8),
		})
		wantIntervalEvents(t, sub, "trade C", "restored hello", "restored depth")
		time.Sleep(250 * time.Millisecond)
		synctest.Wait()
		wantIntervalEvents(t, sub)
	})
}

func TestIntervalLastUnsubscribeAndOverflowRetireCohort(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := New(1)
		h.Publish(intervalHello("e1", "hello", "A"))
		f := LiveFilter{Interval: Interval100ms}
		old := h.SubscribeLive(f)
		h.Publish(intervalEvent(feed.TypeTrade, "A", "discarded old trade", 2))
		time.Sleep(50 * time.Millisecond)
		h.Unsubscribe(old)
		h.Unsubscribe(old)
		wantIntervalEvents(t, old, "hello")
		if _, open := <-old.C; open || old.Err() != nil {
			t.Fatalf("old subscriber: open=%t err=%v", open, old.Err())
		}
		if len(h.cohorts) != 0 {
			t.Fatal("unsubscribed cohort survived")
		}
		slow := h.SubscribeLive(f) // leave even its initial hello undrained
		defer h.Unsubscribe(slow)
		h.Publish(intervalEvent(feed.TypeTrade, "A", "queued trade", 3))
		h.Publish(intervalEvent(feed.TypeOrder, "A", "overflowing order", 4))
		time.Sleep(50 * time.Millisecond) // the old window's deadline
		synctest.Wait()
		if got := len(slow.C); got != 1 {
			t.Fatalf("old timer affected new window: queued messages = %d", got)
		}
		time.Sleep(50 * time.Millisecond)
		synctest.Wait() // must return even though nothing is draining slow.C
		if st := h.Stats(); st.Subscribers != 0 || st.Dropped != 1 {
			t.Fatalf("overflow stats = %+v", st)
		}
		if len(h.cohorts) != 0 {
			t.Fatal("overflowed cohort survived")
		}
		wantIntervalEvents(t, slow, "hello", "queued trade")
		if _, open := <-slow.C; open || !errors.Is(slow.Err(), ErrSlowConsumer) {
			t.Fatalf("slow subscriber: open=%t err=%v", open, slow.Err())
		}
	})
}

package hub

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

func TestIntervalPacedReliableEventsBypassTinyQueueWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := New(2)
		h.Publish(intervalHello("e1", "hello", "A"))
		raw, limited := h.Subscribe(Filter{}), h.SubscribeLive(LiveFilter{Interval: Interval1s})
		defer h.Unsubscribe(raw)
		defer h.Unsubscribe(limited)
		rawEvents, limitedEvents := collectIntervalEvents(raw), collectIntervalEvents(limited)
		want := []string{"hello"}
		for i := range 8 {
			typ := feed.TypeTrade
			if i%2 != 0 {
				typ = feed.TypeOrder
			}
			label := fmt.Sprintf("event %d", i)
			want = append(want, label)
			h.Publish(intervalEvent(typ, "A", label, uint64(i+2)))
			synctest.Wait()
			if !slices.Equal(*rawEvents, want) || !slices.Equal(*limitedEvents, want) || h.Stats().Dropped != 0 {
				t.Fatalf("raw=%q, interval=%q, want=%q, stats=%+v", *rawEvents, *limitedEvents, want, h.Stats())
			}
			time.Sleep(100 * time.Millisecond)
		}
	})
}

func TestIntervalMixedBatchIsolatesFullSubscriber(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := New(1)
		h.Publish(intervalHello("e1", "hello", "A"))
		f := LiveFilter{Interval: Interval100ms}
		fast, slow := h.SubscribeLive(f), h.SubscribeLive(f)
		trades := h.SubscribeLive(LiveFilter{Filter: Filter{Types: map[string]bool{feed.TypeTrade: true}}, Interval: f.Interval})
		defer h.Unsubscribe(fast)
		defer h.Unsubscribe(slow)
		defer h.Unsubscribe(trades)
		fastEvents, tradeEvents := collectIntervalEvents(fast), collectIntervalEvents(trades)
		wantFast := []string{"hello", "depth", "trade 1", "latest bbo", "order", "trade 2"}
		h.Publish(intervalEvent(feed.TypeBBO, "A", "old bbo", 2))
		h.Publish(intervalEvent(feed.TypeDepth, "A", "depth", 3))
		h.Publish(intervalEvent(feed.TypeTrade, "A", "trade 1", 4))
		h.Publish(intervalEvent(feed.TypeBBO, "A", "latest bbo", 5))
		h.Publish(intervalEvent(feed.TypeOrder, "A", "order", 6))
		synctest.Wait()
		if !slices.Equal(*fastEvents, []string{"hello"}) || !slices.Equal(*tradeEvents, []string{"hello", "trade 1"}) {
			t.Fatalf("before deadline fast=%q trade-only=%q", *fastEvents, *tradeEvents)
		}
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		if slow.drain == nil || len(slow.C) != cap(slow.C) {
			t.Fatal("paused subscriber should have a drain blocked on its full output queue")
		}
		now := time.Now()
		h.Publish(intervalEvent(feed.TypeTrade, "A", "trade 2", 7))
		synctest.Wait()
		if !time.Now().Equal(now) || h.Stats().Dropped != 0 || !slices.Equal(*fastEvents, wantFast) ||
			!slices.Equal(*tradeEvents, []string{"hello", "trade 1", "trade 2"}) {
			t.Fatalf("paused peer affected publish: fast=%q trade-only=%q stats=%+v", *fastEvents, *tradeEvents, h.Stats())
		}
		// Resuming before the stall deadline preserves the order across batches.
		slowEvents := collectIntervalEvents(slow)
		synctest.Wait()
		if !slices.Equal(*slowEvents, wantFast) || slow.drain != nil || h.Stats().Dropped != 0 {
			t.Fatalf("resumed subscriber got %q, want %q, stats=%+v", *slowEvents, wantFast, h.Stats())
		}
	})
}

func TestIntervalBlockedDrainCancellation(t *testing.T) {
	for _, tc := range []struct {
		name string
		drop bool
	}{{"unsubscribe", false}, {"backlog overflow", true}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := New(1)
				h.Publish(intervalHello("e1", "hello", "A"))
				sub := h.SubscribeLive(LiveFilter{Interval: Interval1s})
				defer h.Unsubscribe(sub)
				h.Publish(intervalEvent(feed.TypeBBO, "A", "quote", 2))
				h.Publish(intervalEvent(feed.TypeTrade, "A", "blocked", 3))
				time.Sleep(time.Second)
				synctest.Wait()
				d := sub.drain
				if d == nil || len(sub.C) != cap(sub.C) {
					t.Fatal("expected a blocked drain")
				}
				now := time.Now()
				var wantErr error
				var dropped uint64
				if tc.drop {
					h.Publish(intervalEvent(feed.TypeTrade, "A", "pending", 4))
					h.Publish(intervalEvent(feed.TypeOrder, "A", "overflow", 5))
					wantErr, dropped = ErrSlowConsumer, 1
				} else {
					h.Unsubscribe(sub)
				}
				synctest.Wait()
				select {
				case <-d.done:
				default:
					t.Fatal("blocked drain did not stop")
				}
				wantIntervalEvents(t, sub, "hello", "quote")
				if _, open := <-sub.C; open || !errors.Is(sub.Err(), wantErr) {
					t.Fatalf("closed subscriber: open=%t, err=%v, want %v", open, sub.Err(), wantErr)
				}
				if st := h.Stats(); !time.Now().Equal(now) || len(h.cohorts) != 0 || st.Subscribers != 0 || st.Dropped != dropped {
					t.Fatalf("unexpected cancellation time or state: stats=%+v, cohorts=%d", st, len(h.cohorts))
				}
			})
		})
	}
}

// Inspect the returned slice only after synctest.Wait.
func collectIntervalEvents(sub *Subscriber) *[]string {
	var got []string
	go func() {
		for msg := range sub.C {
			got = append(got, string(msg))
		}
	}()
	return &got
}

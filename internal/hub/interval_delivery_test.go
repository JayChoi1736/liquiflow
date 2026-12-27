package hub

import (
	"errors"
	"fmt"
	"slices"
	"sync"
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
		rawEvents := collectIntervalEvents(raw, nil, 0)
		limitedEvents := collectIntervalEvents(limited, nil, 0)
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
			if gotRaw, gotLimited := rawEvents(), limitedEvents(); !slices.Equal(gotRaw, want) || !slices.Equal(gotLimited, want) || h.Stats().Dropped != 0 {
				t.Fatalf("raw=%q, interval=%q, want=%q, stats=%+v", gotRaw, gotLimited, want, h.Stats())
			}
			time.Sleep(100 * time.Millisecond)
		}
	})
}

func TestIntervalPacedDeliveryParity(t *testing.T) {
	rows := []struct {
		name     string
		interval Interval
		shape    byte
	}{
		{"A_no_quotes", Interval1s, 'A'},
		{"B_one_quote", Interval1s, 'B'},
		{"C_five_windows", Interval1s, 'C'},
		{"D_many_symbols", Interval1s, 'D'},
		{"E_one_quote_100ms", Interval100ms, 'B'},
		{"E_one_quote_250ms", Interval250ms, 'B'},
		{"E_one_quote_1s", Interval1s, 'B'},
		{"E_many_symbols_100ms", Interval100ms, 'D'},
		{"E_many_symbols_250ms", Interval250ms, 'D'},
		{"E_many_symbols_1s", Interval1s, 'D'},
		{"F_hello_restore", Interval250ms, 'F'},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const readPace = 75 * time.Millisecond
				queueLen := 2
				if tc.shape == 'F' {
					queueLen = 12
				}
				h := New(queueLen)
				syms := []string{"A"}
				if tc.shape == 'D' {
					for i := range 11 {
						syms = append(syms, fmt.Sprintf("S%02d", i))
					}
				}
				h.Publish(intervalHello("e1", "hello", syms...))
				n := uint64(1)
				if tc.shape == 'D' {
					// Seed book state so the raw control's normal snapshot-sized
					// queue can accept the input's simultaneous quotes too.
					for _, sym := range syms {
						n++
						h.Publish(intervalEvent(feed.TypeBBO, sym, "snapshot "+sym, n))
					}
				}
				raw, limited := h.Subscribe(Filter{}), h.SubscribeLive(LiveFilter{Interval: tc.interval})
				defer h.Unsubscribe(raw)
				defer h.Unsubscribe(limited)
				var start chan struct{}
				if tc.shape == 'F' {
					start = make(chan struct{})
				}
				readRaw := collectIntervalEvents(raw, start, readPace)
				readLimited := collectIntervalEvents(limited, start, readPace)
				time.Sleep(time.Duration(len(syms)+2) * readPace)
				prefix := len(readRaw())
				if init := readLimited(); !slices.Equal(init, readRaw()) {
					t.Fatalf("initial snapshot: raw=%q interval=%q", readRaw(), init)
				}

				var input []feed.Event
				if tc.shape == 'F' {
					input = append(input, intervalHello("e1", "hello", syms...))
				}
				publish := func(typ, sym, label string) {
					n++
					ev := intervalEvent(typ, sym, label, n)
					input = append(input, ev)
					h.Publish(ev)
				}
				pace := func(i int) {
					typ := feed.TypeTrade
					if i%2 != 0 {
						typ = feed.TypeOrder
					}
					publish(typ, "A", fmt.Sprintf("reliable %d", i))
					time.Sleep(100 * time.Millisecond)
				}
				var stale []string
				switch tc.shape {
				case 'A':
					for i := range 8 {
						pace(i)
					}
				case 'B':
					publish(feed.TypeBBO, "A", "first bbo")
					time.Sleep(10 * time.Millisecond)
					for i := range 15 {
						pace(i)
					}
				case 'C':
					for w := range 5 {
						publish(feed.TypeBBO, "A", fmt.Sprintf("bbo %d", w))
						time.Sleep(10 * time.Millisecond)
						publish(feed.TypeDepth, "A", fmt.Sprintf("depth %d", w))
						for i := range 10 {
							pace(10*w + i)
						}
					}
				case 'D':
					pace(0)
					for _, sym := range syms {
						publish(feed.TypeBBO, sym, "due "+sym)
					}
					for i := 1; i <= 24; i++ {
						pace(i)
					}
				case 'F':
					publish(feed.TypeBBO, "A", "old due bbo")
					time.Sleep(time.Duration(tc.interval))
					synctest.Wait()
					publish(feed.TypeTrade, "A", "trade before hello")
					hello := intervalHello("e2", "second hello", "A")
					input = append(input, hello)
					h.Publish(hello)
					n = hello.Seq
					publish(feed.TypeDepth, "A", "old depth")
					time.Sleep(time.Duration(tc.interval))
					synctest.Wait()
					publish(feed.TypeOrder, "A", "order before restore")
					hello = intervalHello("e3", "restored hello", "A")
					depth := intervalEvent(feed.TypeDepth, "A", "restored depth", 8)
					bbo := intervalEvent(feed.TypeBBO, "A", "restored bbo", 8)
					input = append(input, hello, depth, bbo)
					h.Restore("e3", 8, []feed.Event{hello, depth, bbo})
					n = 8
					publish(feed.TypeTrade, "A", "trade after restore")
					stale = []string{"old due bbo", "old depth"}
					close(start)
				}
				time.Sleep(time.Duration(tc.interval) + time.Duration(len(input))*readPace)
				synctest.Wait()
				assertIntervalParity(t, h, input, readRaw()[prefix:], readLimited()[prefix:], stale)
			})
		})
	}
}

func assertIntervalParity(t *testing.T, h *Hub, input []feed.Event, raw, limited, stale []string) {
	t.Helper()
	var wantRaw, wantReliable, gotReliable []string
	isQuote := func(ev feed.Event) bool { return ev.Type == feed.TypeBBO || ev.Type == feed.TypeDepth }
	byLabel := make(map[string]feed.Event)
	earlierReliable := make(map[string]int)
	for _, ev := range input {
		label := string(ev.Raw)
		wantRaw = append(wantRaw, label)
		byLabel[label] = ev
		if isQuote(ev) {
			earlierReliable[label] = len(wantReliable)
		} else {
			wantReliable = append(wantReliable, label)
		}
	}
	latest := make(map[quoteKey]string)
	for _, label := range limited {
		ev, ok := byLabel[label]
		if !ok || slices.Contains(stale, label) {
			t.Fatalf("unexpected interval event %q", label)
		}
		if isQuote(ev) {
			if len(gotReliable) < earlierReliable[label] {
				t.Fatalf("quote %q overtook a reliable event: got %q, want preceding %q", label, gotReliable, wantReliable[:earlierReliable[label]])
			}
			latest[quoteKey{ev.Sym, ev.Type}] = label
		} else {
			gotReliable = append(gotReliable, label)
		}
	}
	if !slices.Equal(raw, wantRaw) || !slices.Equal(gotReliable, wantReliable) || h.Stats().Dropped != 0 {
		t.Fatalf("raw=%q want=%q, reliable=%q want=%q, stats=%+v", raw, wantRaw, gotReliable, wantReliable, h.Stats())
	}
	for _, sym := range h.Symbols() {
		d, b, err := h.Snapshot(sym)
		if err != nil && !errors.Is(err, ErrUnknownSymbol) {
			t.Fatal(err)
		}
		if latest[quoteKey{sym, feed.TypeDepth}] != string(d) || latest[quoteKey{sym, feed.TypeBBO}] != string(b) {
			t.Fatalf("%s: quotes %q, %q do not match book %q, %q", sym, latest[quoteKey{sym, feed.TypeDepth}], latest[quoteKey{sym, feed.TypeBBO}], d, b)
		}
	}
}

func TestIntervalPausedReaderReceivesOnlyNewestDueQuotes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := New(1)
		h.Publish(intervalHello("e1", "hello", "A", "B"))
		f := LiveFilter{Interval: Interval100ms}
		fast, paused := h.SubscribeLive(f), h.SubscribeLive(f)
		defer h.Unsubscribe(fast)
		defer h.Unsubscribe(paused)
		fastEvents := collectIntervalEvents(fast, nil, 0)
		wantIntervalEvents(t, paused, "hello")
		h.Publish(intervalEvent(feed.TypeBBO, "B", "quiet symbol", 2))
		h.Publish(intervalEvent(feed.TypeBBO, "A", "old A", 3))
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		h.Publish(intervalEvent(feed.TypeTrade, "A", "trade", 4))
		synctest.Wait() // The sender now waits on the trade, not the old quote.
		h.Publish(intervalEvent(feed.TypeBBO, "A", "new A", 5))
		time.Sleep(400 * time.Millisecond)
		synctest.Wait()
		if want := []string{"hello", "quiet symbol", "old A", "trade", "new A"}; !slices.Equal(fastEvents(), want) {
			t.Fatalf("fast reader = %q, want %q", fastEvents(), want)
		}
		wantIntervalEvents(t, paused, "trade", "quiet symbol", "new A")
		if st := h.Stats(); st.Subscribers != 2 || st.Dropped != 0 {
			t.Fatalf("paused reader was dropped: %+v", st)
		}
	})
}

func TestIntervalReliableOverflowIsolatesReaders(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := New(1)
		h.Publish(intervalHello("e1", "hello", "A"))
		f := LiveFilter{Interval: Interval1s}
		fast, slow := h.SubscribeLive(f), h.SubscribeLive(f)
		defer h.Unsubscribe(fast)
		defer h.Unsubscribe(slow)
		wantIntervalEvents(t, fast, "hello")
		wantIntervalEvents(t, slow, "hello")
		h.Publish(intervalEvent(feed.TypeBBO, "A", "quote", 2))
		time.Sleep(time.Second)
		wantIntervalEvents(t, fast, "quote")
		now := time.Now()
		wantSlow := make([]string, 0, cap(slow.sender.reliable)+1)
		for i := range cap(slow.sender.reliable) + 2 {
			label := fmt.Sprintf("trade %d", i)
			h.Publish(intervalEvent(feed.TypeTrade, "A", label, uint64(i+3)))
			wantIntervalEvents(t, fast, label)
			if i < cap(slow.sender.reliable)+1 {
				wantSlow = append(wantSlow, label)
			}
		}
		if st := h.Stats(); !time.Now().Equal(now) || st.Subscribers != 1 || st.Dropped != 1 {
			t.Fatalf("paused peer affected publish: %+v", st)
		}
		wantIntervalEvents(t, slow, wantSlow...)
		if _, open := <-slow.C; open || !errors.Is(slow.Err(), ErrSlowConsumer) {
			t.Fatalf("slow subscriber: open=%t err=%v", open, slow.Err())
		}
	})
}

func TestIntervalBlockedSenderCancellation(t *testing.T) {
	for _, quote := range []bool{true, false} {
		t.Run(fmt.Sprintf("quote=%t", quote), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := New(1)
				h.Publish(intervalHello("e1", "hello", "A"))
				sub := h.SubscribeLive(LiveFilter{Interval: Interval1s})
				wantIntervalEvents(t, sub, "hello")
				h.Publish(intervalEvent(feed.TypeBBO, "A", "due", 2))
				time.Sleep(time.Second)
				synctest.Wait()
				if !quote {
					h.Publish(intervalEvent(feed.TypeTrade, "A", "blocked trade", 3))
					synctest.Wait()
				}
				h.Publish(intervalEvent(feed.TypeBBO, "A", "not due", 4))
				h.mu.Lock()
				timer := h.cohorts[Interval1s].window.timer
				h.mu.Unlock()
				now := time.Now()
				h.Unsubscribe(sub)
				<-sub.sender.done
				if _, open := <-sub.C; open || sub.Err() != nil || cohortCount(h) != 0 || timer.Stop() || !time.Now().Equal(now) {
					t.Fatalf("unsubscribe did not stop sender and timer: open=%t, err=%v", open, sub.Err())
				}
			})
		})
	}
}

func collectIntervalEvents(sub *Subscriber, start <-chan struct{}, pace time.Duration) func() []string {
	var mu sync.Mutex
	var got []string
	go func() {
		if start != nil {
			<-start
		}
		for msg := range sub.C {
			mu.Lock()
			got = append(got, string(msg))
			mu.Unlock()
			if pace != 0 {
				time.Sleep(pace)
			}
		}
	}()
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(got)
	}
}

func cohortCount(h *Hub) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.cohorts)
}

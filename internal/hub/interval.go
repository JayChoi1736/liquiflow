package hub

import (
	"cmp"
	"slices"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

// Interval is a live quote window; zero delivers events without throttling.
type Interval time.Duration

const (
	Interval100ms Interval = Interval(100 * time.Millisecond)
	Interval250ms Interval = Interval(250 * time.Millisecond)
	Interval1s    Interval = Interval(time.Second)
)

// LiveFilter configures a snapshot subscription. Cursor subscriptions use Filter.
type LiveFilter struct {
	Filter
	Interval Interval
}

// All cohort state is protected by Hub.mu. The arrival ordinal is independent
// of engine seq, which can be reused (e.g. by checkpoint snapshots).
type intervalCohort struct {
	interval Interval
	subs     map[*Subscriber]struct{}
	arrival  uint64
	window   *intervalWindow
}

type intervalWindow struct {
	deadline time.Time
	timer    *time.Timer
	reliable []intervalItem
	latest   map[quoteKey]intervalItem
}

type intervalItem struct {
	arrival uint64
	event   feed.Event
}

type quoteKey struct{ sym, typ string }

// IntervalReplaced returns quote overwrites summed across interval cohorts.
func (h *Hub) IntervalReplaced() uint64 { return h.replaced.Load() }

func (h *Hub) joinIntervalLocked(s *Subscriber) {
	if h.cohorts == nil {
		h.cohorts = make(map[Interval]*intervalCohort)
	}
	interval := s.interval
	c := h.cohorts[interval]
	if c == nil {
		c = &intervalCohort{interval: interval, subs: make(map[*Subscriber]struct{})}
		h.cohorts[interval] = c
	}
	// The snapshot precedes this cut; only later live events can follow it.
	s.cut = c.arrival
	c.subs[s] = struct{}{}
}

func (h *Hub) publishIntervalsLocked(ev feed.Event) {
	switch ev.Type {
	case feed.TypeBook:
		return
	case feed.TypeHello:
		for _, c := range h.cohorts {
			for sub := range c.subs {
				h.sendLocked(sub, ev.Raw)
			}
		}
		return
	}

	now := time.Now()
	for _, c := range h.cohorts {
		// If the timer is runnable but hasn't acquired the lock yet, don't put
		// an event arriving after the deadline into the old window.
		if c.window != nil && !now.Before(c.window.deadline) {
			h.flushIntervalLocked(c)
			if len(c.subs) == 0 {
				continue
			}
		}
		w := c.window
		if w == nil {
			w = &intervalWindow{deadline: now.Add(time.Duration(c.interval))}
			c.window = w
			w.timer = time.AfterFunc(time.Until(w.deadline), func() {
				h.mu.Lock()
				defer h.mu.Unlock()
				if h.cohorts[c.interval] == c && c.window == w {
					h.flushIntervalLocked(c)
				}
			})
		}
		c.arrival++
		item := intervalItem{arrival: c.arrival, event: ev}
		switch ev.Type {
		case feed.TypeDepth, feed.TypeBBO:
			if w.latest == nil {
				w.latest = make(map[quoteKey]intervalItem)
			}
			key := quoteKey{ev.Sym, ev.Type}
			if _, exists := w.latest[key]; exists {
				h.replaced.Add(1)
			}
			w.latest[key] = item
		default:
			w.reliable = append(w.reliable, item)
		}
	}
}

func (c *intervalCohort) takeWindow() *intervalWindow {
	w := c.window
	if w != nil {
		c.window = nil
		w.timer.Stop()
	}
	return w
}

func (h *Hub) flushIntervalsLocked() {
	for _, c := range h.cohorts {
		h.flushIntervalLocked(c)
	}
}

func (h *Hub) flushIntervalLocked(c *intervalCohort) {
	w := c.takeWindow()
	if w == nil {
		return
	}
	// Sort only the surviving quotes. Reliable events are already in arrival
	// order, so a linear merge restores their order relative to the quotes.
	quotes := make([]intervalItem, 0, len(w.latest))
	for _, item := range w.latest {
		quotes = append(quotes, item)
	}
	slices.SortFunc(quotes, func(a, b intervalItem) int { return cmp.Compare(a.arrival, b.arrival) })
	reliable := w.reliable
	for len(c.subs) != 0 && (len(reliable) != 0 || len(quotes) != 0) {
		var item *intervalItem
		if len(quotes) != 0 && (len(reliable) == 0 || quotes[0].arrival < reliable[0].arrival) {
			item, quotes = &quotes[0], quotes[1:]
		} else {
			item, reliable = &reliable[0], reliable[1:]
		}
		for sub := range c.subs {
			if item.arrival > sub.cut && sub.filter.match(&item.event) {
				h.sendLocked(sub, item.event.Raw)
			}
		}
	}
}

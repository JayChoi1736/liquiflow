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
	lastJoin uint64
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

// A delivery is one immediate message or a reference to a shared ordered
// batch. start excludes events already represented by a snapshot or sent live.
type intervalDelivery struct {
	msg   []byte
	batch []intervalItem
	start uint64
}

// The drain owns sends to C while active. Hub.mu protects pending and the
// handoff to and from direct sends. The drain never waits on C under mu.
type intervalDrain struct {
	pending []intervalDelivery
	stop    chan struct{}
	done    chan struct{}
}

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
	c.subs[s] = struct{}{}
	c.lastJoin = c.arrival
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
	quote := ev.Type == feed.TypeBBO || ev.Type == feed.TypeDepth
	for _, c := range h.cohorts {
		// A runnable timer may still be waiting for mu.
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
		}
		c.arrival++
		item := intervalItem{arrival: c.arrival, event: ev}
		if !quote {
			// Only a matching pending quote can prevent immediate delivery.
			held := false
			for sub := range c.subs {
				if sub.hold != 0 {
					held = true
				} else if sub.filter.match(&ev) {
					h.sendLocked(sub, ev.Raw)
				}
			}
			if held {
				w.reliable = append(w.reliable, item)
			}
			continue
		}

		if w.latest == nil {
			// Preserve the first-event deadline without a timer in quote-free windows.
			w.latest = make(map[quoteKey]intervalItem)
			w.timer = time.AfterFunc(time.Until(w.deadline), func() {
				h.mu.Lock()
				defer h.mu.Unlock()
				if h.cohorts[c.interval] == c && c.window == w {
					h.flushIntervalLocked(c)
				}
			})
		}
		key := quoteKey{ev.Sym, ev.Type}
		prev, replaced := w.latest[key]
		w.latest[key] = item
		if replaced {
			h.replaced.Add(1)
			// The previous quote already tested every subscriber that was present.
			if prev.arrival > c.lastJoin {
				continue
			}
		}
		for sub := range c.subs {
			if sub.hold == 0 && sub.filter.match(&ev) {
				sub.hold = item.arrival
			}
		}
	}
}

func (c *intervalCohort) takeWindow() *intervalWindow {
	w := c.window
	if w != nil {
		c.window = nil
		if w.timer != nil {
			w.timer.Stop()
		}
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
	if w == nil || len(w.latest) == 0 {
		return
	}
	// Sort only the surviving quotes, then merge them with reliable events
	// in arrival order. Each drain reads the resulting batch without mu.
	quotes := make([]intervalItem, 0, len(w.latest))
	for _, item := range w.latest {
		quotes = append(quotes, item)
	}
	slices.SortFunc(quotes, func(a, b intervalItem) int { return cmp.Compare(a.arrival, b.arrival) })
	batch := make([]intervalItem, 0, len(quotes)+len(w.reliable))
	reliable := w.reliable
	for _, q := range quotes {
		for len(reliable) != 0 && reliable[0].arrival < q.arrival {
			batch = append(batch, reliable[0])
			reliable = reliable[1:]
		}
		batch = append(batch, q)
	}
	batch = append(batch, reliable...)
	for sub := range c.subs {
		if start := sub.hold; start != 0 {
			sub.hold = 0
			h.queueIntervalLocked(sub, intervalDelivery{batch: batch, start: start})
		}
	}
}

func (h *Hub) restoreIntervalsLocked() {
	if h.hello == nil || len(h.cohorts) == 0 {
		return
	}
	snapshot := []intervalItem{{event: feed.Event{Type: feed.TypeHello, Raw: h.hello}}}
	for _, sym := range h.sortedSymbolsLocked() {
		b := h.books[sym]
		if b.depth != nil {
			snapshot = append(snapshot, intervalItem{event: feed.Event{Type: feed.TypeDepth, Sym: sym, Raw: b.depth}})
		}
		if b.bbo != nil {
			snapshot = append(snapshot, intervalItem{event: feed.Event{Type: feed.TypeBBO, Sym: sym, Raw: b.bbo}})
		}
	}
	for _, c := range h.cohorts {
		for sub := range c.subs {
			h.queueIntervalLocked(sub, intervalDelivery{batch: snapshot})
		}
	}
}

func (h *Hub) queueIntervalLocked(s *Subscriber, delivery intervalDelivery) bool {
	d := s.drain
	if d == nil {
		d = &intervalDrain{stop: make(chan struct{}), done: make(chan struct{})}
		s.drain = d
		go h.drainInterval(s, d, delivery)
		return true
	}
	// A single shared batch can be in flight without consuming the ordinary
	// backlog budget. Later deliveries still have a hard per-subscriber bound.
	if len(d.pending) == h.queueLen {
		h.dropLocked(s)
		return false
	}
	d.pending = append(d.pending, delivery)
	return true
}

func (h *Hub) drainInterval(s *Subscriber, d *intervalDrain, delivery intervalDelivery) {
	defer close(d.done)
	for {
		ok := d.deliver(s, delivery)
		h.mu.Lock()
		select {
		case <-d.stop:
			ok = false
		default:
			if !ok {
				h.dropLocked(s)
			}
		}
		if !ok {
			close(s.c)
			s.drain = nil
			h.mu.Unlock()
			return
		}
		if len(d.pending) == 0 {
			s.drain = nil
			h.mu.Unlock()
			return
		}
		delivery = d.pending[0]
		d.pending[0] = intervalDelivery{}
		d.pending = d.pending[1:]
		h.mu.Unlock()
	}
}

func (d *intervalDrain) deliver(s *Subscriber, delivery intervalDelivery) bool {
	if delivery.batch == nil {
		return d.send(s, delivery.msg)
	}
	for _, item := range delivery.batch {
		select {
		case <-d.stop:
			return false
		default:
		}
		if item.arrival >= delivery.start && s.filter.match(&item.event) && !d.send(s, item.event.Raw) {
			return false
		}
	}
	return true
}

func (d *intervalDrain) send(s *Subscriber, msg []byte) bool {
	select {
	case <-d.stop:
		return false
	default:
	}
	select {
	case s.c <- msg:
		return true
	default:
	}
	// A full C inside a batch is not yet evidence of a slow reader.
	t := time.NewTimer(time.Duration(s.interval))
	defer t.Stop()
	select {
	case <-d.stop:
		return false
	case s.c <- msg:
		return true
	case <-t.C:
		return false
	}
}

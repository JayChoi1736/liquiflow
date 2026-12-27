package hub

import (
	"cmp"
	"container/list"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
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

type intervalCohort struct {
	interval Interval
	subs     map[*Subscriber]struct{}
	arrival  uint64
	window   *intervalWindow
	due      atomic.Pointer[intervalQuotes]
}

type intervalWindow struct {
	deadline time.Time
	timer    *time.Timer
	latest   map[quoteKey]intervalQuote
}

type quoteKey struct{ sym, typ string }

type intervalQuote struct {
	key     quoteKey
	raw     []byte
	arrival uint64
}

// An immutable cohort view retains the latest due quote per key, sorted by
// arrival. A sender can miss windows without missing a key's last update.
type intervalQuotes struct {
	generation uint64
	items      []intervalQuote
}

type intervalSender struct {
	reliable chan []byte
	wake     chan struct{}
	stop     chan struct{}
	done     chan struct{}
	cancel   func()
}

// IntervalReplaced returns quote overwrites summed across interval cohorts.
func (h *Hub) IntervalReplaced() uint64 { return h.replaced.Load() }

func (h *Hub) joinIntervalLocked(s *Subscriber, capacity int) {
	if h.cohorts == nil {
		h.cohorts = make(map[Interval]*intervalCohort)
	}
	c := h.cohorts[s.interval]
	if c == nil {
		c = &intervalCohort{interval: s.interval, subs: make(map[*Subscriber]struct{})}
		c.due.Store(&intervalQuotes{})
		h.cohorts[s.interval] = c
	}
	// The extra slot covers a quote already handed off to the writer.
	d := &intervalSender{
		reliable: make(chan []byte, capacity+1), wake: make(chan struct{}, 1),
		stop: make(chan struct{}), done: make(chan struct{}),
	}
	d.cancel = sync.OnceFunc(func() { close(d.stop) })
	s.sender = d
	c.subs[s] = struct{}{}
	if h.hello != nil {
		d.reliable <- h.hello
	}
	go d.run(s, c, c.due.Load().generation, c.arrival, h.intervalSnapshotLocked())
}

func (h *Hub) publishIntervalsLocked(ev feed.Event) {
	if ev.Type == feed.TypeBook {
		return
	}
	now := time.Now()
	quote := ev.Type == feed.TypeBBO || ev.Type == feed.TypeDepth
	for _, c := range h.cohorts {
		if !quote {
			for sub := range c.subs {
				if sub.filter.match(&ev) {
					h.sendLocked(sub, ev.Raw)
				}
			}
			if ev.Type == feed.TypeHello || len(c.subs) == 0 {
				continue
			}
		}
		if c.window != nil && !now.Before(c.window.deadline) {
			h.flushIntervalLocked(c)
		}
		w := c.window
		if w == nil {
			w = &intervalWindow{deadline: now.Add(time.Duration(c.interval))}
			c.window = w
		}
		if !quote {
			continue
		}
		if w.latest == nil {
			w.latest = make(map[quoteKey]intervalQuote)
			w.timer = time.AfterFunc(time.Until(w.deadline), func() {
				h.mu.Lock()
				defer h.mu.Unlock()
				if h.cohorts[c.interval] == c && c.window == w {
					h.flushIntervalLocked(c)
				}
			})
		}
		key := quoteKey{ev.Sym, ev.Type}
		if _, replaced := w.latest[key]; replaced {
			h.replaced.Add(1)
		}
		c.arrival++
		w.latest[key] = intervalQuote{key: key, raw: ev.Raw, arrival: c.arrival}
	}
}

func (c *intervalCohort) takeWindow() *intervalWindow {
	w := c.window
	c.window = nil
	if w != nil && w.timer != nil {
		w.timer.Stop()
	}
	return w
}

func (h *Hub) resetIntervalsLocked() {
	for _, c := range h.cohorts {
		c.takeWindow()
		c.setDue(&intervalQuotes{generation: c.due.Load().generation + 1})
	}
}

func (h *Hub) flushIntervalLocked(c *intervalCohort) {
	w := c.takeWindow()
	if w == nil || len(w.latest) == 0 {
		return
	}
	prev := c.due.Load()
	items := make([]intervalQuote, 0, max(len(prev.items), len(w.latest)))
	for _, q := range prev.items {
		if _, replaced := w.latest[q.key]; !replaced {
			items = append(items, q)
		}
	}
	start := len(items)
	for _, q := range w.latest {
		items = append(items, q)
	}
	slices.SortFunc(items[start:], func(a, b intervalQuote) int { return cmp.Compare(a.arrival, b.arrival) })
	c.setDue(&intervalQuotes{generation: prev.generation, items: items})
}

func (c *intervalCohort) setDue(quotes *intervalQuotes) {
	c.due.Store(quotes)
	for s := range c.subs {
		select {
		case s.sender.wake <- struct{}{}:
		default:
		}
	}
}

func (h *Hub) intervalSnapshotLocked() []intervalQuote {
	if h.hello == nil {
		return nil
	}
	var quotes []intervalQuote
	for _, sym := range h.sortedSymbolsLocked() {
		b := h.books[sym]
		if b.depth != nil {
			quotes = append(quotes, intervalQuote{key: quoteKey{sym, feed.TypeDepth}, raw: b.depth})
		}
		if b.bbo != nil {
			quotes = append(quotes, intervalQuote{key: quoteKey{sym, feed.TypeBBO}, raw: b.bbo})
		}
	}
	return quotes
}

func (h *Hub) restoreIntervalsLocked() {
	if h.hello == nil || len(h.cohorts) == 0 {
		return
	}
	quotes := h.intervalSnapshotLocked()
	for _, c := range h.cohorts {
		for sub := range c.subs {
			h.sendLocked(sub, h.hello)
		}
		if len(c.subs) == 0 {
			continue
		}
		items := slices.Clone(quotes)
		for i := range items {
			c.arrival++
			items[i].arrival = c.arrival
		}
		c.setDue(&intervalQuotes{generation: c.due.Load().generation, items: items})
	}
}

// The sender owns its pending quotes. C is unbuffered so a quote can occupy
// only the write already in progress, never a slot in the reliable FIFO.
func (d *intervalSender) run(s *Subscriber, c *intervalCohort, generation, through uint64, initial []intervalQuote) {
	defer close(d.done)
	defer close(s.c)
	var pending list.List
	byKey := make(map[quoteKey]*list.Element)
	add := func(q intervalQuote) {
		if !s.filter.match(&feed.Event{Type: q.key.typ, Sym: q.key.sym}) {
			return
		}
		if e := byKey[q.key]; e != nil {
			e.Value = q
			pending.MoveToBack(e)
			return
		}
		byKey[q.key] = pending.PushBack(q)
	}
	for _, q := range initial {
		add(q)
	}

	var seen *intervalQuotes
	for {
		select {
		case <-d.stop:
			return
		default:
		}
		// Apply notifications before offering another quote, even if the
		// previous offer and a notification became ready together.
		select {
		case <-d.wake:
		default:
		}
		if view := c.due.Load(); view != seen {
			if view.generation != generation {
				generation = view.generation
				pending.Init()
				clear(byKey)
			}
			items := view.items
			start := sort.Search(len(items), func(i int) bool { return items[i].arrival > through })
			for _, q := range items[start:] {
				add(q)
				through = q.arrival
			}
			seen = view
		}
		// A reliable event older than the quote is already in the FIFO.
		select {
		case msg, ok := <-d.reliable:
			if !ok || !d.send(s, msg) {
				return
			}
			continue
		default:
		}
		var out chan []byte
		var q intervalQuote
		next := pending.Front()
		if next != nil {
			out = s.c
			q = next.Value.(intervalQuote)
		}
		select {
		case <-d.stop:
			return
		case <-d.wake:
		case msg, ok := <-d.reliable:
			if !ok || !d.send(s, msg) {
				return
			}
		case out <- q.raw:
			pending.Remove(next)
			delete(byKey, q.key)
		}
	}
}

func (d *intervalSender) send(s *Subscriber, msg []byte) bool {
	select {
	case <-d.stop:
		return false
	case s.c <- msg:
		return true
	}
}

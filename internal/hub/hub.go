// Package hub fans engine events out to many subscribers.
//
// The hub keeps the latest hello, depth and bbo event per symbol so that a
// new subscriber first receives a consistent snapshot, followed by every live
// event after it. Each subscriber has a bounded queue; a subscriber that falls
// too far behind is dropped rather than slowing down the feed.
package hub

import (
	"errors"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

// Filter selects events. Empty sets match everything. hello events always
// pass the filter.
type Filter struct {
	Symbols map[string]bool
	Types   map[string]bool
}

func (f Filter) match(ev *feed.Event) bool {
	// hello is always delivered: it marks an engine (re)start, after which
	// seq starts over and clients must reset their state.
	if ev.Type == feed.TypeHello {
		return true
	}
	if len(f.Types) > 0 && !f.Types[ev.Type] {
		return false
	}
	if ev.Sym != "" && len(f.Symbols) > 0 && !f.Symbols[ev.Sym] {
		return false
	}
	return true
}

// Subscriber receives raw JSON events on C. C is closed when the subscriber
// is removed; Err then reports why (nil after a normal Unsubscribe).
type Subscriber struct {
	C      <-chan []byte
	c      chan []byte
	filter Filter
	err    error
}

// Err returns the reason the subscription ended, once C is closed.
func (s *Subscriber) Err() error { return s.err }

// ErrSlowConsumer is reported when a subscriber's queue overflowed.
type slowConsumerError struct{}

func (slowConsumerError) Error() string { return "slow consumer: send queue overflowed" }

var ErrSlowConsumer error = slowConsumerError{}

type snapshot struct {
	depth []byte
	bbo   []byte
}

// Hub is safe for concurrent use. Publish is expected to be called from a
// single goroutine (the feed reader) but this is not required.
type Hub struct {
	queueLen int

	mu      sync.Mutex
	subs    map[*Subscriber]struct{}
	hello   []byte
	symbols []string
	books   map[string]*snapshot

	published atomic.Uint64
	dropped   atomic.Uint64
	lastSeq   atomic.Uint64
}

// New creates a hub whose subscribers can each buffer queueLen events.
func New(queueLen int) *Hub {
	if queueLen <= 0 {
		queueLen = 4096
	}
	return &Hub{
		queueLen: queueLen,
		subs:     make(map[*Subscriber]struct{}),
		books:    make(map[string]*snapshot),
	}
}

// Reset clears cached state, e.g. when the engine restarts.
func (h *Hub) Reset() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.hello = nil
	h.symbols = nil
	h.books = make(map[string]*snapshot)
}

// Publish caches ev if it is state-bearing and delivers it to every
// matching subscriber without blocking.
func (h *Hub) Publish(ev feed.Event) {
	h.published.Add(1)
	h.lastSeq.Store(ev.Seq)

	h.mu.Lock()
	defer h.mu.Unlock()

	switch ev.Type {
	case feed.TypeHello:
		h.hello = ev.Raw
		h.symbols = append([]string(nil), ev.Symbols...)
	case feed.TypeDepth:
		h.book(ev.Sym).depth = ev.Raw
	case feed.TypeBBO:
		h.book(ev.Sym).bbo = ev.Raw
	}

	for s := range h.subs {
		if !s.filter.match(&ev) {
			continue
		}
		select {
		case s.c <- ev.Raw:
		default:
			h.dropped.Add(1)
			h.removeLocked(s, ErrSlowConsumer)
		}
	}
}

func (h *Hub) book(sym string) *snapshot {
	b := h.books[sym]
	if b == nil {
		b = &snapshot{}
		h.books[sym] = b
	}
	return b
}

// Subscribe registers a subscriber. Its queue is pre-filled with the cached
// snapshot (hello, then depth and bbo per matching symbol), atomically with
// registration, so no live event can be missed or arrive before it.
func (h *Hub) Subscribe(f Filter) *Subscriber {
	h.mu.Lock()
	defer h.mu.Unlock()

	// Room for the full snapshot on top of the live queue.
	c := make(chan []byte, h.queueLen+1+2*len(h.books))
	s := &Subscriber{C: c, c: c, filter: f}

	if h.hello != nil {
		c <- h.hello
	}
	for _, sym := range h.sortedSymbolsLocked() {
		if len(f.Symbols) > 0 && !f.Symbols[sym] {
			continue
		}
		b := h.books[sym]
		if b.depth != nil && (len(f.Types) == 0 || f.Types[feed.TypeDepth]) {
			c <- b.depth
		}
		if b.bbo != nil && (len(f.Types) == 0 || f.Types[feed.TypeBBO]) {
			c <- b.bbo
		}
	}
	h.subs[s] = struct{}{}
	return s
}

// Unsubscribe removes s and closes its channel. Safe to call more than once.
func (h *Hub) Unsubscribe(s *Subscriber) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.removeLocked(s, nil)
}

func (h *Hub) removeLocked(s *Subscriber, err error) {
	if _, ok := h.subs[s]; !ok {
		return
	}
	delete(h.subs, s)
	s.err = err
	close(s.c)
}

func (h *Hub) sortedSymbolsLocked() []string {
	out := make([]string, 0, len(h.books))
	for sym := range h.books {
		out = append(out, sym)
	}
	sort.Strings(out)
	return out
}

// Errors returned by Snapshot.
var (
	ErrNotReady      = errors.New("engine unavailable")
	ErrUnknownSymbol = errors.New("unknown symbol")
)

// Snapshot returns the latest cached depth and bbo events for sym. It
// returns ErrNotReady until the engine has announced hello (and again after
// a disconnect resets the hub), and ErrUnknownSymbol for a symbol with no
// cached book. Both are decided under one lock, so a disconnect is never
// reported as an unknown symbol or vice versa.
func (h *Hub) Snapshot(sym string) (depth, bbo []byte, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.hello == nil {
		return nil, nil, ErrNotReady
	}
	b := h.books[sym]
	if b == nil {
		return nil, nil, ErrUnknownSymbol
	}
	return b.depth, b.bbo, nil
}

// Symbols returns the symbols announced by the engine's hello event.
func (h *Hub) Symbols() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.symbols...)
}

// Stats is a point-in-time view of hub counters.
type Stats struct {
	Subscribers int    `json:"subscribers"`
	Published   uint64 `json:"published"`
	Dropped     uint64 `json:"dropped_subscribers"`
	LastSeq     uint64 `json:"last_seq"`
	EngineReady bool   `json:"engine_ready"`
}

func (h *Hub) Stats() Stats {
	h.mu.Lock()
	n := len(h.subs)
	ready := h.hello != nil
	h.mu.Unlock()
	return Stats{
		Subscribers: n,
		Published:   h.published.Load(),
		Dropped:     h.dropped.Load(),
		LastSeq:     h.lastSeq.Load(),
		EngineReady: ready,
	}
}

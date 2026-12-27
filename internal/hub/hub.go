// Package hub fans engine events out to many subscribers.
//
// The hub keeps the latest hello, depth and bbo event per symbol so that a
// new subscriber first receives a consistent snapshot, followed by every live
// event after it. Each subscriber has a bounded queue; a subscriber that falls
// too far behind is dropped rather than slowing down the feed.
package hub

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"path"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

// Filter selects events. Empty sets match everything. hello events always
// pass the filter, book events never do.
type Filter struct {
	Symbols     map[string]bool
	SymbolGlobs []string // validated path.Match patterns
	Types       map[string]bool
}

// Match reports whether ev passes the filter.
func (f Filter) Match(ev *feed.Event) bool { return f.match(ev) }

func (f Filter) match(ev *feed.Event) bool {
	// The full book reuses a seq and is only for readers of the feed; the
	// snapshot of a client has depth and bbo.
	if ev.Type == feed.TypeBook {
		return false
	}
	// hello is always delivered: it marks an engine (re)start, after which
	// seq starts over and clients must reset their state.
	if ev.Type == feed.TypeHello {
		return true
	}
	if len(f.Types) > 0 && !f.Types[ev.Type] {
		return false
	}
	return ev.Sym == "" || f.matchSymbol(ev.Sym)
}

func (f Filter) matchSymbol(sym string) bool {
	if (len(f.Symbols) == 0 && len(f.SymbolGlobs) == 0) || f.Symbols[sym] {
		return true
	}
	for _, glob := range f.SymbolGlobs {
		if ok, _ := path.Match(glob, sym); ok {
			return true
		}
	}
	return false
}

// Subscriber receives raw JSON events on C. C is closed when the subscriber
// is removed; Err then reports why (nil after a normal Unsubscribe).
type Subscriber struct {
	C        <-chan []byte
	c        chan []byte
	filter   Filter
	err      error
	interval Interval
	sender   *intervalSender
}

// Err returns the reason the subscription ended, once C is closed.
func (s *Subscriber) Err() error { return s.err }

// ErrSlowConsumer is reported when a subscriber's queue overflowed.
type slowConsumerError struct{}

func (slowConsumerError) Error() string { return "slow consumer: send queue overflowed" }

var ErrSlowConsumer error = slowConsumerError{}

// ErrReplayUnavailable requires reconnecting without a cursor for a fresh snapshot.
var ErrReplayUnavailable = errors.New("replay unavailable; reconnect without cursor for a fresh snapshot")

// Reasons SubscribeAfter fails; each wraps ErrReplayUnavailable.
var (
	// ErrEpochMismatch: not ready, or the cursor is from another epoch.
	ErrEpochMismatch = fmt.Errorf("%w (epoch is not current)", ErrReplayUnavailable)
	// ErrCursorAhead: the cursor is past this hub's latest seq.
	ErrCursorAhead = fmt.Errorf("%w (cursor ahead of this gateway)", ErrReplayUnavailable)
	// ErrCursorExpired: the journal no longer holds the events after the
	// cursor, or they would not fit the subscriber queue.
	ErrCursorExpired = fmt.Errorf("%w (cursor older than the journal)", ErrReplayUnavailable)
)

func newEpoch() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b[:])
}

type snapshot struct {
	depth []byte
	bbo   []byte
}

// Hub is safe for concurrent use. Publish is expected to be called from a
// single goroutine (the feed reader) but this is not required.
type Hub struct {
	queueLen          int
	journalLimit      int
	journalBytesLimit int

	mu           sync.Mutex
	subs         map[*Subscriber]struct{}
	cohorts      map[Interval]*intervalCohort
	ready        chan struct{} // closed while hello != nil
	hello        []byte
	symbols      []string
	books        map[string]*snapshot
	epoch        string
	seq          uint64
	journal      []feed.Event
	journalBytes int

	// Readiness transitions since process start; see noteReadinessLocked.
	everReady   bool
	disconnects uint64
	reconnects  uint64

	published atomic.Uint64
	dropped   atomic.Uint64
	lastSeq   atomic.Uint64
	replaced  atomic.Uint64
}

// Default replay journal bounds.
const (
	DefaultJournalEvents = 8192
	DefaultJournalBytes  = 16 << 20
)

// New creates a hub whose subscribers can each buffer queueLen events, with
// the default replay journal.
func New(queueLen int) *Hub {
	return NewWithJournal(queueLen, DefaultJournalEvents, DefaultJournalBytes)
}

// NewWithJournal bounds retained history by event count and raw bytes.
func NewWithJournal(queueLen, events, bytes int) *Hub {
	if queueLen <= 0 {
		queueLen = 4096
	}
	if events < 0 {
		events = 0
	}
	if bytes < 0 {
		bytes = 0
	}
	return &Hub{
		queueLen:          queueLen,
		journalLimit:      events,
		journalBytesLimit: bytes,
		epoch:             newEpoch(),
		ready:             make(chan struct{}),
		subs:              make(map[*Subscriber]struct{}),
		books:             make(map[string]*snapshot),
	}
}

// Reset clears cached state, e.g. when the engine restarts.
func (h *Hub) Reset() {
	h.mu.Lock()
	defer h.mu.Unlock()
	defer h.noteReadinessLocked(h.hello != nil)
	h.resetIntervalsLocked()
	h.hello = nil
	h.notReadyLocked()
	h.symbols = nil
	h.books = make(map[string]*snapshot)
	h.clearJournalLocked()
	h.epoch = newEpoch()
	h.seq = 0
	h.lastSeq.Store(0)
}

// Restore replaces cached state with a checkpoint: hello and the latest
// depth/bbo events, at epoch and seq. The journal starts empty, so cursors
// before seq are served from the archive, not the hub. Subscribers that
// connected while the hub was empty get the restored snapshot first, as if
// they had subscribed now.
func (h *Hub) Restore(epoch string, seq uint64, events []feed.Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	defer h.noteReadinessLocked(h.hello != nil)
	h.resetIntervalsLocked()
	h.hello = nil
	h.notReadyLocked()
	h.symbols = nil
	h.books = make(map[string]*snapshot)
	h.clearJournalLocked()
	h.epoch = epoch
	h.seq = seq
	h.lastSeq.Store(seq)
	for _, ev := range events {
		switch ev.Type {
		case feed.TypeHello:
			h.hello = ev.Raw
			h.symbols = append([]string(nil), ev.Symbols...)
			h.readyLocked()
		case feed.TypeDepth:
			h.book(ev.Sym).depth = ev.Raw
		case feed.TypeBBO:
			h.book(ev.Sym).bbo = ev.Raw
		}
	}
	for sub := range h.subs {
		h.sendSnapshotLocked(sub)
	}
	h.restoreIntervalsLocked()
}

func (h *Hub) sendSnapshotLocked(sub *Subscriber) {
	for _, msg := range h.snapshotLocked(sub.filter) {
		if !h.sendLocked(sub, msg) {
			return
		}
	}
}

// snapshotLocked returns the cached state matching f: hello, then depth
// and bbo per symbol in symbol order.
func (h *Hub) snapshotLocked(f Filter) [][]byte {
	var out [][]byte
	if h.hello == nil {
		return nil
	}
	out = append(out, h.hello)
	for _, sym := range h.sortedSymbolsLocked() {
		if !f.matchSymbol(sym) {
			continue
		}
		b := h.books[sym]
		if b.depth != nil && (len(f.Types) == 0 || f.Types[feed.TypeDepth]) {
			out = append(out, b.depth)
		}
		if b.bbo != nil && (len(f.Types) == 0 || f.Types[feed.TypeBBO]) {
			out = append(out, b.bbo)
		}
	}
	return out
}

func (h *Hub) clearJournalLocked() {
	h.journal = nil
	h.journalBytes = 0
}

// Cursor identifies the current feed incarnation and most recent seq.
func (h *Hub) Cursor() (string, uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.hello == nil {
		return "", 0
	}
	return h.epoch, h.seq
}

// JournalUsage returns retained event count and raw bytes.
func (h *Hub) JournalUsage() (int, int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.journal), h.journalBytes
}

// Publish caches ev if it is state-bearing and delivers it to every
// matching subscriber without blocking.
func (h *Hub) Publish(ev feed.Event) {
	h.published.Add(1)

	h.mu.Lock()
	defer h.mu.Unlock()
	defer h.noteReadinessLocked(h.hello != nil)

	if ev.Type == feed.TypeHello {
		h.resetIntervalsLocked()
		h.epoch = ev.Epoch // shared by every gateway reading the same Kafka log
		if h.epoch == "" {
			h.epoch = newEpoch()
		}
		h.clearJournalLocked()
		// A new epoch's snapshot follows its hello; books from an earlier
		// epoch (e.g. after a bridge crash with no disconnect marker) must
		// not survive it.
		h.books = make(map[string]*snapshot)
	} else if !ev.Snapshot && (ev.Seq <= h.seq || (h.seq != 0 && ev.Seq != h.seq+1)) {
		h.clearJournalLocked()
		h.epoch = newEpoch()
	}
	if !ev.Snapshot || ev.Type == feed.TypeHello {
		h.seq = ev.Seq
		h.lastSeq.Store(ev.Seq)
		if ev.Type != feed.TypeHello && h.journalLimit > 0 && len(ev.Raw) <= h.journalBytesLimit {
			h.journal = append(h.journal, ev)
			h.journalBytes += len(ev.Raw)
			for len(h.journal) > h.journalLimit || h.journalBytes > h.journalBytesLimit {
				h.journalBytes -= len(h.journal[0].Raw)
				h.journal[0] = feed.Event{}
				h.journal = h.journal[1:]
			}
		} else if ev.Type != feed.TypeHello {
			h.clearJournalLocked()
		}
	}

	switch ev.Type {
	case feed.TypeHello:
		h.hello = ev.Raw
		h.symbols = append([]string(nil), ev.Symbols...)
		h.readyLocked()
	case feed.TypeDepth:
		h.book(ev.Sym).depth = ev.Raw
	case feed.TypeBBO:
		h.book(ev.Sym).bbo = ev.Raw
	}

	for s := range h.subs {
		if s.filter.match(&ev) {
			h.sendLocked(s, ev.Raw)
		}
	}
	if len(h.cohorts) != 0 {
		h.publishIntervalsLocked(ev)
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
	return h.SubscribeLive(LiveFilter{Filter: f})
}

// SubscribeLive registers a snapshot subscription with optional quote throttling.
func (h *Hub) SubscribeLive(f LiveFilter) *Subscriber {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.subscribeLocked(f)
}

// SubscribeReady is Subscribe, but first waits until the hub has state
// (a hello, from the feed or a restored checkpoint), so the subscriber's
// queue is sized for the whole snapshot. It returns ctx's error if ctx
// ends first.
func (h *Hub) SubscribeReady(ctx context.Context, f Filter) (*Subscriber, error) {
	return h.SubscribeLiveReady(ctx, LiveFilter{Filter: f})
}

// SubscribeLiveReady waits for a snapshot before registering a live subscription.
func (h *Hub) SubscribeLiveReady(ctx context.Context, f LiveFilter) (*Subscriber, error) {
	for {
		h.mu.Lock()
		if h.hello != nil {
			s := h.subscribeLocked(f)
			h.mu.Unlock()
			return s, nil
		}
		ready := h.ready
		h.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ready:
		}
	}
}

// noteReadinessLocked counts the change from was, the readiness before the
// caller's update, to the current readiness. A Restore that replaces ready
// state with ready state therefore counts nothing.
func (h *Hub) noteReadinessLocked(was bool) {
	switch now := h.hello != nil; {
	case was && !now:
		h.disconnects++
	case !was && now:
		if h.everReady {
			h.reconnects++
		}
		h.everReady = true
	}
}

// readyLocked and notReadyLocked keep h.ready closed exactly while h.hello
// is set.
func (h *Hub) readyLocked() {
	select {
	case <-h.ready:
	default:
		close(h.ready)
	}
}

func (h *Hub) notReadyLocked() {
	select {
	case <-h.ready:
		h.ready = make(chan struct{})
	default:
	}
}

func (h *Hub) subscribeLocked(f LiveFilter) *Subscriber {
	// Room for the full snapshot on top of the live queue.
	capacity := h.queueLen + 1 + 2*len(h.books)
	if f.Interval != 0 {
		c := make(chan []byte)
		s := &Subscriber{C: c, c: c, filter: f.Filter, interval: f.Interval}
		h.joinIntervalLocked(s, capacity)
		return s
	}
	c := make(chan []byte, capacity)
	s := &Subscriber{C: c, c: c, filter: f.Filter}
	for _, msg := range h.snapshotLocked(f.Filter) {
		c <- msg
	}
	h.subs[s] = struct{}{}
	return s
}

// SubscribeAfter atomically replays retained events and registers for live ones.
// It never silently falls back to a snapshot.
func (h *Hub) SubscribeAfter(f Filter, epoch string, seq uint64) (*Subscriber, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	n, err := h.replayCountLocked(f, epoch, seq)
	if err != nil {
		return nil, err
	}
	// Room for the replay on top of the live queue, as Subscribe does for
	// the snapshot; otherwise a near-limit replay would be dropped as slow
	// on the first live event.
	c := make(chan []byte, h.queueLen+n)
	s := &Subscriber{C: c, c: c, filter: f}
	for i := range h.journal {
		if h.journal[i].Seq > seq && f.match(&h.journal[i]) {
			c <- h.journal[i].Raw
		}
	}
	h.subs[s] = struct{}{}
	return s, nil
}

// CheckAfter checks journal replay admission without registering a subscriber.
func (h *Hub) CheckAfter(f Filter, epoch string, seq uint64) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	_, err := h.replayCountLocked(f, epoch, seq)
	return err
}

func (h *Hub) replayCountLocked(f Filter, epoch string, seq uint64) (int, error) {
	switch {
	case h.hello == nil || epoch != h.epoch:
		return 0, ErrEpochMismatch
	case seq > h.seq:
		return 0, ErrCursorAhead
	case seq < h.seq && (len(h.journal) == 0 || seq < h.journal[0].Seq-1):
		return 0, ErrCursorExpired
	}
	n := 0
	for i := range h.journal {
		if h.journal[i].Seq > seq && f.match(&h.journal[i]) {
			n++
		}
	}
	if n > h.queueLen {
		return 0, ErrCursorExpired
	}
	return n, nil
}

// Unsubscribe removes s and closes its channel. Safe to call more than once.
func (h *Hub) Unsubscribe(s *Subscriber) {
	if s == nil {
		return
	}
	h.mu.Lock()
	d := s.sender
	h.removeLocked(s, nil)
	if d != nil {
		d.cancel()
	}
	h.mu.Unlock()
	if d != nil {
		<-d.done
	}
}

func (h *Hub) removeLocked(s *Subscriber, err error) {
	if s.interval != 0 {
		c := h.cohorts[s.interval]
		if c == nil {
			return
		}
		if _, ok := c.subs[s]; !ok {
			return
		}
		delete(c.subs, s)
		if len(c.subs) == 0 {
			c.takeWindow()
			delete(h.cohorts, c.interval)
		}
	} else if _, ok := h.subs[s]; ok {
		delete(h.subs, s)
	} else {
		return
	}
	s.err = err
	if d := s.sender; d != nil {
		close(d.reliable)
		return
	}
	close(s.c)
}

func (h *Hub) sendLocked(s *Subscriber, msg []byte) bool {
	out := s.c
	if s.sender != nil {
		out = s.sender.reliable
	}
	select {
	case out <- msg:
		return true
	default:
		h.dropLocked(s)
		return false
	}
}

func (h *Hub) dropLocked(s *Subscriber) {
	h.dropped.Add(1)
	h.removeLocked(s, ErrSlowConsumer)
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
	// FeedDisconnects counts ready -> not ready transitions, FeedReconnects
	// not ready -> ready transitions after the first ready. Both start at 0
	// when the process starts.
	FeedDisconnects uint64 `json:"feed_disconnects"`
	FeedReconnects  uint64 `json:"feed_reconnects"`
}

func (h *Hub) Stats() Stats {
	h.mu.Lock()
	n := len(h.subs)
	for _, c := range h.cohorts {
		n += len(c.subs)
	}
	ready := h.hello != nil
	disconnects, reconnects := h.disconnects, h.reconnects
	h.mu.Unlock()
	return Stats{
		Subscribers:     n,
		Published:       h.published.Load(),
		Dropped:         h.dropped.Load(),
		LastSeq:         h.lastSeq.Load(),
		EngineReady:     ready,
		FeedDisconnects: disconnects,
		FeedReconnects:  reconnects,
	}
}

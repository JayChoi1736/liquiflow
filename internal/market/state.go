package market

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
)

// SourceAny accepts every engine and every log, also without a source.
const SourceAny = "any"

// Config describes where the events come from.
type Config struct {
	Source string // that of the ID file whose IDs this address shows, or SourceAny
	Kafka  bool   // a Log reads the events, not a connection to an engine
	// History says that ClickHouse can supply trades from before the start.
	// It needs Kafka.
	History bool
	MaxAge  time.Duration // older data is not served, 0 for no limit
}

// Reasons for which Err fails. Others come from the check of a hello or of
// Kafka.
var (
	ErrNotReady = errors.New("the state is not complete yet")
	ErrStale    = errors.New("the data is too old")
	// ErrUnknownSymbol means that the engine does not list the symbol any more.
	ErrUnknownSymbol = errors.New("unknown symbol")
)

// State is the state of the market after the last applied event. One
// goroutine applies events; the queries may be called from any and hold that
// one up only while they copy their result.
type State struct {
	cfg      Config
	listener Listener
	log      *Log // set by NewLog
	born     time.Time

	// feed is locked while an event or a refusal takes effect, up to the last
	// call of the listener.
	feed     sync.RWMutex
	epoch    string // of the newest hello or disconnect marker
	seq      uint64
	started  bool // a hello or a checkpoint has said where the events begin
	follows  bool // no event since the newest hello is missing
	marks    kafkalog.Marks
	place    feed.Place // of the log
	time     int64      // feed time: the newest ts, 0 before the first event
	arrived  time.Time  // when the event with this ts was applied
	windows  []window   // for each of Windows
	ready    bool       // every book has been complete since the last restart
	warm     bool       // the first complete window of a second has begun
	refused  error      // the newest hello or record is not of this address
	unproven error      // Kafka does not prove the end of the log now
	broken   error      // it never will again
	serving  bool
	symbols  map[string]*symbol // by feed name

	view    atomic.Pointer[view]
	problem atomic.Pointer[error] // nil if there is none
	fresh   atomic.Int64          // when the data was current, since born; 0 for never
}

type window struct {
	open    int64 // its number: the feed time divided by the length
	changed bool  // a book has changed since the last OnBatchEnd
}

// view is what queries need to find a symbol. It is replaced, not changed.
type view struct {
	source  string // of the newest hello
	symbols []*Symbol
	states  map[*Symbol]*symbol
}

type symbol struct {
	desc *Symbol // nil until a hello has described it

	// Only for the feed goroutine.
	open  []openTrade // of the action that has not ended
	waits bool        // the book that follows the newest hello is missing
	late  bool        // OnTime waits for the end of the action

	mu      sync.Mutex
	hasBook bool
	book    book
	tape    tape
}

type openTrade struct {
	Trade
	whole bool // see tape.add
}

func (sy *symbol) beginTrades(last kafkalog.TradeID) {
	sy.mu.Lock()
	defer sy.mu.Unlock()
	sy.tape.begin(last.TID, last.AID)
}

// NewState returns an empty state. l may be nil.
func NewState(l Listener, c Config) *State {
	if l == nil {
		l = noListener{}
	}
	s := &State{cfg: c, listener: l, born: time.Now(), symbols: map[string]*symbol{}, windows: make([]window, len(Windows))}
	s.view.Store(&view{})
	s.settle()
	return s
}

// Apply applies the next event of the log or of the engine connection.
func (s *State) Apply(ev feed.Event) {
	s.feed.Lock()
	defer s.feed.Unlock()
	s.apply(ev)
	s.ready = s.ready || s.complete()
	if !s.cfg.Kafka {
		s.touch(time.Now())
	}
	s.settle()
}

// Disconnected says that the connection to the engine has ended. The state is
// refused before the method returns, so the connection may then be closed.
func (s *State) Disconnected() {
	s.feed.Lock()
	defer s.feed.Unlock()
	s.restart()
}

// Watch enforces the age limit and ends the short windows that no event ends,
// until ctx ends.
func (s *State) Watch(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			s.feed.Lock()
			s.settle()
			timer.Reset(s.endShortWindows())
			s.feed.Unlock()
		}
	}
}

// endShortWindows ends the windows that are over by the clock of this process,
// and returns the time until the next one is.
func (s *State) endShortWindows() time.Duration {
	if !s.serving {
		return Windows[0]
	}
	now := s.time + int64(time.Since(s.arrived)-maxDelay)
	for i, w := range Windows {
		if n := now / int64(w); w < heartbeatGap && n > s.windows[i].open {
			s.endWindow(i, n)
		}
	}
	return Windows[0] - time.Duration(now)%Windows[0]
}

// endWindow ends an open window. next is the number of the one that follows.
func (s *State) endWindow(i int, next int64) {
	s.windows[i] = window{open: max(s.windows[i].open, next)}
	s.listener.OnBatchEnd(Windows[i])
}

// Restore starts again from a checkpoint of this log. The caller has checked
// that the log still has every record after it.
func (s *State) Restore(cp kafkalog.Checkpoint) error {
	events, err := cp.Parse()
	if err != nil {
		return err
	}
	s.feed.Lock()
	defer s.feed.Unlock()
	s.restart()
	defer s.settle()
	s.marks.Raise(cp.Marks)
	s.epoch, s.seq, s.started = cp.Epoch, cp.Seq, true
	if s.refused = s.accepts(cp.Source); s.refused != nil {
		return nil
	}
	if len(events) > 0 && events[0].Type == feed.TypeHello {
		h, err := feed.ParseHello(events[0].Raw)
		if err != nil {
			return err
		}
		described, err := newSymbols(h)
		if err != nil {
			s.refused = err
			return nil
		}
		s.describe(cp.Source, described)
		s.follows = true
		for _, sy := range s.symbols {
			sy.waits = true
		}
	}
	// Units has every symbol of the source. One that LastTrade does not have
	// has no trade.
	for sym := range cp.Units {
		s.symbol(sym).beginTrades(cp.LastTrade[sym])
	}
	for _, ev := range events {
		switch ev.Type {
		case feed.TypeBook:
			s.applyBook(s.symbol(ev.Sym), ev)
		case feed.TypeTrade:
			s.applyTrade(ev)
		}
	}
	s.ready = s.complete()
	return nil
}

// apply applies an event. An event that is missing in the log is missing for
// every gateway, so what follows it depends only on the log.
func (s *State) apply(ev feed.Event) {
	if ev.Epoch < s.epoch {
		return // written late by an earlier bridge; it counts for nobody
	}
	if ev.Type == feed.TypeHello {
		s.applyHello(ev)
		return
	}
	if !s.started || s.refused != nil {
		return
	}
	if s.cfg.Kafka {
		if err := s.accepts(ev.LogSource); err != nil {
			s.refuse(err)
			return
		}
	}
	if ev.Type == feed.TypeDisconnect {
		s.endActions()
		s.hole()
		s.epoch = ev.Epoch
		return
	}
	want := s.seq
	if !ev.Snapshot {
		want++
	}
	if ev.Epoch != s.epoch || ev.Seq != want {
		s.hole()
	}
	s.seq = ev.Seq
	s.marks.Raise(kafkalog.MarksOf(ev))
	s.advance(ev.Time)
	switch ev.Type {
	case feed.TypeTrade:
		s.applyTrade(ev)
	case feed.TypeBook:
		s.applyBook(s.symbol(ev.Sym), ev)
	case feed.TypeLevel:
		s.applyLevel(s.symbol(ev.Sym), ev)
	}
}

func (s *State) applyHello(ev feed.Event) {
	h, err := feed.ParseHello(ev.Raw)
	var described []Symbol
	source := ev.LogSource
	if err == nil {
		if !s.cfg.Kafka {
			source = h.Source
		}
		described, err = s.check(source, ev.LogPlace, h)
	}
	if !s.cfg.Kafka {
		s.restart() // every connection begins anew
	}
	s.epoch, s.seq, s.started = ev.Epoch, ev.Seq, true
	if err != nil {
		s.refuse(err)
		return
	}
	s.refused = nil
	s.hole()
	s.endActions()
	s.marks.Raise(kafkalog.MarksOf(ev))
	s.describe(source, described)
	s.advance(ev.Time)
	s.follows = true
	view := s.view.Load()
	for _, desc := range view.symbols {
		sy := view.states[desc]
		if sy.waits = ev.Snapshot; !sy.waits { // the engine has just started: every book is empty
			s.replaceBook(sy, book{u: h.IDBase}, h.IDBase, h.IDBase, ev.Time)
		}
	}
}

// check returns the symbols of h, or why this gateway must not use its run.
func (s *State) check(source string, place feed.Place, h feed.Hello) ([]Symbol, error) {
	if err := s.accepts(source); err != nil {
		return nil, err
	}
	if s.cfg.Kafka && s.cfg.Source != SourceAny && place != s.place {
		return nil, fmt.Errorf("the log was recorded at %+v and is now at %+v", place, s.place)
	}
	if h.Run == "" {
		return nil, errors.New("the engine sends no IDs")
	}
	if err := s.marks.CheckIDs(h); err != nil {
		return nil, err
	}
	return newSymbols(h)
}

func (s *State) accepts(source string) error {
	if s.cfg.Source == SourceAny || source == s.cfg.Source && source != "" {
		return nil
	}
	return fmt.Errorf("the source is %q, but this address shows %q", source, s.cfg.Source)
}

// refuse stops the use of events until a hello passes all checks.
func (s *State) refuse(err error) {
	s.hole()
	s.refused = err
}

// hole says that an event is missing. The books stay as they are until a
// hello and the book of each symbol have arrived.
func (s *State) hole() {
	if s.follows {
		s.follows = false
		s.endBatches()
	}
}

func (s *State) endBatches() {
	for i, w := range s.windows {
		s.endWindow(i, w.open)
	}
}

func (s *State) update(up *Update) {
	s.listener.OnUpdate(up)
	if up.FirstID != 0 {
		for i := range s.windows {
			s.windows[i].changed = true
		}
	}
}

// restart drops the state, because this gateway alone may have missed events.
// The marks stay.
func (s *State) restart() {
	s.ready, s.warm, s.started, s.follows = false, false, false, false
	s.fresh.Store(0)
	s.settle() // first, so that no query sees what follows
	s.endBatches()
	s.epoch, s.seq, s.time = "", 0, 0
	for _, sy := range s.symbols {
		sy.open, sy.waits, sy.late = nil, false, false
		sy.mu.Lock()
		sy.hasBook, sy.book, sy.tape = false, book{}, tape{}
		sy.mu.Unlock()
	}
}

func (s *State) symbol(sym string) *symbol {
	sy := s.symbols[sym]
	if sy == nil {
		sy = &symbol{}
		s.symbols[sym] = sy
	}
	return sy
}

// describe takes over the symbols of an accepted hello.
func (s *State) describe(source string, described []Symbol) {
	v := &view{source: source, states: map[*Symbol]*symbol{}}
	listed := map[string]*symbol{}
	var removed []*Symbol
	for i := range described {
		desc := &described[i]
		sy := s.symbol(desc.Feed)
		if sy.desc != nil && *sy.desc != *desc {
			removed = append(removed, sy.desc)
			sy = &symbol{}
		}
		if sy.desc == nil {
			sy.desc = desc
		}
		listed[desc.Feed] = sy
		v.symbols = append(v.symbols, sy.desc)
		v.states[sy.desc] = sy
	}
	for sym, sy := range s.symbols {
		if listed[sym] == nil && sy.desc != nil {
			removed = append(removed, sy.desc)
		}
	}
	s.symbols = listed
	s.view.Store(v)
	for _, desc := range removed {
		s.listener.OnRemoved(desc)
	}
}

// advance moves the feed time to ts, before the event with this ts applies.
func (s *State) advance(ts int64) {
	before := s.time
	if ts <= before {
		return
	}
	s.arrived = time.Now()
	if before == 0 {
		s.time = ts
		for i, w := range Windows {
			s.windows[i] = window{open: ts / int64(w)}
		}
		return // this event is in a window that has already begun
	}
	for i, w := range Windows {
		n := ts / int64(w)
		if before/int64(w) == n {
			continue
		}
		// If the timer has ended the window before, only what has arrived
		// late is left.
		if n > s.windows[i].open || s.windows[i].changed {
			s.endWindow(i, n)
		}
	}
	s.time = ts
	if before/int64(time.Second) == ts/int64(time.Second) {
		return
	}
	s.warm = true
	view := s.view.Load()
	for _, desc := range view.symbols {
		if sy := view.states[desc]; len(sy.open) > 0 {
			sy.late = true
		} else {
			s.listener.OnTime(desc, ts)
		}
	}
}

func (s *State) applyTrade(ev feed.Event) {
	var d struct {
		Px, Qty   int64
		Aggressor string
	}
	if err := json.Unmarshal(ev.Raw, &d); err != nil {
		s.hole()
		return
	}
	t := Trade{
		ID: ev.TradeID, AggID: ev.AggID, Px: d.Px, Qty: d.Qty, Prev: ev.Prev, Time: ev.Time,
		BuyerMaker: d.Aggressor == "sell",
	}
	if !s.cfg.Kafka {
		t.Prev = t.ID - 1 // the IDs of one engine have no gaps
	}
	sy := s.symbol(ev.Sym)
	sy.mu.Lock()
	newest := sy.tape.newest()
	sy.mu.Unlock()
	if n := len(sy.open); n > 0 {
		newest = sy.open[n-1].ID
	}
	if t.ID > newest { // else it was delivered twice
		sy.open = append(sy.open, openTrade{t, s.follows})
	}
}

func (s *State) applyBook(sy *symbol, ev feed.Event) {
	if !s.follows || !sy.waits {
		return
	}
	l, err := feed.ParseLevels(ev, feed.TypeBook)
	if err != nil {
		s.hole()
		return
	}
	s.replaceBook(sy, book{u: ev.UpdateID, bids: levels(l.Bids), asks: levels(l.Asks)}, ev.TradeID, ev.AggID, ev.Time)
}

// replaceBook sets the first book after a hello. If there is one from before,
// the difference is a depth batch of its own.
func (s *State) replaceBook(sy *symbol, b book, trade, agg, ts int64) {
	old, merge := sy.book, sy.hasBook
	if merge && b.u < old.u {
		s.refuse(fmt.Errorf("the book of %s goes back from %d to %d", sy.desc.Feed, old.u, b.u))
		return
	}
	sy.waits = false
	sy.mu.Lock()
	sy.hasBook, sy.book = true, b
	if !s.cfg.Kafka {
		sy.tape.begin(trade, agg)
	}
	sy.mu.Unlock()
	if !merge || b.u == old.u {
		return
	}
	s.update(&Update{
		Sym: sy.desc, FirstID: old.u + 1, LastID: b.u, Time: ts,
		Bids: changes(old.bids, b.bids, compareBids), Asks: changes(old.asks, b.asks, compareAsks),
		BBO: newBest(old.best(), b.best()),
	})
	s.endBatches()
}

// newBest returns now if it differs from before, else nil.
func newBest(before, now BBO) *BBO {
	if now == before {
		return nil
	}
	return &now
}

// applyLevel applies the last event of an action.
func (s *State) applyLevel(sy *symbol, ev feed.Event) {
	up := Update{Time: ev.Time}
	if s.follows {
		l, err := feed.ParseLevels(ev, feed.TypeLevel)
		if err != nil || sy.waits || ev.UpdateID != sy.book.u+1 {
			s.hole() // a book event that is missing leaves no gap in seq
		} else {
			up.FirstID = ev.UpdateID
			up.Bids, up.Asks = levels(l.Bids), levels(l.Asks)
			sy.mu.Lock()
			before := sy.book.best()
			sy.book.u = ev.UpdateID
			sy.book.bids = set(sy.book.bids, up.Bids, compareBids)
			sy.book.asks = set(sy.book.asks, up.Asks, compareAsks)
			up.BBO = newBest(before, sy.book.best())
			sy.mu.Unlock()
		}
	}
	s.endAction(sy, up)
}

// endActions ends the action of every symbol, because its end is missing.
func (s *State) endActions() {
	for _, sym := range slices.Sorted(maps.Keys(s.symbols)) {
		if sy := s.symbols[sym]; len(sy.open) > 0 {
			s.endAction(sy, Update{Time: s.time})
		}
	}
}

// endAction publishes up with the trades of the action that has ended.
func (s *State) endAction(sy *symbol, up Update) {
	for _, t := range sy.open {
		up.Trades = append(up.Trades, t.Trade)
		up.AggTrades = t.addTo(up.AggTrades)
	}
	if sy.desc != nil && (up.FirstID != 0 || len(up.Trades) > 0) {
		up.Sym, up.LastID = sy.desc, sy.book.u
		s.update(&up)
	}
	if len(sy.open) > 0 {
		sy.mu.Lock()
		for _, t := range sy.open {
			sy.tape.add(t.Trade, t.whole)
		}
		sy.mu.Unlock()
		sy.open = sy.open[:0]
	}
	if sy.late {
		sy.late = false
		s.listener.OnTime(sy.desc, s.time)
	}
}

// complete reports whether every book is that of the last applied event.
func (s *State) complete() bool {
	if !s.follows {
		return false
	}
	for _, sy := range s.symbols {
		if sy.waits {
			return false
		}
	}
	return true
}

// touch says that the data was current at t. While a hello or a book is
// missing, the data keeps getting older.
func (s *State) touch(t time.Time) {
	if s.complete() {
		s.fresh.Store(int64(t.Sub(s.born)) + 1)
	}
}

// Age returns how old the data can be, by the clock of this process.
func (s *State) Age() time.Duration {
	fresh := s.fresh.Load()
	if fresh == 0 {
		return math.MaxInt64
	}
	return time.Since(s.born) - time.Duration(fresh-1)
}

func (s *State) stale() bool { return s.cfg.MaxAge > 0 && s.Age() > s.cfg.MaxAge }

// settle makes Err follow the state. All streams close in the moment in which
// Err begins to fail.
func (s *State) settle() {
	var err error
	switch {
	case s.broken != nil:
		err = s.broken
	case s.refused != nil:
		err = s.refused
	case s.unproven != nil:
		err = s.unproven
	case !s.ready || !s.warm:
		err = ErrNotReady
	case s.stale():
		err = ErrStale
	}
	if err == nil {
		s.problem.Store(nil)
		if !s.serving {
			s.serving = true
			slog.Info("spot market data ready", "source", s.view.Load().source)
		}
		return
	}
	s.problem.Store(&err)
	if s.serving {
		s.serving = false
		slog.Warn("spot market data refused; streams closed", "err", err)
		s.listener.OnRestart()
	}
}

// Err returns why the spot API must not answer now, nil if it may: the end of
// the log is proven, the state is complete and fresh, and the first complete
// window has begun.
func (s *State) Err() error {
	if err := s.problem.Load(); err != nil {
		return *err
	}
	if s.stale() {
		return ErrStale
	}
	return nil
}

// Sync returns when every record is applied that was in the log when Sync was
// called. Call it after a request has arrived and before it is answered or
// subscribed, so that no answer denies an ID that the client has seen on
// another gateway. It fails at once if Err does, and after a second if the
// records do not arrive.
func (s *State) Sync(ctx context.Context) error {
	if err := s.Err(); err != nil {
		return err
	}
	if s.log != nil {
		if err := s.log.sync(ctx); err != nil {
			return err
		}
	} else {
		// Wait until the event that a stream may have just shown is applied.
		s.feed.RLock()
		s.feed.RUnlock()
	}
	return s.Err()
}

// Symbols returns the symbols of the newest hello, in its order.
func (s *State) Symbols() []*Symbol { return slices.Clone(s.view.Load().symbols) }

// Time returns the feed time: the ts of the newest applied event of any kind.
// Only a Listener may call it, and only while it is called. In OnBatchEnd the
// newest event is the last one before the end of the window.
func (s *State) Time() int64 { return s.time }

// read calls f with the state of sym, which stays unchanged meanwhile.
func (s *State) read(sym *Symbol, f func(*symbol) error) error {
	sy := s.view.Load().states[sym]
	if sy == nil {
		return ErrUnknownSymbol
	}
	sy.mu.Lock()
	defer sy.mu.Unlock()
	if err := s.Err(); err != nil {
		return err
	}
	return f(sy)
}

// Depth returns the best levels of the book after the update u, at most limit
// for each side. A new symbol has no book until its first one arrives.
func (s *State) Depth(sym *Symbol, limit int) (u int64, bids, asks []Level, err error) {
	err = s.read(sym, func(sy *symbol) error {
		if !sy.hasBook {
			return ErrNotReady
		}
		u = sy.book.u
		bids = slices.Clone(sy.book.bids[:min(limit, len(sy.book.bids))])
		asks = slices.Clone(sy.book.asks[:min(limit, len(sy.book.asks))])
		return nil
	})
	return u, bids, asks, err
}

// BBO returns the best bid and ask after the update u.
func (s *State) BBO(sym *Symbol) (u int64, best BBO, err error) {
	err = s.read(sym, func(sy *symbol) error {
		if !sy.hasBook {
			return ErrNotReady
		}
		u, best = sy.book.u, sy.book.best()
		return nil
	})
	return u, best, err
}

// LastTrade returns the newest trade, whose price is the last price. ok is
// false if the source has no trade yet.
func (s *State) LastTrade(sym *Symbol) (t Trade, ok bool, err error) {
	err = s.read(sym, func(sy *symbol) error {
		if n := len(sy.tape.trades); n > 0 {
			t, ok = sy.tape.trades[n-1], true
		} else if !sy.tape.known || sy.tape.before != 0 {
			return ErrTrades
		}
		return nil
	})
	return t, ok, err
}

// Trades returns the trades that r selects, or ErrTrades if this gateway
// cannot have all of them, even with the help of ClickHouse.
func (s *State) Trades(sym *Symbol, r Range) (p Page[Trade], err error) {
	err = s.read(sym, func(sy *symbol) error {
		p, err = page(s, &sy.tape, sy.tape.trades, tradeKey, r, sy.tape.before)
		return err
	})
	return p, err
}

// AggTrades is Trades for aggregate trades. A time selects them by the time
// of their first trade.
func (s *State) AggTrades(sym *Symbol, r Range) (p Page[AggTrade], err error) {
	err = s.read(sym, func(sy *symbol) error {
		p, err = page(s, &sy.tape, sy.tape.aggs, aggKey, r, sy.tape.beforeAgg)
		return err
	})
	return p, err
}

func page[T Trade | AggTrade](s *State, t *tape, items []T, key func(*T) (id, time int64), r Range, edge int64) (Page[T], error) {
	// Without Kafka, nothing proves the order of the times of two engine runs.
	if !t.known || !s.cfg.Kafka && (r.Start >= 0 || r.End >= 0) {
		return Page[T]{}, ErrTrades
	}
	part, complete := pick(items, key, r, edge, t.before == 0)
	p := Page[T]{Items: part, Source: s.view.Load().source}
	if !complete {
		if !s.cfg.History {
			return Page[T]{}, ErrTrades
		}
		p.Older = t.before
	}
	return p, nil
}

// Wanted returns the trade that ClickHouse must have before the trades from
// before the start of this gateway can be restored, 0 if there are none, and
// the first trade that this gateway has received itself, 0 if there is none
// yet. If ClickHouse has own and not last, there is a gap at last. ok is false
// while last is unknown.
func (s *State) Wanted(sym *Symbol) (source string, last, own int64, ok bool) {
	v := s.view.Load()
	sy := v.states[sym]
	if sy == nil {
		return "", 0, 0, false
	}
	sy.mu.Lock()
	defer sy.mu.Unlock()
	return v.source, sy.tape.last, sy.tape.own, sy.tape.known
}

// AddHistory adds the trades from before the start. last is the result of
// Wanted from before the query; if it has changed, AddHistory returns false
// and the caller begins again. older is an unbroken chain that ends at last
// and begins with a whole aggregate, or empty if there is a gap at last. next
// is the trade that the first one names, 0 for none. The trades are not used
// if the memory has already given up some of its own.
func (s *State) AddHistory(sym *Symbol, last int64, older []Trade, next int64) bool {
	sy := s.view.Load().states[sym]
	if sy == nil {
		return false
	}
	sy.mu.Lock()
	defer sy.mu.Unlock()
	if !sy.tape.known || sy.tape.last != last {
		return false
	}
	if len(older) > 0 && sy.tape.before == last {
		sy.tape.prepend(older, next)
	}
	sy.tape.filled = true
	return true
}

// Restored reports whether AddHistory has completed the restore of the trades
// after the last one that Wanted returns.
func (s *State) Restored(sym *Symbol) bool {
	sy := s.view.Load().states[sym]
	if sy == nil {
		return false
	}
	sy.mu.Lock()
	defer sy.mu.Unlock()
	return sy.tape.filled
}

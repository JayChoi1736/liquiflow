package kafkalog

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

// Checkpoint is what a reader of the log knows after the event at Offset.
type Checkpoint struct {
	Epoch string `json:"epoch"`
	// Offset is the events offset of the last event applied, -1 for none.
	Offset int64 `json:"offset"`
	// Seq is the hub seq after that event (last live seq, or hello's).
	Seq uint64 `json:"seq"`
	// Events are hello, then depth, bbo and book per symbol, and last the
	// trades of actions that have not ended, each with its prev, as stamped
	// JSON. Empty while a reader has to wait for the next hello, for example
	// because the bridge is disconnected from the engine.
	Events []json.RawMessage `json:"events"`

	Marks
	// Source names the ID file whose IDs the log has recorded without a loss,
	// "" for none.
	Source string `json:"source,omitempty"`
	// Place is the log that Offset belongs to, with or without a source. It is
	// zero only in the checkpoints of older bridges.
	Place feed.Place `json:"place,omitzero"`
	// Units has every symbol that the source has ever had.
	Units map[string]Units `json:"units,omitempty"`
	// LastTrade is the newest recorded trade per symbol whose action has
	// ended. A symbol without one has no recorded trade of the source.
	LastTrade map[string]TradeID `json:"last_trade,omitempty"`
}

// Marks are the highest values in the log. Nothing lowers them.
type Marks struct {
	Run     string `json:"run,omitempty"`    // the newest engine process
	MaxID   int64  `json:"max_id,omitempty"` // of any kind and symbol, 0 for none
	MaxTime int64  `json:"max_ts,omitempty"`
}

// Raise counts everything in o as well. The IDs of a newer run are higher, so
// they tell which run is the newest.
func (m *Marks) Raise(o Marks) {
	if o.Run != "" && (o.MaxID > m.MaxID || m.Run == "") {
		m.Run = o.Run
	}
	m.MaxID = max(m.MaxID, o.MaxID)
	m.MaxTime = max(m.MaxTime, o.MaxTime)
}

// MarksOf returns what ev adds to the marks.
func MarksOf(ev feed.Event) Marks {
	m := Marks{MaxID: max(ev.UpdateID, ev.TradeID, ev.AggID), MaxTime: ev.Time}
	if ev.Type == feed.TypeHello {
		if h, err := feed.ParseHello(ev.Raw); err == nil {
			m.Run, m.MaxID = h.Run, max(h.IDBase, h.LastID)
		}
	}
	return m
}

// Units say what the integers of a symbol mean.
type Units struct {
	Base   string `json:"base"`
	Quote  string `json:"quote"`
	PxDec  int    `json:"px_dec"`
	QtyDec int    `json:"qty_dec"`
}

func unitsOf(i feed.Instrument) Units { return Units{i.Base, i.Quote, i.PxDec, i.QtyDec} }

// TradeID names a trade and its aggregate.
type TradeID struct {
	TID int64 `json:"tid"`
	AID int64 `json:"aid"`
}

// State follows the event log and produces checkpoints. Apply must be
// called in log order. The bridge and every reader get the same state from
// the same records, also if they begin at a checkpoint.
type State struct {
	epoch       string // of the newest hello or disconnect marker
	newestEpoch string // of any record
	offset      int64
	seq         uint64
	hello       json.RawMessage // nil while waiting for the next one
	books       map[string]*symbolState
	refused     error  // of the newest hello
	run         string // of the newest hello, also of a refused one
	sourced     bool   // a record named a source

	marks     Marks
	source    string
	place     feed.Place
	units     map[string]Units
	lastTrade map[string]TradeID
	open      []feed.Event // trades of actions that have not ended
}

// symbolState is the state of a symbol since the newest hello.
type symbolState struct {
	depth, bbo json.RawMessage
	book       *feed.Book // nil until its book event arrives
	bookTime   int64
}

// NewState returns an empty state (no event applied).
func NewState() *State {
	return &State{
		offset:    -1,
		books:     map[string]*symbolState{},
		units:     map[string]Units{},
		lastTrade: map[string]TradeID{},
	}
}

// RestoreState returns the state that cp describes.
func RestoreState(cp Checkpoint) (*State, error) {
	events, err := cp.Parse()
	if err != nil {
		return nil, err
	}
	s := NewState()
	s.epoch, s.newestEpoch, s.offset, s.seq = cp.Epoch, cp.Epoch, cp.Offset, cp.Seq
	s.marks, s.source, s.place = cp.Marks, cp.Source, cp.Place
	maps.Copy(s.units, cp.Units)
	maps.Copy(s.lastTrade, cp.LastTrade)
	for _, ev := range events {
		switch ev.Type {
		case feed.TypeHello:
			s.hello = ev.Raw
		case feed.TypeDepth:
			s.symbol(ev.Sym).depth = ev.Raw
		case feed.TypeBBO:
			s.symbol(ev.Sym).bbo = ev.Raw
		case feed.TypeBook:
			b := s.symbol(ev.Sym)
			if b.book, err = feed.ParseBook(ev); err != nil {
				return nil, err
			}
			b.bookTime = ev.Time
		case feed.TypeTrade:
			s.open = append(s.open, ev)
		}
	}
	return s, nil
}

// Offset returns the offset of the last applied event, -1 if none.
func (s *State) Offset() int64 { return s.offset }

// Epoch returns the newest epoch in the log, "" if none.
func (s *State) Epoch() string { return s.newestEpoch }

// Source returns the source of the log, "" for none, and the place of the log.
func (s *State) Source() (string, feed.Place) { return s.source, s.place }

// Marks returns the highest values in the log.
func (s *State) Marks() Marks { return s.marks }

// Raise counts values that may be in the log although no record shows them.
func (s *State) Raise(m Marks) { s.marks.Raise(m) }

// Refused returns why the newest hello was refused, nil if it was not.
func (s *State) Refused() error { return s.refused }

// NewestTrades returns the ID of the newest recorded trade per symbol.
func (s *State) NewestTrades() map[string]int64 {
	out := make(map[string]int64, len(s.lastTrade))
	for sym, t := range s.lastTrade {
		out[sym] = t.TID
	}
	for _, ev := range s.open {
		out[ev.Sym] = ev.TradeID
	}
	return out
}

// ErrSetBack refuses an engine process that has used higher IDs before.
var ErrSetBack = errors.New("the engine process was set back to an earlier moment")

// CheckIDs returns why the IDs of the run that h announces do not continue m,
// nil if they do.
func (m Marks) CheckIDs(h feed.Hello) error {
	switch {
	case h.IDBase > feed.MaxID || h.LastID > feed.MaxID:
		return fmt.Errorf("ID above %d", int64(feed.MaxID))
	case h.Run == "" && m.MaxID != 0:
		return errors.New("the engine sends no IDs, but the log has some")
	case h.Run != "" && h.Run == m.Run && h.LastID < m.MaxID:
		return fmt.Errorf("%w: last_id %d is lower than max_id %d", ErrSetBack, h.LastID, m.MaxID)
	case h.Run != "" && h.Run != m.Run && h.IDBase <= m.MaxID && (m.Run != "" || h.LastID < m.MaxID):
		// If the log no longer says which run its IDs are from, they can be
		// from this one. Such a log has no source.
		return fmt.Errorf("id_base %d is not higher than max_id %d", h.IDBase, m.MaxID)
	}
	return nil
}

// Check returns why the log must not record the run that h announces, nil if
// it may. The IDs and the time of a log only rise, and its symbols keep their
// units.
func (s *State) Check(h feed.Hello) error {
	if err := s.marks.CheckIDs(h); err != nil {
		return err
	}
	if h.Time < s.marks.MaxTime {
		return fmt.Errorf("ts %d is lower than max_ts %d", h.Time, s.marks.MaxTime)
	}
	if s.source == "" {
		return nil
	}
	for _, i := range h.Instruments {
		if old, ok := s.units[i.Sym]; ok && old != unitsOf(i) {
			return fmt.Errorf("symbol %s was %+v in this log and is now %+v", i.Sym, old, unitsOf(i))
		}
	}
	return nil
}

// Skip passes over a record that cannot be read.
func (s *State) Skip(offset int64) {
	s.offset = offset
	s.wait()
}

// Miss says that a record is not in the log. The state of the engine is then
// unknown until the next hello.
func (s *State) Miss() { s.wait() }

// LoseSource forgets everything that only counts together with the source.
// The marks, the place and the newest epoch stay.
func (s *State) LoseSource() {
	s.setSource("")
	s.wait()
	s.epoch = s.newestEpoch // Checkpoint stores only this one
}

// wait drops the state of the engine until the next hello.
func (s *State) wait() {
	s.hello = nil
	s.books = map[string]*symbolState{}
}

func (s *State) setSource(source string) {
	if source != s.source {
		s.units = map[string]Units{}
		s.lastTrade = map[string]TradeID{}
		s.open = nil
	}
	s.source = source
}

// endActions ends the open action of sym, or of every symbol if sym is "".
func (s *State) endActions(sym string) {
	s.open = slices.DeleteFunc(s.open, func(ev feed.Event) bool {
		if sym != "" && ev.Sym != sym {
			return false
		}
		s.lastTrade[ev.Sym] = TradeID{ev.TradeID, ev.AggID}
		return true
	})
}

func (s *State) symbol(sym string) *symbolState {
	b := s.books[sym]
	if b == nil {
		b = &symbolState{}
		s.books[sym] = b
	}
	return b
}

// Apply updates the state with ev, read at offset. ev must be as ParseRecord
// returns it.
func (s *State) Apply(ev feed.Event, offset int64) {
	s.offset = offset
	if ev.Type != feed.TypeHello {
		// It is in the log, so it counts whoever wrote it. An earlier bridge
		// can have accepted a hello that is refused here.
		m := MarksOf(ev)
		if ev.Epoch == s.epoch {
			m.Run = s.run
		}
		s.marks.Raise(m)
	}
	if ev.Epoch < s.epoch {
		return // written late by an earlier bridge; the rest counts for nobody
	}
	s.newestEpoch = max(s.newestEpoch, ev.Epoch)
	s.sourced = s.sourced || ev.LogSource != ""
	if ev.Type == feed.TypeHello {
		s.applyHello(ev)
		return
	}
	// Records of a source can follow the checkpoint that has ended it.
	if s.refused == nil && ev.Type == feed.TypeTrade && ev.TradeID != 0 && ev.LogSource == s.source {
		ev.Raw = feed.AddField(ev.Raw, "prev", strconv.FormatInt(ev.Prev, 10))
		s.open = append(s.open, ev)
	}
	if ev.Type == feed.TypeDisconnect {
		s.endActions("")
		s.epoch = ev.Epoch
		s.wait()
		return
	}
	s.applyBook(ev)
	if ev.Type == feed.TypeLevel {
		s.endActions(ev.Sym) // after applyBook, which needs the action's trades
	}
}

func (s *State) applyHello(ev feed.Event) {
	s.wait()
	s.epoch, s.seq, s.hello = ev.Epoch, ev.Seq, ev.Raw
	ended := s.source != "" && ev.LogSource != s.source
	if ended {
		s.setSource("") // before the check, because its units no longer count
	}
	h, err := feed.ParseHello(ev.Raw)
	if err == nil {
		err = s.Check(h)
	}
	s.run = h.Run
	if s.refused = err; err != nil {
		return
	}
	s.endActions("")
	// Only a source that nobody has used can begin in a log that has none.
	source := ev.LogSource
	if source != s.source && (ended || !h.Unused) {
		source = ""
	}
	s.setSource(source)
	s.place = ev.LogPlace
	s.marks.Raise(MarksOf(ev))
	if h.Run == "" {
		return
	}
	for _, i := range h.Instruments {
		s.units[i.Sym] = unitsOf(i)
	}
	if !ev.Snapshot { // the engine has just started: every book is empty
		for _, sym := range ev.Symbols {
			b := s.symbol(sym)
			b.book, b.bookTime = feed.NewBook(h.IDBase), h.Time
		}
	}
}

// applyBook applies an event to the state since the newest hello. If one is
// missing in between, the state is incomplete until the next hello.
func (s *State) applyBook(ev feed.Event) {
	if s.hello == nil {
		return
	}
	want := s.seq
	if !ev.Snapshot {
		want++
	}
	if ev.Epoch != s.epoch || ev.Seq != want {
		s.wait()
		return
	}
	s.seq = want
	switch ev.Type {
	case feed.TypeDepth:
		s.symbol(ev.Sym).depth = ev.Raw
	case feed.TypeBBO:
		s.symbol(ev.Sym).bbo = ev.Raw
	case feed.TypeBook:
		book, err := feed.ParseBook(ev)
		if err != nil {
			s.wait()
			return
		}
		b := s.symbol(ev.Sym)
		b.book, b.bookTime = book, ev.Time
	case feed.TypeLevel:
		b := s.symbol(ev.Sym)
		if b.book == nil || b.book.Apply(ev) != nil {
			s.wait() // a lost book event leaves no gap in seq
			return
		}
		b.bookTime = ev.Time
		for _, t := range s.open {
			if t.Sym == ev.Sym {
				b.book.TradeID, b.book.AggID = t.TradeID, t.AggID
			}
		}
	}
}

// Checkpoint returns a copy of the current state.
func (s *State) Checkpoint() Checkpoint {
	cp := Checkpoint{
		Epoch: s.epoch, Offset: s.offset, Seq: s.seq, Events: []json.RawMessage{},
		Marks: s.marks, Source: s.source, Place: s.place,
		Units: maps.Clone(s.units), LastTrade: maps.Clone(s.lastTrade),
	}
	if s.hello != nil {
		cp.Events = append(cp.Events, s.hello)
		for _, sym := range slices.Sorted(maps.Keys(s.books)) {
			b := s.books[sym]
			for _, raw := range []json.RawMessage{b.depth, b.bbo, s.bookEvent(sym, b)} {
				if raw != nil {
					cp.Events = append(cp.Events, raw)
				}
			}
		}
	}
	for _, ev := range s.open {
		cp.Events = append(cp.Events, ev.Raw)
	}
	return cp
}

// bookEvent returns the book of a symbol as the engine would send it now, nil
// if it is not known.
func (s *State) bookEvent(sym string, b *symbolState) json.RawMessage {
	if b.book == nil {
		return nil
	}
	name, _ := json.Marshal(sym)
	out := fmt.Appendf(nil, `{"epoch":"%s","seq":%d,"ts":%d,"type":"book","snapshot":true,"sym":%s,"u":%d,"tid":%d,"aid":%d,`,
		s.epoch, s.seq, b.bookTime, name, b.book.U, b.book.TradeID, b.book.AggID)
	return append(b.book.AppendLevels(out), '}')
}

// Parse decodes the checkpoint's events.
func (cp Checkpoint) Parse() ([]feed.Event, error) {
	out := make([]feed.Event, 0, len(cp.Events))
	for _, raw := range cp.Events {
		ev, err := feed.Parse(raw)
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, nil
}

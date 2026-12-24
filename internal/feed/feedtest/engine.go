// Package feedtest has a stand-in for liquiflow-engine. It sends events with
// the same fields and the same rules for seq and IDs, from random actions, so
// that tests need no engine binary. Prices and quantities are arbitrary.
package feedtest

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

// Engine is one engine process. Its fields may be changed before the first
// event.
type Engine struct {
	Run     string
	IDBase  int64
	Source  string // of its ID file, "" without one
	Unused  bool   // the next hello says so, and only this one
	Symbols []string
	PxDec   int
	Now     int64 // ts of the next event
	// Books are the full books after the last action.
	Books map[string]*feed.Book

	rng    *rand.Rand
	seq    uint64
	lastID int64
}

// New returns an engine whose IDs start above idBase. Its time begins at the
// same number of microseconds.
func New(seed uint64, idBase int64, symbols ...string) *Engine {
	e := &Engine{
		Run: fmt.Sprintf("%016x", seed), IDBase: idBase, Symbols: symbols, PxDec: 2,
		Now: idBase * 1000, Books: map[string]*feed.Book{},
		rng: rand.New(rand.NewPCG(seed, seed)), lastID: idBase,
	}
	for _, sym := range symbols {
		e.Books[sym] = feed.NewBook(idBase)
	}
	return e
}

// LastID returns the highest ID used.
func (e *Engine) LastID() int64 { return e.lastID }

func (e *Engine) event(typ string, live bool, format string, args ...any) string {
	snapshot := `,"snapshot":true`
	if live {
		e.seq++
		snapshot = ""
	}
	e.Now += 1000
	return fmt.Sprintf(`{"seq":%d,"ts":%d,"type":"%s"%s`, e.seq, e.Now, typ, snapshot) + fmt.Sprintf(format, args...) + "}"
}

func (e *Engine) hello(live bool) string {
	symbols, _ := json.Marshal(e.Symbols)
	var instruments []feed.Instrument
	for _, sym := range e.Symbols {
		instruments = append(instruments, feed.Instrument{Sym: sym, Base: strings.TrimSuffix(sym, "-USD"), Quote: "USDT",
			PxDec: e.PxDec, QtyDec: 3, MinPx: 1, PxStep: 1, MinQty: 10, QtyStep: 10})
	}
	described, _ := json.Marshal(instruments)
	more := ""
	if e.Source != "" {
		more = fmt.Sprintf(`,"source":"%s"`, e.Source)
	}
	if e.Unused {
		more += `,"unused":true`
		e.Unused = false
	}
	return e.event(feed.TypeHello, live, `,"symbols":%s,"run":"%s","id_base":%d,"last_id":%d%s,"instruments":%s`,
		symbols, e.Run, e.IDBase, e.lastID, more, described)
}

// Start returns the first event of the process, for a consumer that reads
// from the beginning.
func (e *Engine) Start() string { return e.hello(true) }

// Snapshot returns what a new consumer gets first.
func (e *Engine) Snapshot() []string {
	out := []string{e.hello(false)}
	for _, sym := range e.Symbols {
		b := e.Books[sym]
		out = append(out,
			e.event(feed.TypeDepth, false, `,"sym":"%s","bids":[],"asks":[]`, sym),
			e.event(feed.TypeBBO, false, `,"sym":"%s","bid":null,"ask":null`, sym),
			e.event(feed.TypeBook, false, `,"sym":"%s","u":%d,"tid":%d,"aid":%d,%s`, sym, b.U, b.TradeID, b.AggID, b.AppendLevels(nil)))
	}
	return out
}

func (e *Engine) next(id *int64) int64 {
	*id++
	e.lastID = max(e.lastID, *id)
	return *id
}

// Step returns the events of one order action, or a heartbeat.
func (e *Engine) Step() []string {
	if e.rng.IntN(20) == 0 {
		return []string{e.event(feed.TypeHeartbeat, true, "")}
	}
	sym := e.Symbols[e.rng.IntN(len(e.Symbols))]
	b := e.Books[sym]
	out := []string{e.event(feed.TypeOrder, true, `,"sym":"%s","event":"accept"`, sym)}
	changes := [2]map[int64]int64{{}, {}}
	change := func(side int, px, qty int64) {
		if [2]map[int64]int64{b.Bids, b.Asks}[side][px] != qty {
			changes[side][px] = qty
		}
	}
	px := int64(100 + e.rng.IntN(40))
	for i := range e.rng.IntN(6) - 2 { // trades in half of the actions
		if i == 0 || e.rng.IntN(2) == 0 {
			px++
			e.next(&b.AggID)
		}
		out = append(out, e.event(feed.TypeTrade, true, `,"sym":"%s","px":%d,"qty":10,"aggressor":"buy","taker":1,"maker":2,"tid":%d,"aid":%d`,
			sym, px, e.next(&b.TradeID), b.AggID))
		change(1, px, int64(e.rng.IntN(3)*10))
	}
	change(e.rng.IntN(2), int64(100+e.rng.IntN(40)), int64(e.rng.IntN(5)*10))
	out = append(out, e.event(feed.TypeDepth, true, `,"sym":"%s","bids":[],"asks":[]`, sym))
	if len(changes[0])+len(changes[1]) == 0 {
		return out // for example an order that did not rest
	}
	side := func(i int) string {
		levels := [][2]int64{}
		for px, qty := range changes[i] {
			levels = append(levels, [2]int64{px, qty})
		}
		slices.SortFunc(levels, func(a, b [2]int64) int { return int(a[0] - b[0]) })
		raw, _ := json.Marshal(levels)
		return string(raw)
	}
	line := e.event(feed.TypeLevel, true, `,"sym":"%s","u":%d,"bids":%s,"asks":%s`, sym, b.U+1, side(0), side(1))
	ev, err := feed.Parse([]byte(line))
	if err == nil {
		err = b.Apply(ev)
	}
	if err != nil {
		panic(err)
	}
	e.lastID = max(e.lastID, b.U)
	return append(out, line)
}

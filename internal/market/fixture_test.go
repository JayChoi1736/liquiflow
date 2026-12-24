package market

import (
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/bridge"
	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/feed/feedtest"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
)

const (
	idBase = 1_798_074_011_526_000
	source = "k5f0c91d27ab3e84"
)

var place = feed.Place{Cluster: "cluster", Broker: 1, Topic: feed.TopicID{1}}

func TestMain(m *testing.M) {
	slog.SetDefault(slog.New(slog.DiscardHandler))
	os.Exit(m.Run())
}

func newEngine(seed uint64, idBase int64) *feedtest.Engine {
	e := feedtest.New(seed, idBase, "BTC-USD", "ETH-USD")
	e.Source, e.Unused = source, true
	return e
}

// recorder keeps a log in memory and writes it as lfbridge does.
type recorder struct {
	t      *testing.T
	source string
	place  feed.Place
	epoch  int
	prev   map[string]int64
	state  *kafkalog.State
	events []feed.Event

	// books has every book that the engine has had, by symbol and u.
	books map[string]map[int64]string
}

func newRecorder(t *testing.T) *recorder {
	return &recorder{t: t, source: source, place: place, state: kafkalog.NewState(), books: map[string]map[int64]string{}}
}

// record writes the event of an engine. If lost is set, Kafka does not store
// it, and the bridge does not know that yet.
func (r *recorder) record(line string, lost bool) {
	ev, err := feed.Parse([]byte(line))
	if err != nil {
		r.t.Fatal(err)
	}
	ev.Epoch = fmt.Sprintf("%016x", r.epoch)
	ev.Raw = bridge.Stamp(ev.Raw, ev.Epoch)
	ev.LogSource = r.source
	switch ev.Type {
	case feed.TypeHello:
		ev.LogPlace = r.place
	case feed.TypeTrade:
		ev.Prev, r.prev[ev.Sym] = r.prev[ev.Sym], ev.TradeID
	}
	if lost {
		return
	}
	if ev, err = kafkalog.ParseRecord(kafkalog.NewRecord("e", ev)); err != nil {
		r.t.Fatal(err)
	}
	r.state.Apply(ev, int64(len(r.events)))
	r.events = append(r.events, ev)
}

// at returns the checkpoint of the record at offset.
func (r *recorder) at(offset int) kafkalog.Checkpoint {
	s := r.state
	if offset != len(r.events)-1 {
		s = kafkalog.NewState()
		for i, ev := range r.events[:offset+1] {
			s.Apply(ev, int64(i))
		}
	}
	return s.Checkpoint()
}

// connect begins a new epoch with the first n lines of the snapshot of e.
func (r *recorder) connect(e *feedtest.Engine, n int) {
	r.epoch++
	r.prev = r.state.NewestTrades()
	for i, line := range e.Snapshot() {
		if i < n {
			r.record(line, false)
		}
	}
	r.saw(e)
}

func (r *recorder) disconnect() {
	seq := r.events[len(r.events)-1].Seq
	r.record(fmt.Sprintf(`{"seq":%d,"type":"disconnect"}`, seq), false)
}

func (r *recorder) saw(e *feedtest.Engine) {
	for sym, b := range e.Books {
		if r.books[sym] == nil {
			r.books[sym] = map[int64]string{}
		}
		if r.books[sym][b.U] == "" {
			r.books[sym][b.U] = string(b.AppendLevels(nil))
		}
	}
}

const all = 1 << 20

// history returns the log of steps actions with restarts of the bridge and of
// the engine, cuts in the middle of actions and lost records. Its engine is
// the last one.
func history(t *testing.T, seed uint64, steps int) (*recorder, *feedtest.Engine) {
	rng := rand.New(rand.NewPCG(seed, 7))
	r, e := newRecorder(t), newEngine(seed, idBase)
	r.connect(e, all)
	step := func() []string {
		e.Now += rng.Int64N(int64(3 * time.Millisecond))
		lines := e.Step()
		r.saw(e)
		return lines
	}
	for range steps {
		lines := step()
		event := rng.IntN(150)
		if event > 3 {
			for _, line := range lines {
				r.record(line, false)
			}
			continue
		}
		cut := rng.IntN(len(lines) + 1)
		for i, line := range lines {
			if event == 3 { // one record fails, and some after it are stored
				r.record(line, i == cut)
			} else if i < cut {
				r.record(line, false)
			}
		}
		if event == 3 {
			for range rng.IntN(5) {
				for _, line := range step() {
					r.record(line, false)
				}
			}
		} else if rng.IntN(3) > 0 {
			r.disconnect()
		}
		for range rng.IntN(20) {
			step() // nobody records this
		}
		if event == 0 {
			next := newEngine(seed+uint64(len(r.events))<<16, e.LastID()+rng.Int64N(1000))
			next.Unused = false
			next.Now = e.Now + rng.Int64N(int64(2*time.Second))
			e = next
		}
		if rng.IntN(4) == 0 { // the snapshot is cut as well, and the bridge tries again
			r.connect(e, 1+rng.IntN(8))
			step()
		}
		r.connect(e, all)
	}
	return r, e
}

// tap is a Listener that keeps what it hears and forms depth batches.
type tap struct {
	offset  int              // of the event that is applied
	calls   map[int][]string // by offset
	batches map[int][]batch
	open    map[time.Duration]map[*Symbol]*batch
	closed  atomic.Int32 // OnRestart
	removed []string
}

type batch struct {
	sym        string
	window     time.Duration
	first, u   int64
	time       int64
	bids, asks map[int64]int64
}

func newTap() *tap {
	return &tap{calls: map[int][]string{}, batches: map[int][]batch{}, open: map[time.Duration]map[*Symbol]*batch{}}
}

func (l *tap) hear(format string, args ...any) {
	l.calls[l.offset] = append(l.calls[l.offset], fmt.Sprintf(format, args...))
}

func (l *tap) OnUpdate(u *Update) {
	bbo := "same"
	if u.BBO != nil {
		bbo = fmt.Sprint(*u.BBO)
	}
	l.hear("%s u=%d-%d time=%d trades=%v agg=%v bids=%v asks=%v bbo=%s", u.Sym.Name, u.FirstID, u.LastID, u.Time, u.Trades, u.AggTrades, u.Bids, u.Asks, bbo)
	if u.FirstID == 0 {
		return
	}
	for _, w := range Windows {
		if l.open[w] == nil {
			l.open[w] = map[*Symbol]*batch{}
		}
		b := l.open[w][u.Sym]
		if b == nil {
			b = &batch{sym: u.Sym.Feed, window: w, first: u.FirstID, bids: map[int64]int64{}, asks: map[int64]int64{}}
			l.open[w][u.Sym] = b
		}
		b.u, b.time = u.LastID, u.Time
		for _, level := range u.Bids {
			b.bids[level.Px] = level.Qty
		}
		for _, level := range u.Asks {
			b.asks[level.Px] = level.Qty
		}
	}
}

func (l *tap) OnBatchEnd(w time.Duration) {
	ended := l.open[w]
	for _, sym := range slices.SortedFunc(maps.Keys(ended), func(a, b *Symbol) int { return strings.Compare(a.Name, b.Name) }) {
		l.batches[l.offset] = append(l.batches[l.offset], *ended[sym])
	}
	delete(l.open, w)
}

func (b batch) String() string {
	return fmt.Sprintf("%s %s U=%d u=%d E=%d %v %v", b.window, b.sym, b.first, b.u, b.time, b.bids, b.asks)
}

func (l *tap) OnTime(sym *Symbol, ts int64) { l.hear("%s second %d", sym.Name, ts/int64(time.Second)) }
func (l *tap) OnRemoved(sym *Symbol)        { l.removed = append(l.removed, sym.Name) }
func (l *tap) OnRestart()                   { l.closed.Add(1) }

// bookText writes a book as feed.Book does.
func bookText(bids, asks []Level) string {
	b := feed.NewBook(0)
	for _, l := range bids {
		b.Bids[l.Px] = l.Qty
	}
	for _, l := range asks {
		b.Asks[l.Px] = l.Qty
	}
	return string(b.AppendLevels(nil))
}

func kafkaState(l Listener) *State {
	s := NewState(l, Config{Source: source, Kafka: true})
	s.setPlace(place)
	return s
}

func depth(t *testing.T, s *State, sym *Symbol) (int64, string) {
	t.Helper()
	u, bids, asks, err := s.Depth(sym, all)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.IsSortedFunc(bids, compareBids) || !slices.IsSortedFunc(asks, compareAsks) {
		t.Fatalf("the levels of %s are not in order: %v %v", sym.Name, bids, asks)
	}
	return u, bookText(bids, asks)
}

func find(t *testing.T, s *State, name string) *Symbol {
	t.Helper()
	for _, sym := range s.Symbols() {
		if sym.Name == name {
			return sym
		}
	}
	t.Fatalf("no symbol %s in %v", name, slices.Collect(maps.Keys(s.view.Load().states)))
	return nil
}

func apply(t *testing.T, s *State, lines ...string) {
	t.Helper()
	for _, line := range lines {
		ev, err := feed.Parse([]byte(line))
		if err != nil {
			t.Fatal(err)
		}
		s.Apply(ev)
	}
}

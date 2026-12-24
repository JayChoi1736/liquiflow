package spot

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gobwas/ws"

	"github.com/JayChoi1736/liquiflow/internal/fanout"
	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/stats"
)

// The variants of a JSON stream are the sums of these.
const (
	combined fanout.Variant = 1 << iota // wrapped with the name of the stream
	micros                              // times in microseconds, not milliseconds
)

const (
	statusRestart = ws.StatusCode(1012) // "service restart"
	restartReason = "market data restarted"
)

// kinds are the streams of each symbol: what follows the @ in their names, and
// what happens to them when a client is slow. init adds those of timed.go that
// have several windows.
var kinds = map[string]fanout.Mode{
	"trade":         fanout.Ordered,
	"aggTrade":      fanout.Ordered,
	"bookTicker":    fanout.Latest,
	"depth":         fanout.Ordered,
	"depth@100ms":   fanout.Ordered,
	"depth5":        fanout.Latest,
	"depth5@100ms":  fanout.Latest,
	"depth10":       fanout.Latest,
	"depth10@100ms": fanout.Latest,
	"depth20":       fanout.Latest,
	"depth20@100ms": fanout.Latest,
	"miniTicker":    fanout.Latest,
	"ticker":        fanout.Latest,
	"avgPrice":      fanout.Latest,
}

// partialDepths are the numbers of levels of the partial depth streams.
var partialDepths = []int{5, 10, 20}

// Streams serves the JSON streams and the SBE streams, both at /ws and /stream
// but at different addresses. It is the market.Listener of Stats, and publishes
// what it learns from State and Stats to Registry. Set the exported fields
// before the first event and the first request.
type Streams struct {
	Registry *fanout.Registry
	State    *market.State
	Stats    *stats.Stats
	// MaxMessages is the number of messages that a client may send per
	// second, 0 for no limit.
	MaxMessages int

	draining atomic.Bool

	// Only for the feed goroutine.
	symbols map[*market.Symbol]*symbolStreams
	buf     []byte // reused for each payload
	serving bool   // since the last restart, State has answered in a call of OnTime
}

// symbolStreams has the streams of one symbol and its open depth batches.
type symbolStreams struct {
	sym     *market.Symbol
	quoted  []byte // its name in JSON
	trade   *stream
	agg     *stream
	ticker  *stream
	batches []*depthBatch
	timedStreams
	sbe *sbeStreams
}

// stream is a stream with the beginning of its combined payloads.
type stream struct {
	*fanout.Stream
	head string
}

func newStream(st *fanout.Stream) *stream {
	head := appendString([]byte(`{"stream":`), st.Name())
	return &stream{st, string(head) + `,"data":`}
}

// depthBatch collects the changes of the book in one window. The changes stay
// in the order of the book, so the same batch has the same bytes on every
// gateway.
type depthBatch struct {
	window     time.Duration
	diff       *stream
	partial    []*stream // in the order of partialDepths
	first      int64     // update ID, 0 while the batch is empty
	last, time int64
	bids, asks []market.Level
}

func (s *Streams) of(sym *market.Symbol) *symbolStreams {
	if y := s.symbols[sym]; y != nil {
		return y
	}
	open := func(kind string) *stream { return newStream(s.stream(sym, kind)) }
	y := &symbolStreams{sym: sym, quoted: appendString(nil, sym.Name), trade: open("trade"), agg: open("aggTrade"), ticker: open("bookTicker"), sbe: s.sbeOf(sym), timedStreams: newTimedStreams(open)}
	for _, window := range []time.Duration{time.Second, 100 * time.Millisecond} {
		suffix := ""
		if window == 100*time.Millisecond {
			suffix = "@100ms"
		}
		b := &depthBatch{window: window, diff: open("depth" + suffix)}
		for _, n := range partialDepths {
			b.partial = append(b.partial, open(fmt.Sprintf("depth%d%s", n, suffix)))
		}
		y.batches = append(y.batches, b)
	}
	if s.symbols == nil {
		s.symbols = map[*market.Symbol]*symbolStreams{}
	}
	s.symbols[sym] = y
	return y
}

func (s *Streams) stream(sym *market.Symbol, kind string) *fanout.Stream {
	return s.Registry.Stream(strings.ToLower(sym.Name)+"@"+kind, kinds[kind])
}

func (s *Streams) array(name string) *fanout.Stream { return s.Registry.Stream(name, fanout.Ordered) }

// Names returns the names of all JSON streams and of all SBE streams, in
// alphabetical order.
func (s *Streams) Names() (json, sbe []string) {
	json = slices.Clone(arrayNames)
	for _, sym := range s.State.Symbols() {
		prefix := strings.ToLower(sym.Name) + "@"
		for kind := range kinds {
			json = append(json, prefix+kind)
		}
		for kind := range sbeKinds {
			sbe = append(sbe, prefix+kind)
		}
	}
	slices.Sort(json)
	slices.Sort(sbe)
	return json, sbe
}

// publish sends one payload. encode appends it with the times in this unit.
func (s *Streams) publish(st *stream, encode payload) {
	st.Publish(func(v fanout.Variant) *fanout.Frame { return s.frame(st, v, encode) })
}

func (s *Streams) frame(st *stream, v fanout.Variant, encode payload) *fanout.Frame {
	s.buf = appendVariant(s.buf[:0], v, st.head, encode)
	return fanout.NewFrame(false, s.buf)
}

// OnUpdate implements market.Listener.
func (s *Streams) OnUpdate(up *market.Update) {
	y := s.of(up.Sym)
	for i := range up.Trades {
		s.publish(y.trade, func(dst []byte, unit time.Duration) []byte {
			return y.appendTrade(dst, up.Time, &up.Trades[i], unit)
		})
	}
	for i := range up.AggTrades {
		s.publish(y.agg, func(dst []byte, unit time.Duration) []byte {
			return y.appendAggTrade(dst, up.Time, &up.AggTrades[i], unit)
		})
	}
	if up.BBO != nil {
		s.publish(y.ticker, func(dst []byte, _ time.Duration) []byte {
			return y.appendBookTicker(dst, up.LastID, up.BBO)
		})
	}
	if up.FirstID != 0 {
		for _, b := range y.batches {
			b.add(up)
		}
	}
	s.updateSBE(y.sbe, up)
}

// OnBatchEnd implements market.Listener. It publishes the changes of the
// window, if there are any, and the best levels in any case.
func (s *Streams) OnBatchEnd(window time.Duration) {
	for _, sym := range s.State.Symbols() {
		y := s.of(sym)
		for _, b := range y.batches {
			if b.window == window {
				s.endBatch(y, b)
			}
		}
		s.endBatchSBE(y.sbe, window)
	}
}

func (s *Streams) endBatch(y *symbolStreams, b *depthBatch) {
	if b.first != 0 {
		s.publish(b.diff, func(dst []byte, unit time.Duration) []byte { return y.appendDepthUpdate(dst, b, unit) })
		b.clear()
	}
	// The book is copied only if somebody receives it.
	book := sync.OnceValue(func() *depth {
		u, bids, asks, err := s.State.Depth(y.sym, slices.Max(partialDepths))
		if err != nil {
			return nil
		}
		return &depth{y.sym, u, bids, asks}
	})
	for i, n := range partialDepths {
		st := b.partial[i]
		st.Publish(func(v fanout.Variant) *fanout.Frame {
			t := book()
			if t == nil {
				return nil
			}
			return s.frame(st, v, func(dst []byte, _ time.Duration) []byte {
				return depth{y.sym, t.lastUpdateID, t.bids[:min(n, len(t.bids))], t.asks[:min(n, len(t.asks))]}.AppendJSON(dst, false)
			})
		})
	}
}

// add adds an update that changes the book, or at least its update ID.
func (b *depthBatch) add(up *market.Update) {
	if b.first == 0 {
		b.first = up.FirstID
	}
	b.last, b.time = up.LastID, up.Time
	b.bids = merge(b.bids, up.Bids, -1)
	b.asks = merge(b.asks, up.Asks, 1)
}

func (b *depthBatch) clear() { b.first, b.bids, b.asks = 0, b.bids[:0], b.asks[:0] }

// merge sets the levels of changes in side, which is sorted by price. order is
// 1 if the lowest price comes first and -1 if the highest does.
func merge(side, changes []market.Level, order int) []market.Level {
	for _, l := range changes {
		i, found := slices.BinarySearchFunc(side, l.Px, func(have market.Level, px int64) int {
			switch {
			case have.Px < px:
				return -order
			case have.Px > px:
				return order
			}
			return 0
		})
		if found {
			side[i].Qty = l.Qty
		} else {
			side = slices.Insert(side, i, l)
		}
	}
	return side
}

// OnRemoved implements market.Listener.
func (s *Streams) OnRemoved(sym *market.Symbol) {
	for kind := range kinds {
		s.stream(sym, kind).Close(statusRestart, restartReason)
	}
	for kind := range sbeKinds {
		s.sbeStream(sym, kind).Close(statusRestart, restartReason)
	}
	delete(s.symbols, sym)
}

// OnRestart implements market.Listener.
func (s *Streams) OnRestart() {
	s.serving = false
	s.Registry.CloseAll(statusRestart, restartReason)
}

// target is a stream that a client has asked for.
type target struct {
	sym    *market.Symbol // nil for a stream of all symbols
	stream *fanout.Stream
}

// find returns the JSON or the SBE streams with these names, or an error that
// names the first one that does not exist.
func (s *Streams) find(names []string, sbe bool) ([]target, error) {
	kinds, stream := kinds, s.stream
	if sbe {
		kinds, stream = sbeKinds, s.sbeStream
	}
	symbols := map[string]*market.Symbol{}
	for _, sym := range s.State.Symbols() {
		symbols[strings.ToLower(sym.Name)] = sym
	}
	out := make([]target, 0, len(names))
	for _, name := range names {
		if !sbe && slices.Contains(arrayNames, name) {
			out = append(out, target{nil, s.array(name)})
			continue
		}
		symbol, kind, _ := strings.Cut(name, "@")
		sym := symbols[symbol]
		if _, known := kinds[kind]; !known || sym == nil {
			return nil, fmt.Errorf("unknown stream %.100q", name)
		}
		out = append(out, target{sym, stream(sym, kind)})
	}
	return out, nil
}

// subscribe adds the streams to the connection. If one of them has ended in
// the meantime, the connection gets no data from it and is closed as if it had
// subscribed before.
func (s *Streams) subscribe(c *fanout.Conn, v fanout.Variant, targets []target) error {
	streams := make([]*fanout.Stream, len(targets))
	for i, t := range targets {
		streams[i] = t.stream
	}
	if err := c.Subscribe(v, streams...); err != nil {
		return err
	}
	ended := s.State.Err() != nil
	symbols := s.State.Symbols()
	for _, t := range targets {
		ended = ended || t.sym != nil && !slices.Contains(symbols, t.sym)
	}
	if ended {
		c.Close(statusRestart, restartReason)
		return fanout.ErrClosed
	}
	return nil
}

// Handle adds the endpoints of the JSON streams to mux.
func (s *Streams) Handle(mux *http.ServeMux) { s.handle(mux, false) }

// SBEHandler serves the SBE streams. They have the paths of the JSON streams
// and need an address of their own.
func (s *Streams) SBEHandler() http.Handler {
	mux := http.NewServeMux()
	s.handle(mux, true)
	return mux
}

func (s *Streams) handle(mux *http.ServeMux, sbe bool) {
	raw := func(w http.ResponseWriter, r *http.Request) { s.open(w, r, sbe, 0, r.PathValue("stream")) }
	mux.HandleFunc("GET /ws", raw)
	mux.HandleFunc("GET /ws/{stream...}", raw)
	wrapped := func(w http.ResponseWriter, r *http.Request) {
		// A plus sign in a query is a space, but the names of streams have plus
		// signs and no spaces.
		s.open(w, r, sbe, combined, strings.ReplaceAll(r.URL.Query().Get("streams"), " ", "+"))
	}
	mux.HandleFunc("GET /stream", wrapped)
	mux.HandleFunc("GET /stream/{$}", wrapped)
}

// open upgrades a request and subscribes the connection to the streams in
// list, which separates them by slashes and can be empty.
func (s *Streams) open(w http.ResponseWriter, r *http.Request, sbe bool, v fanout.Variant, list string) {
	switch unit := r.URL.Query().Get("timeUnit"); unit {
	case "", "MILLISECOND", "millisecond":
	case "MICROSECOND", "microsecond":
		v |= micros
	default:
		refuse(w, http.StatusBadRequest, invalidRequest("unknown timeUnit %.100q", unit))
		return
	}
	// First, so that the client gets nothing older than it has seen on
	// another gateway.
	if err := s.State.Sync(r.Context()); err != nil {
		refuse(w, http.StatusServiceUnavailable, unavailable(err, nil))
		return
	}
	var names []string
	if list != "" {
		names = strings.Split(list, "/")
		slices.Sort(names)
		names = slices.Compact(names)
	}
	targets, err := s.find(names, sbe)
	if err != nil {
		refuse(w, http.StatusBadRequest, invalidRequest("%v", err))
		return
	}
	if limit := s.Registry.Options().MaxStreams; limit > 0 && len(targets) > limit {
		refuse(w, http.StatusBadRequest, tooManyStreams(limit, nil))
		return
	}

	ses := &session{streams: s, sbe: sbe}
	ses.variant.Store(uint32(v))
	ses.mu.Lock() // a request of the client waits until the connection has its streams
	defer ses.mu.Unlock()
	c, err := s.Registry.Accept(w, r, fanout.ConnOptions{OnText: ses.onText, MaxMessages: s.MaxMessages, Session: ses})
	if err != nil {
		return // Accept has answered
	}
	_ = s.subscribe(c, ses.dataVariant(), targets) // it fails only if the connection has ended
}

func refuse(w http.ResponseWriter, status int, e *controlError) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(e)
}

// Draining reports whether Drain has begun, so that a load balancer sends no
// more clients.
func (s *Streams) Draining() bool { return s.draining.Load() }

// Drain ends the service before the program stops. It refuses new connections,
// gives the load balancer the time delay to notice Draining, tells each client
// when its connection ends, and closes them evenly over the window. It returns
// when all are closed or ctx ends.
func (s *Streams) Drain(ctx context.Context, delay, window time.Duration) {
	s.draining.Store(true)
	s.Registry.StopAccepting()
	select {
	case <-time.After(delay):
	case <-ctx.Done():
	}
	s.Registry.Drain(ctx, func(c *fanout.Conn, left time.Duration) *fanout.Frame {
		if ses, ok := c.Session().(*apiSession); ok {
			return ses.shutdown(left)
		}
		ses, ok := c.Session().(*session)
		if !ok {
			return nil
		}
		v := ses.current()
		if ses.sbe {
			v &^= combined // the documentation of the SBE streams has only the raw form
		}
		t := time.Now()
		return fanout.NewFrame(false, appendVariant(nil, v, shutdownHead, func(dst []byte, unit time.Duration) []byte {
			return appendShutdown(dst, t.UnixNano(), t.Add(left).UnixNano(), unit)
		}))
	}, window)
}

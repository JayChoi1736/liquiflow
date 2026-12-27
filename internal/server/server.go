// Package server exposes the hub over HTTP: Server-Sent Events, WebSocket
// and a few JSON endpoints.
package server

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"

	"github.com/JayChoi1736/liquiflow/internal/fanout"
	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/metrics"
	"github.com/JayChoi1736/liquiflow/internal/spot"
	"github.com/JayChoi1736/liquiflow/internal/stats"
)

//go:embed web
var webFS embed.FS

// Server serves the stream endpoints.
type Server struct {
	Hub *hub.Hub
	// Delayed is the optional feed selected by the v1 delay parameter.
	Delayed *DelayedFeed
	// OriginPatterns lists extra origins allowed to open WebSocket
	// connections and check cursors (same host is always allowed). "*" allows all.
	OriginPatterns []string
	// Heartbeat is the interval for SSE keep-alives and /v1/ws pings.
	Heartbeat time.Duration
	// History serves the recorded-data endpoints. Nil answers them with 503.
	History History
	// Archive serves replay cursors older than the hub's journal; nil
	// answers them with 409.
	Archive Archive
	// WaitReady makes live streams subscribe only once the hub has state.
	// Set it when the hub is restored from a checkpoint (-kafka): the
	// restored snapshot then gets the same queue room as for any later
	// subscriber. Feeds that may never send a hello leave it unset.
	WaitReady bool
	// KafkaLag reports the event log consumer lag in records (ok false
	// while unknown); nil when the gateway does not read from Kafka.
	KafkaLag func() (records int64, ok bool)
	// Fanout holds the WebSocket connections of the spot API. /metrics shows
	// its counters unless it is nil.
	Fanout *fanout.Registry
	// Market is the state behind the spot API; nil when the gateway was
	// started without -source. /readyz shows whether it may be served.
	Market *market.State
	// Streams serves /ws and /stream from Market; nil leaves them out.
	Streams *spot.Streams
	// Stats restores the trades and bars from before the start. /readyz waits
	// for it for a minute. nil leaves that out.
	Stats *stats.Stats
	// Spot answers the paths of the spot API under spot.Prefix and at
	// spot.WebSocketPath; nil turns them off.
	Spot *spot.API

	v1              streamDrain
	archiveOnce     sync.Once
	archiveSem      chan struct{}
	archiveRejected atomic.Uint64
	parent          *Server // set only on the delayed handler view
	delay           time.Duration
}

// Handler returns the HTTP routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	delayed := s.delayedView()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /readyz", s.handleReady)
	mux.Handle("GET /metrics", metrics.Handler(s.metrics))
	mux.HandleFunc("GET /v1/symbols", s.handleSymbols)
	mux.HandleFunc("GET /v1/snapshot/{symbol}", delayed.selectFeed(s.handleSnapshot, delayed.handleSnapshot))
	mux.HandleFunc("GET /v1/stream", delayed.selectFeed(s.v1.wrap(s.handleSSE), s.v1.wrap(delayed.handleSSE)))
	mux.HandleFunc("GET /v1/replay", s.v1.wrap(s.handleReplay))
	mux.HandleFunc("GET /v1/cursor", delayed.selectFeed(s.handleCursor, delayed.handleCursor))
	mux.HandleFunc("GET /v1/cursor/check", s.cursorCheckCORS(s.v1.wrap(s.handleCursorCheck)))
	mux.HandleFunc("GET /v1/ws", delayed.selectFeed(s.v1.wrap(s.handleWS), s.v1.wrap(delayed.handleWS)))
	mux.HandleFunc("GET /v1/candles/{symbol}", s.handleCandles)
	mux.HandleFunc("GET /v1/trades/{symbol}", s.handleTrades)
	mux.HandleFunc("GET /v1/stats/{symbol}", s.handleStats)
	mux.HandleFunc("GET /v1/history/symbols", s.handleHistorySymbols)
	mux.HandleFunc("GET /v1/bbo/{symbol}", s.handleBBO)
	mux.HandleFunc("GET /v1/depth/{symbol}", s.handleDepth)
	if s.Streams != nil {
		s.Streams.Handle(mux)
	}

	static, _ := fs.Sub(webFS, "web")
	mux.Handle("GET /", http.FileServerFS(static))
	if s.Spot == nil {
		return mux
	}
	// The spot API answers every method itself. In the same mux its patterns
	// would conflict with "GET /".
	all := http.NewServeMux()
	all.Handle("/", mux)
	s.Spot.Handle(all)
	return all
}

func (s *Server) heartbeat() time.Duration {
	if s.Heartbeat > 0 {
		return s.Heartbeat
	}
	return 15 * time.Second
}

// eventTypes are the values accepted by ?types=.
var eventTypes = []string{feed.TypeHello, feed.TypeOrder, feed.TypeTrade, feed.TypeBBO, feed.TypeDepth, feed.TypeLevel, feed.TypeHeartbeat}

// parseFilter reads ?symbols=A,B&types=trade,bbo. An omitted or empty
// parameter matches everything; repeated parameters, empty list items and
// unknown types are rejected.
func parseFilter(r *http.Request) (hub.Filter, error) {
	q := r.URL.Query()
	set := func(field string) (map[string]bool, error) {
		switch vs := q[field]; {
		case len(vs) > 1:
			return nil, fmt.Errorf("multiple %s parameters; use one comma-separated list", field)
		case len(vs) == 0 || vs[0] == "":
			return nil, nil
		}
		m := make(map[string]bool)
		for p := range strings.SplitSeq(q.Get(field), ",") {
			p = strings.TrimSpace(p)
			if p == "" {
				return nil, fmt.Errorf("empty %s value in comma-separated list", field)
			}
			m[p] = true
		}
		return m, nil
	}
	var f hub.Filter
	var err error
	if f.Symbols, err = set("symbols"); err != nil {
		return f, err
	}
	if f.Types, err = set("types"); err != nil {
		return f, err
	}
	for typ := range f.Types {
		if !slices.Contains(eventTypes, typ) {
			return f, fmt.Errorf("unsupported types value %q; supported: %s", typ, strings.Join(eventTypes, ", "))
		}
	}
	return f, nil
}

// streamFilter parses the request's filter and checks its symbols against
// the engine's current hello (engine --symbols is configurable, so there is
// no fixed list). Before the first hello, or while the engine is
// disconnected, symbols cannot be checked and the subscription simply waits
// for the engine, like an unfiltered one: answering 503 here would make a
// browser EventSource give up for good instead of reconnecting.
func (s *Server) streamFilter(r *http.Request, allowGlobs bool) (hub.Filter, error) {
	f, err := parseFilter(r)
	if err != nil || len(f.Symbols) == 0 {
		return f, err
	}
	known := s.Hub.Symbols()
	if allowGlobs {
		for sym := range f.Symbols {
			if !strings.ContainsAny(sym, "*?[\\") || slices.Contains(known, sym) {
				continue
			}
			if _, err := path.Match(sym, ""); err != nil {
				return f, fmt.Errorf("invalid symbols pattern %q: %w", sym, err)
			}
			f.SymbolGlobs = append(f.SymbolGlobs, sym)
			delete(f.Symbols, sym)
		}
	}
	if len(known) == 0 {
		return f, nil
	}
	for sym := range f.Symbols {
		if !slices.Contains(known, sym) {
			return f, fmt.Errorf("unknown symbols value %q; see /v1/symbols", sym)
		}
	}
	return f, nil
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	st := s.Hub.Stats()
	code := http.StatusOK
	if !st.EngineReady {
		code = http.StatusServiceUnavailable
	}
	if s.Delayed == nil {
		writeJSON(w, code, st)
		return
	}
	writeJSON(w, code, struct {
		hub.Stats
		Delayed delayedHealth `json:"delayed"`
	}{st, s.Delayed.health()})
}

// handleReady tells a load balancer whether this gateway may serve the spot
// API. /healthz is about /v1.
func (s *Server) handleReady(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	err := errors.New("the gateway was started without -source")
	if s.Market != nil {
		err = s.Market.Err()
	}
	if err == nil && s.Stats != nil {
		err = s.Stats.Err()
	}
	if s.Streams != nil && s.Streams.Draining() {
		err = errors.New("the gateway is shutting down")
	}
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"ready": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ready": true})
}

func (s *Server) handleSymbols(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"symbols": s.Hub.Symbols()})
}

func (s *Server) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	depth, bbo, err := s.Hub.Snapshot(r.PathValue("symbol"))
	switch {
	case errors.Is(err, hub.ErrNotReady):
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	case err != nil:
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	raw := func(b []byte) json.RawMessage {
		if b == nil {
			return json.RawMessage("null")
		}
		return b
	}
	writeJSON(w, http.StatusOK, map[string]json.RawMessage{
		"depth": raw(depth),
		"bbo":   raw(bbo),
	})
}

func (s *Server) replayError(w http.ResponseWriter, code int) {
	if code == http.StatusServiceUnavailable {
		msg := "event log replay unavailable; retry shortly"
		if s.delay != 0 {
			msg = "delayed replay unavailable; retry with the same cursor"
		}
		writeJSON(w, code, map[string]string{"error": msg})
	} else if code == http.StatusConflict {
		recovery := "reconnect to /v1/stream without cursor for a fresh snapshot; historical trades cannot be restored"
		if s.delay != 0 {
			recovery = "reconnect with the same delay and without a cursor for a fresh snapshot; historical trades cannot be restored"
		}
		writeJSON(w, code, map[string]string{"error": "replay unavailable", "recovery": recovery})
	} else {
		writeJSON(w, code, map[string]string{"error": "epoch and nonnegative after seq required"})
	}
}

func (s *Server) handleCursor(w http.ResponseWriter, _ *http.Request) {
	epoch, seq := s.Hub.Cursor()
	if epoch == "" {
		msg := "engine not ready; retry when /healthz reports engine_ready"
		if s.delay != 0 {
			msg = "delayed feed not ready; retry when /healthz reports delayed.ready"
		}
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": msg})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"epoch": epoch, "seq": seq})
}

func (s *Server) handleReplay(w http.ResponseWriter, r *http.Request, ctx context.Context) {
	r = r.WithContext(ctx)
	if queryFieldCount(r.URL.RawQuery, "delay") != 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "delay is not supported for replay"})
		return
	}
	if !cursorTierMatches(r.URL.RawQuery, 0) {
		s.replayError(w, http.StatusConflict)
		return
	}
	if queryFieldCount(r.URL.RawQuery, "interval") != 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "interval is not supported for replay"})
		return
	}
	f, err := s.streamFilter(r, false)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	rp, code := s.replayFrom(r, f)
	if code != 0 {
		s.replayError(w, code)
		return
	}
	s.streamSSE(w, r, hub.LiveFilter{Filter: f}, rp)
}

// handleSSE streams events as Server-Sent Events. Each message uses the
// event type as the SSE event name and the engine seq as its id.
func (s *Server) handleSSE(w http.ResponseWriter, r *http.Request, ctx context.Context) {
	f, err := s.liveFilter(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	r = r.WithContext(ctx)
	var rp *replay
	if s.delay != 0 {
		q := r.URL.Query()
		if q.Has("epoch") {
			var code int
			rp, code = s.replayFrom(r, f.Filter)
			if code != 0 {
				s.replayError(w, code)
				return
			}
		} else if q.Has("after") {
			s.replayError(w, http.StatusBadRequest)
			return
		}
	}
	s.streamSSE(w, r, f, rp)
}

// streamSSE streams rp, a replay resolved before the response was
// committed, or when rp is nil a plain snapshot subscription to f made once
// the headers are flushed.
func (s *Server) streamSSE(w http.ResponseWriter, r *http.Request, f hub.LiveFilter, rp *replay) {
	defer rp.close(s.Hub)
	ctx := r.Context()
	drain := s.drain()
	rc := http.NewResponseController(w)
	var deadlineMu sync.Mutex
	setWriteDeadline := func() {
		deadlineMu.Lock()
		defer deadlineMu.Unlock()
		if drain.abort.Err() == nil {
			_ = rc.SetWriteDeadline(time.Now().Add(10 * time.Second))
		}
	}
	// On HTTP/1 the controller sets the net.Conn deadline, which can
	// interrupt a blocked Flush. Wait for it before returning the writer.
	if r.ProtoMajor == 1 {
		done := make(chan struct{})
		stop := context.AfterFunc(drain.abort, func() {
			deadlineMu.Lock()
			_ = rc.SetWriteDeadline(time.Now())
			deadlineMu.Unlock()
			close(done)
		})
		defer func() {
			if !stop() {
				<-done
			}
		}()
	}
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	if err := rc.Flush(); err != nil {
		return
	}
	var buf bytes.Buffer
	var sub *hub.Subscriber
	switch {
	case rp == nil:
		if sub = s.subscribe(ctx, f); sub == nil {
			return
		}
		defer s.Hub.Unsubscribe(sub)
	case rp.reader != nil:
		err := s.catchUp(ctx, rp, f.Filter, func(msg []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			buf.Reset()
			writeSSE(&buf, msg)
			setWriteDeadline()
			_, err := w.Write(buf.Bytes())
			return err
		}, rc.Flush)
		if err != nil {
			if signal := replayEnd(err); signal.Code != 0 && ctx.Err() == nil && drain.shutdown.Err() == nil {
				data, _ := json.Marshal(signal)
				setWriteDeadline()
				if _, err := fmt.Fprintf(w, "event: error\ndata: %s\n\n", data); err == nil {
					_ = rc.Flush()
				}
			}
			return
		}
		sub = rp.sub
	default:
		sub = rp.sub
	}

	tick := time.NewTicker(s.heartbeat())
	defer tick.Stop()

	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if _, err := w.Write([]byte(": ping\n\n")); err != nil {
				return
			}
			if err := rc.Flush(); err != nil {
				return
			}
		case msg, ok := <-sub.C:
			if !ok {
				if err := sub.Err(); err != nil && drain.shutdown.Err() == nil {
					_, _ = w.Write([]byte("event: error\ndata: {\"error\":\"" + err.Error() + "\"}\n\n"))
					_ = rc.Flush()
				}
				return
			}
			buf.Reset()
			writeSSE(&buf, msg)
			// Drain whatever else is already queued into the same write.
			for drained := false; !drained && buf.Len() < 256<<10; {
				select {
				case m, ok := <-sub.C:
					if !ok {
						drained = true
						break
					}
					writeSSE(&buf, m)
				default:
					drained = true
				}
			}
			setWriteDeadline()
			if _, err := w.Write(buf.Bytes()); err != nil {
				return
			}
			if err := rc.Flush(); err != nil {
				return
			}
		}
	}
}

func writeSSE(buf *bytes.Buffer, msg []byte) {
	var hdr struct {
		Seq  uint64 `json:"seq"`
		Type string `json:"type"`
	}
	if json.Unmarshal(msg, &hdr) == nil && hdr.Type != "" {
		buf.WriteString("event: ")
		buf.WriteString(hdr.Type)
		buf.WriteString("\nid: ")
		buf.WriteString(jsonUint(hdr.Seq))
		buf.WriteByte('\n')
	}
	buf.WriteString("data: ")
	buf.Write(msg)
	buf.WriteString("\n\n")
}

func jsonUint(v uint64) string {
	b, _ := json.Marshal(v)
	return string(b)
}

// handleWS streams events over WebSocket, one JSON event per text message.
// The connection is write-only; client messages close it.
func (s *Server) handleWS(w http.ResponseWriter, r *http.Request, work context.Context) {
	q := r.URL.Query()
	hasEpoch, hasAfter := q.Has("epoch"), q.Has("after")
	f, err := s.liveFilter(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	var rp *replay
	if hasEpoch {
		var code int
		rp, code = s.replayFrom(r.WithContext(work), f.Filter)
		if code != 0 {
			s.replayError(w, code)
			return
		}
	} else if hasAfter {
		s.replayError(w, http.StatusBadRequest)
		return
	}
	defer rp.close(s.Hub)
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		OriginPatterns:  s.OriginPatterns,
		CompressionMode: websocket.CompressionContextTakeover,
	})
	if err != nil {
		slog.Debug("websocket accept failed", "err", err)
		return
	}
	defer conn.CloseNow()

	// Canceling a WebSocket I/O context closes the socket. Stop replay and
	// subscription work first, but keep the socket alive for the close frame.
	transport, stopTransport := context.WithCancel(r.Context())
	defer stopTransport()
	drain := s.drain()
	stopAbort := context.AfterFunc(drain.abort, stopTransport)
	defer stopAbort()
	peer, stopPeer := context.WithCancel(transport)
	go func() {
		defer stopPeer()
		// CloseRead closes on data from its own goroutine, then waits for itself.
		if _, _, err := conn.Reader(peer); err == nil {
			_ = conn.Close(websocket.StatusPolicyViolation, "unexpected data message")
		}
	}()
	ctx, cancel := context.WithCancel(peer)
	defer cancel()
	stopWork := context.AfterFunc(work, cancel)
	defer stopWork()
	pingCtx, stopPing := context.WithCancel(peer)
	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		s.pingWS(pingCtx, conn, func() {
			if drain.shutdown.Err() == nil {
				stopTransport()
			}
		})
	}()
	defer func() {
		stopPing()
		<-heartbeatDone
	}()
	var status websocket.StatusCode
	var reason string
	defer func() {
		if drain.shutdown.Err() != nil {
			status, reason = websocket.StatusGoingAway, "shutdown"
		}
		if status != 0 {
			_ = conn.Close(status, reason)
		}
	}()
	write := func(msg []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		wctx, cancel := context.WithTimeout(peer, 10*time.Second)
		defer cancel()
		return conn.Write(wctx, websocket.MessageText, msg)
	}
	var sub *hub.Subscriber
	switch {
	case rp == nil:
		if sub = s.subscribe(ctx, f); sub == nil {
			return
		}
		defer s.Hub.Unsubscribe(sub)
	case rp.reader != nil:
		err := s.catchUp(ctx, rp, f.Filter, write, func() error { return nil })
		if err != nil {
			if ctx.Err() == nil {
				signal := replayEnd(err)
				status, reason = signal.Code, signal.Reason
			}
			return
		}
		sub = rp.sub
	default:
		sub = rp.sub
	}

	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-sub.C:
			if !ok {
				if errors.Is(sub.Err(), hub.ErrSlowConsumer) {
					status, reason = websocket.StatusTryAgainLater, "slow consumer"
				} else {
					status = websocket.StatusGoingAway
				}
				return
			}
			if err := write(msg); err != nil {
				return
			}
		}
	}
}

// coder/websocket allows Ping to run concurrently with Write. Only handleWS
// writes data messages, so replay and live events stay in order.
func (s *Server) pingWS(ctx context.Context, conn *websocket.Conn, stop context.CancelFunc) {
	tick := time.NewTicker(s.heartbeat())
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := conn.Ping(pctx)
			cancel()
			if err != nil {
				stop()
				return
			}
		}
	}
}

// subscribe subscribes to live events, waiting for hub state if WaitReady.
// It returns nil if ctx ends first.
func (s *Server) subscribe(ctx context.Context, f hub.LiveFilter) *hub.Subscriber {
	if !s.WaitReady {
		return s.Hub.SubscribeLive(f)
	}
	sub, err := s.Hub.SubscribeLiveReady(ctx, f)
	if err != nil {
		return nil
	}
	return sub
}

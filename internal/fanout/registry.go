// Package fanout delivers messages to WebSocket connections by stream name.
//
// A message is encoded once for each variant that somebody receives, and all
// receivers share the bytes of the finished WebSocket frame. A slow client
// never delays another one. The package knows nothing about the messages. The
// design is in docs/spot-api-architecture.md, sections 3 and 6.
//
// Locks are taken in this order: Conn.subMu, Stream.mu, Conn.mu. Registry.mu
// comes before Conn.mu and is never held together with the other two. No lock
// is held during a socket write.
package fanout

import (
	"bytes"
	"context"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gobwas/ws"

	"github.com/JayChoi1736/liquiflow/internal/budget"
	"github.com/JayChoi1736/liquiflow/internal/metrics"
)

// Options are the limits of a gateway. 0 turns a limit off.
type Options struct {
	MaxConnections int            // open at the same time
	AcceptRate     int            // upgrades per second, for all clients together
	ConnectLimit   int            // connection attempts per client IP in 5 minutes
	TrustedProxies []netip.Prefix // whose X-Forwarded-For header is believed

	MaxStreams   int           // per connection
	MaxLifetime  time.Duration // of a connection
	PingInterval time.Duration
	PongTimeout  time.Duration // from a ping until its pong

	FlushInterval time.Duration // shortest time between two writes to one connection
	MaxQueueAge   time.Duration // from the publication of a frame until the kernel has it
	RequestMemory *budget.Bytes // long messages from clients, and frames of Conn.Send
}

// DefaultOptions returns the limits of docs/spot-api-architecture.md, section 6.
// RequestMemory is not set, because other packages count against it too.
func DefaultOptions() Options {
	return Options{
		MaxConnections: 11_000,
		AcceptRate:     2_000,
		ConnectLimit:   300,
		MaxStreams:     1024,
		MaxLifetime:    24 * time.Hour,
		PingInterval:   20 * time.Second,
		PongTimeout:    time.Minute,
		FlushInterval:  20 * time.Millisecond,
		MaxQueueAge:    5 * time.Second,
	}
}

// ConnOptions belong to one connection.
type ConnOptions struct {
	// OnText handles a text message. It runs on the reader goroutine of the
	// connection, one message at a time, and must not keep the bytes.
	OnText func(*Conn, []byte)
	// MaxMessages is the number of messages that the client may send per
	// second. Text, ping and pong count. 0 means no limit.
	MaxMessages int
	// Session is what the caller wants to know about the connection later, for
	// example in the notice of Drain. Conn.Session returns it.
	Session any
	// Refuse answers a request that Accept does not upgrade. The headers for
	// the status, such as Retry-After, are already set. nil answers in plain
	// text.
	Refuse func(w http.ResponseWriter, status int, reason string)
}

// Registry holds the streams and the connections of a gateway.
type Registry struct {
	opts     Options
	blocked  time.Duration // a write that takes longer waits for its client
	upgrader ws.HTTPUpgrader

	mu       sync.Mutex
	streams  map[string]*Stream
	conns    map[*Conn]struct{}
	admitted int // connections, and upgrades that are not finished
	refusing bool
	empty    chan struct{} // closed when refusing is set and admitted is 0
	accepts  window
	attempts attempts

	activeStreams, subscriptions      atomic.Int64
	sentMessages, sentBytes, replaced atomic.Int64
	slowQueue, slowAge                atomic.Int64
	sendDelay                         *metrics.Histogram
}

// New returns a Registry without streams.
func New(o Options) *Registry {
	r := &Registry{
		opts:     o,
		blocked:  o.FlushInterval,
		upgrader: ws.HTTPUpgrader{Timeout: 5 * time.Second},
		streams:  make(map[string]*Stream),
		conns:    make(map[*Conn]struct{}),
		empty:    make(chan struct{}),
		attempts: attempts{clients: make(map[netip.Addr]window), swept: now()},
		sendDelay: metrics.NewHistogram(5*time.Millisecond, 10*time.Millisecond, 25*time.Millisecond,
			50*time.Millisecond, 100*time.Millisecond, 250*time.Millisecond, 500*time.Millisecond,
			time.Second, 2500*time.Millisecond, 5*time.Second),
	}
	if r.blocked <= 0 {
		r.blocked = DefaultOptions().FlushInterval // every write takes longer than 0
	}
	return r
}

// Options returns the limits that the registry was made with.
func (r *Registry) Options() Options { return r.opts }

// Stream returns the stream with this name and creates it if needed. mode
// counts only then. Streams are never removed, so the caller checks names from
// clients first.
func (r *Registry) Stream(name string, mode Mode) *Stream {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.streams[name]
	if s == nil {
		s = &Stream{reg: r, name: name, id: uint32(len(r.streams)), mode: mode}
		r.streams[name] = s
	}
	return s
}

// Accept upgrades a request and starts the connection. If it returns an error,
// it has already answered the request.
func (r *Registry) Accept(w http.ResponseWriter, req *http.Request, o ConnOptions) (*Conn, error) {
	refused := r.admit(ClientIP(req, r.opts.TrustedProxies))
	if refused == nil {
		if refused = checkHandshake(req); refused != nil {
			r.release()
		}
	}
	if refused != nil {
		if refused.retryAfter > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(refused.retrySeconds()))
		}
		if refused.status == http.StatusUpgradeRequired {
			w.Header().Set("Sec-WebSocket-Version", "13")
		}
		if o.Refuse != nil {
			o.Refuse(w, refused.status, refused.reason)
		} else {
			http.Error(w, refused.reason, refused.status)
		}
		return nil, refused
	}
	sock, rw, _, err := r.upgrader.Upgrade(req, w)
	if err != nil {
		if sock != nil {
			_ = sock.Close()
		}
		r.release()
		return nil, err
	}
	if s, ok := sock.(*net.TCPConn); ok {
		_ = s.SetWriteBuffer(SendBuffer)
		_ = s.SetReadBuffer(ReceiveBuffer)
	}
	// A client may send its first message without waiting for the answer. The
	// buffers of net/http have it then, and the connection must not keep them.
	var src io.Reader = sock
	if n := rw.Reader.Buffered(); n > 0 {
		early, _ := rw.Reader.Peek(n)
		src = io.MultiReader(bytes.NewReader(bytes.Clone(early)), sock)
	}
	return r.start(sock, src, o), nil
}

// admit counts a connection attempt of the client, or says why the gateway
// refuses it. An attempt that is refused does not count.
func (r *Registry) admit(client netip.Addr) *refusal {
	r.mu.Lock()
	defer r.mu.Unlock()
	t := now()
	if r.refusing {
		return &refusal{http.StatusServiceUnavailable, 0, "the gateway is shutting down"}
	}
	if d := r.attempts.clients[client].wait(t, attemptSpan, r.opts.ConnectLimit); d > 0 {
		return &refusal{http.StatusTooManyRequests, d, "too many connection attempts"}
	}
	if limit := r.opts.MaxConnections; limit > 0 && r.admitted >= limit {
		return &refusal{http.StatusServiceUnavailable, 0, "too many connections"}
	}
	if d := r.accepts.wait(t, time.Second, r.opts.AcceptRate); d > 0 {
		return &refusal{http.StatusServiceUnavailable, d, "too many new connections"}
	}
	if r.opts.ConnectLimit > 0 {
		r.attempts.add(client, t)
	}
	r.accepts.add(t, time.Second)
	r.admitted++
	return nil
}

func (r *Registry) release() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.admitted--
	r.checkEmptyLocked()
}

// start runs an admitted connection. src is sock, after the bytes that have
// already been read from it.
func (r *Registry) start(sock net.Conn, src io.Reader, o ConnOptions) *Conn {
	t := now()
	c := &Conn{
		reg: r, sock: sock, opts: o, opened: t,
		nonce: rand.Uint64(), wake: make(chan struct{}, 1),
		writeStart: t - r.opts.FlushInterval, nextPing: t + r.opts.PingInterval,
	}
	r.mu.Lock()
	r.conns[c] = struct{}{}
	refusing := r.refusing
	r.mu.Unlock()
	if refusing {
		c.Close(ws.StatusGoingAway, shutdownReason)
	}
	go c.readLoop(src)
	go c.writeLoop()
	return c
}

func (r *Registry) remove(c *Conn) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.conns, c)
	r.admitted--
	r.checkEmptyLocked()
}

func (r *Registry) checkEmptyLocked() {
	if r.refusing && r.admitted == 0 {
		close(r.empty)
	}
}

// CloseAll closes every connection. New ones are still accepted.
func (r *Registry) CloseAll(code ws.StatusCode, reason string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for c := range r.conns {
		c.Close(code, reason)
	}
}

const shutdownReason = "server shutdown"

// StopAccepting refuses new connections with status 503 from now on.
func (r *Registry) StopAccepting() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.refusing {
		r.refusing = true
		r.checkEmptyLocked()
	}
}

// Drain refuses new connections, sends each open one the frame that notice
// returns for it, and closes them with 1001 at even intervals over the window.
// left is the time until the gateway closes this connection. Drain returns when
// all are closed. When ctx ends, it closes the rest at once and returns. notice
// can be nil, or return nil for a connection that gets none.
func (r *Registry) Drain(ctx context.Context, notice func(c *Conn, left time.Duration) *Frame, window time.Duration) {
	r.StopAccepting()
	r.mu.Lock()
	conns := make([]*Conn, 0, len(r.conns))
	for c := range r.conns {
		conns = append(conns, c)
	}
	r.mu.Unlock()
	defer r.CloseAll(ws.StatusGoingAway, shutdownReason)

	start := now()
	end := func(i int) time.Duration { // of the connection i
		return start + window*time.Duration(i+1)/time.Duration(len(conns))
	}
	if notice != nil {
		for i, c := range conns {
			if f := notice(c, end(i)-now()); f != nil {
				c.enqueue(&Frame{data: f.data, at: now()})
			}
		}
	}
	timer := time.NewTimer(0)
	defer timer.Stop()
	for i, c := range conns {
		timer.Reset(end(i) - now())
		select {
		case <-timer.C:
			c.Close(ws.StatusGoingAway, shutdownReason)
		case <-ctx.Done():
			return
		}
	}
	select {
	case <-r.empty:
	case <-ctx.Done():
	}
}

// Metrics returns the samples of this package for /metrics.
func (r *Registry) Metrics() []metrics.Metric {
	t := now()
	r.mu.Lock()
	open, blocked := len(r.conns), 0
	for c := range r.conns {
		if c.blocked(t) {
			blocked++
		}
	}
	r.mu.Unlock()
	const slowHelp = "Connections closed with 1013 because the client was too slow: its queue was full (queue_full), or a message waited too long (queue_age)."
	return []metrics.Metric{
		{Name: "liquiflow_ws_connections", Type: "gauge", Help: "Open WebSocket connections of the spot API, without /v1/ws.", Value: int64(open)},
		{Name: "liquiflow_ws_blocked_connections", Type: "gauge", Help: "Connections whose current write waits for the client.", Value: int64(blocked)},
		{Name: "liquiflow_ws_streams", Type: "gauge", Help: "Streams with at least one subscriber.", Value: r.activeStreams.Load()},
		{Name: "liquiflow_ws_subscriptions", Type: "gauge", Help: "Subscriptions of all connections together.", Value: r.subscriptions.Load()},
		{Name: "liquiflow_ws_sent_messages_total", Type: "counter", Help: "Messages that the kernel has accepted, including replies, pings and pongs.", Value: r.sentMessages.Load()},
		{Name: "liquiflow_ws_sent_bytes_total", Type: "counter", Help: "Bytes that the kernel has accepted, including WebSocket headers.", Value: r.sentBytes.Load()},
		{Name: "liquiflow_ws_replaced_messages_total", Type: "counter", Help: "Messages of latest-value streams that a newer one replaced because the client was behind.", Value: r.replaced.Load()},
		{Name: "liquiflow_ws_slow_disconnects_total", Type: "counter", Help: slowHelp, Labels: `reason="queue_full"`, Value: r.slowQueue.Load()},
		{Name: "liquiflow_ws_slow_disconnects_total", Type: "counter", Help: slowHelp, Labels: `reason="queue_age"`, Value: r.slowAge.Load()},
		{Name: "liquiflow_ws_send_delay_seconds", Type: "histogram", Help: "Time from the publication of a message until the kernel has accepted it. All messages of one write count with the time of the oldest.", Histogram: r.sendDelay},
	}
}

package fanout

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"

	"github.com/gobwas/ws"

	"github.com/JayChoi1736/liquiflow/internal/metrics"
)

// memoryConn accepts every write at once and remembers where the bytes were.
type memoryConn struct {
	net.Conn // nil; only the methods below are used
	closed   chan struct{}
	once     sync.Once

	mu     sync.Mutex
	writes []*byte
}

func newMemoryConn() *memoryConn { return &memoryConn{closed: make(chan struct{})} }

func (m *memoryConn) Write(b []byte) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.writes = append(m.writes, unsafe.SliceData(b))
	return len(b), nil
}

func (m *memoryConn) Read([]byte) (int, error)         { <-m.closed; return 0, io.EOF }
func (m *memoryConn) Close() error                     { m.once.Do(func() { close(m.closed) }); return nil }
func (m *memoryConn) SetDeadline(time.Time) error      { return nil }
func (m *memoryConn) SetReadDeadline(time.Time) error  { return nil }
func (m *memoryConn) SetWriteDeadline(time.Time) error { return nil }

// All receivers write the same bytes, which NewFrame has made once.
func TestReceiversShareTheFrame(t *testing.T) {
	const receivers, size = 40, 1 << 20
	inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
		s := r.Stream("s", Ordered)
		socks := make([]*memoryConn, receivers)
		for i := range socks {
			if refused := r.admit(netip.Addr{}); refused != nil {
				t.Fatal(refused)
			}
			socks[i] = newMemoryConn()
			subscribe(t, r.start(socks[i], socks[i], ConnOptions{}), s)
		}
		synctest.Wait()
		payload := make([]byte, size)
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		var frame *Frame
		s.Publish(func(Variant) *Frame {
			frame = NewFrame(false, payload)
			return frame
		})
		synctest.Wait()
		runtime.ReadMemStats(&after)
		if n := after.TotalAlloc - before.TotalAlloc; n > 3*size {
			t.Errorf("%d bytes allocated to send %d bytes to %d receivers", n, size, receivers)
		}
		for i, sock := range socks {
			if len(sock.writes) != 1 || sock.writes[0] != unsafe.SliceData(frame.data) {
				t.Errorf("receiver %d wrote %d buffers, or a copy", i, len(sock.writes))
			}
			sock.Close()
		}
	})
}

// Publish must not even look at a connection that does not subscribe to the
// stream. It would wait for the locks that this test holds.
func TestPublishTouchesOnlyReceivers(t *testing.T) {
	r := New(DefaultOptions())
	s, other := r.Stream("s", Ordered), r.Stream("other", Ordered)
	receiver, stranger, former := idleConn(r), idleConn(r), idleConn(r)
	subscribe(t, receiver, s)
	subscribe(t, stranger, other)
	subscribe(t, former, s, other)
	former.Unsubscribe(s)
	for _, c := range []*Conn{stranger, former} {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.subMu.Lock()
		defer c.subMu.Unlock()
	}
	other.mu.Lock()
	defer other.mu.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Publish(text("x"))
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Publish waits for something that does not belong to its receivers")
	}
	if len(receiver.queue) != 1 {
		t.Errorf("the receiver has %d frames", len(receiver.queue))
	}
}

// The cost of Publish must not depend on connections and subscriptions that it
// does not concern. The test above misses a walk that takes no lock.
func TestPublishCostWithStrangers(t *testing.T) {
	r := New(DefaultOptions())
	s := r.Stream("s", Ordered)
	receiver := idleConn(r)
	subscribe(t, receiver, s)
	frame := NewFrame(false, []byte("x"))
	fastest := func() time.Duration {
		best := time.Hour
		for range 1000 {
			receiver.queue = receiver.queue[:0]
			start := time.Now()
			for range 20 { // one alone is too short for the clock
				s.Publish(func(Variant) *Frame { return frame })
			}
			best = min(best, time.Since(start))
		}
		return best
	}
	alone := fastest()

	others := make([]*Stream, 10)
	for i := range others {
		others[i] = r.Stream(strconv.Itoa(i), Ordered)
	}
	for range 10_000 { // values in memory, without a socket
		c := idleConn(r)
		r.conns[c] = struct{}{}
		subscribe(t, c, others...)
	}
	if crowded := fastest(); crowded > 5*alone {
		t.Errorf("20 messages for one receiver take %v, and %v with 100,000 subscriptions to other streams", alone, crowded)
	}
}

// idleConn returns a connection without goroutines and without a socket, so
// frames stay in its queue.
func idleConn(r *Registry) *Conn {
	return &Conn{reg: r, sock: newMemoryConn(), wake: make(chan struct{}, 1)}
}

func TestSubscribersOfOneStream(t *testing.T) {
	r := New(DefaultOptions())
	s := r.Stream("s", Ordered)
	if r.Stream("s", Latest) != s {
		t.Fatal("the same name gave another stream")
	}
	conns := make([]*Conn, 5)
	for i := range conns {
		conns[i] = idleConn(r)
		subscribe(t, conns[i], s)
	}
	// Remove from the middle, the end and the beginning.
	for _, i := range []int{2, 4, 0} {
		conns[i].Unsubscribe(s)
		conns[i].Unsubscribe(s) // has no effect
	}
	s.Publish(text("x"))
	for i, want := range []int{0, 1, 0, 1, 0} {
		if n := len(conns[i].queue); n != want {
			t.Errorf("connection %d got %d frames, want %d", i, n, want)
		}
	}
	if r.subscriptions.Load() != 2 || r.activeStreams.Load() != 1 {
		t.Errorf("%d subscriptions on %d streams", r.subscriptions.Load(), r.activeStreams.Load())
	}
	conns[1].Unsubscribe(s)
	one := s.HasSubscribers()
	conns[3].Unsubscribe(s)
	if !one || s.HasSubscribers() {
		t.Errorf("HasSubscribers is %t with one and %t with none", one, s.HasSubscribers())
	}
}

func TestCloseGroups(t *testing.T) {
	inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
		a, b := r.Stream("a", Ordered), r.Stream("b", Ordered)
		onA, peerA := open(t, r, ConnOptions{})
		onB, peerB := open(t, r, ConnOptions{})
		subscribe(t, onA, a, b)
		subscribe(t, onB, b)
		a.Close(1012, "symbol removed")
		peerA.wantClose(1012, "symbol removed")
		b.Publish(text("still here"))
		peerB.want(ws.OpText, "still here")
		_, peerNone := open(t, r, ConnOptions{})
		go r.CloseAll(1012, "restart")
		peerB.wantClose(1012, "restart")
		peerNone.wantClose(1012, "restart")
	})
}

func TestDrain(t *testing.T) {
	inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
		const conns = 30
		start := now()
		var mu sync.Mutex
		var closed []time.Duration
		for range conns {
			_, peer := open(t, r, ConnOptions{})
			go func() {
				before := peer.wantClose(ws.StatusGoingAway, "server shutdown")
				mu.Lock()
				defer mu.Unlock()
				closed = append(closed, now()-start)
				if before[0].op != ws.OpText || before[0].body != "bye" || before[0].at != start {
					t.Errorf("first frame %v, want the notice at once", before[0])
				}
			}()
		}
		var left []time.Duration
		notice := NewFrame(false, []byte("bye"))
		r.Drain(t.Context(), func(_ *Conn, d time.Duration) *Frame { left = append(left, d); return notice }, 30*time.Second)
		if d := now() - start; d != 30*time.Second {
			t.Errorf("Drain returned after %v", d)
		}
		synctest.Wait()
		if !slices.Equal(left, closed) {
			t.Errorf("the notices promise %v, but the connections closed after %v", left, closed)
		}
		for i, at := range closed {
			if want := time.Duration(i+1) * time.Second; at != want {
				t.Errorf("connection %d closed after %v, want %v", i, at, want)
			}
		}
		if refused := r.admit(netip.Addr{}); refused == nil || refused.status != http.StatusServiceUnavailable {
			t.Errorf("a new connection after Drain: %v", refused)
		}
	})
}

func TestDrainStopsWithItsContext(t *testing.T) {
	inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
		start := now()
		for range 3 {
			_, peer := open(t, r, ConnOptions{})
			go peer.answerPings()
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		r.Drain(ctx, func(*Conn, time.Duration) *Frame { return nil }, time.Hour)
		if d := now() - start; d != time.Second {
			t.Errorf("Drain returned after %v", d)
		}
	})
}

func TestDrainWithoutConnections(t *testing.T) {
	inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
		start := now()
		r.StopAccepting()
		r.Drain(t.Context(), func(*Conn, time.Duration) *Frame { return nil }, time.Hour)
		if now() != start {
			t.Errorf("Drain waited %v for nobody", now()-start)
		}
	})
}

// An upgrade that was admitted before the shutdown is closed when it is done.
func TestUpgradeDuringShutdown(t *testing.T) {
	inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
		if refused := r.admit(netip.Addr{}); refused != nil {
			t.Fatal(refused)
		}
		go func() {
			time.Sleep(time.Second)
			_, peer := startAdmitted(t, r, ConnOptions{})
			peer.answerPings()
		}()
		start := now()
		r.Drain(t.Context(), func(*Conn, time.Duration) *Frame { return nil }, time.Minute)
		if d := now() - start; d != time.Second {
			t.Errorf("Drain returned after %v, want the end of the last upgrade", d)
		}
	})
}

func TestAdmission(t *testing.T) {
	a, b := netip.MustParseAddr("192.0.2.1"), netip.MustParseAddr("192.0.2.2")
	check := func(t *testing.T, r *Registry, ip netip.Addr, status int, retry time.Duration) {
		t.Helper()
		refused := r.admit(ip)
		if refused == nil {
			refused = &refusal{}
		}
		if refused.status != status || refused.retryAfter != retry {
			t.Fatalf("status %d, retry after %v; want %d, %v", refused.status, refused.retryAfter, status, retry)
		}
	}
	t.Run("attempts per client", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := New(DefaultOptions())
			for range 300 {
				check(t, r, a, 0, 0)
				r.release()
			}
			check(t, r, a, 429, 5*time.Minute)
			check(t, r, b, 0, 0)
			time.Sleep(5*time.Minute - time.Second)
			check(t, r, a, 429, time.Second)
			time.Sleep(time.Second)
			check(t, r, a, 0, 0)
			if n := len(r.attempts.clients); n != 1 {
				t.Errorf("%d clients in memory, b has left 5 minutes ago", n)
			}
		})
	})
	t.Run("open connections", func(t *testing.T) {
		r := New(Options{MaxConnections: 2, ConnectLimit: 3})
		check(t, r, a, 0, 0)
		check(t, r, a, 0, 0)
		for range 5 { // must not count as attempts, because the client did nothing wrong
			check(t, r, a, 503, 0)
		}
		r.release()
		check(t, r, a, 0, 0)
	})
	t.Run("upgrades per second", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := New(Options{AcceptRate: 2})
			check(t, r, a, 0, 0)
			time.Sleep(300 * time.Millisecond)
			check(t, r, b, 0, 0)
			check(t, r, b, 503, 700*time.Millisecond)
			time.Sleep(700 * time.Millisecond)
			check(t, r, b, 0, 0)
		})
	})
	t.Run("no limits", func(t *testing.T) {
		r := New(Options{})
		for range 20_000 {
			check(t, r, a, 0, 0)
		}
	})
}

func TestAcceptRefuses(t *testing.T) {
	r := New(Options{AcceptRate: 1})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if _, err := r.Accept(w, req, ConnOptions{}); err == nil {
			t.Error("accepted")
		}
	}))
	defer server.Close()
	get := func() *http.Response {
		resp, err := http.Get(server.URL)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp
	}
	if resp := get(); resp.StatusCode != http.StatusBadRequest {
		t.Errorf("a request without an upgrade: %s", resp.Status)
	}
	if resp := get(); resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") != "1" {
		t.Errorf("above the accept rate: %s, Retry-After %q", resp.Status, resp.Header.Get("Retry-After"))
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.admitted != 0 {
		t.Errorf("%d connections counted after failed upgrades", r.admitted)
	}
}

func TestClientIP(t *testing.T) {
	trusted := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("fd00::/8")}
	for _, tc := range []struct {
		remote    string
		forwarded []string
		want      string
	}{
		{"192.0.2.1:5000", nil, "192.0.2.1"},
		{"192.0.2.1:5000", []string{"198.51.100.7"}, "192.0.2.1"}, // not from a proxy
		{"10.0.0.1:5000", nil, "10.0.0.1"},
		{"10.0.0.1:5000", []string{"198.51.100.7"}, "198.51.100.7"},
		{"10.0.0.1:5000", []string{"203.0.113.9, 198.51.100.7"}, "198.51.100.7"}, // the first one is the client's claim
		{"10.0.0.1:5000", []string{"203.0.113.9", "198.51.100.7, 10.0.0.2"}, "198.51.100.7"},
		{"10.0.0.1:5000", []string{"10.0.0.3, 10.0.0.2"}, "10.0.0.3"},
		{"10.0.0.1:5000", []string{"198.51.100.7, unknown"}, "10.0.0.1"},
		{"[::ffff:10.0.0.1]:5000", []string{"::ffff:198.51.100.7"}, "198.51.100.7"},
		{"[2001:db8:1:2:3:4:5:6]:5000", nil, "2001:db8:1:2::"},
		{"[fe80::1%en0]:5000", nil, "fe80::"},
		{"[fd00::1]:5000", []string{"2001:db8:1:2:ffff::1"}, "2001:db8:1:2::"},
		{"@", nil, "invalid IP"}, // Unix socket
		{"10.0.0.1:5000", []string{""}, "10.0.0.1"},
		{"10.0.0.1:5000", []string{", 198.51.100.7"}, "198.51.100.7"},
	} {
		req := &http.Request{RemoteAddr: tc.remote, Header: http.Header{"X-Forwarded-For": tc.forwarded}}
		if got := ClientIP(req, trusted).String(); got != tc.want {
			t.Errorf("%s %q: %s, want %s", tc.remote, tc.forwarded, got, tc.want)
		}
	}
}

func TestMetrics(t *testing.T) {
	inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
		values := func() map[string]int64 {
			got := map[string]int64{}
			for _, m := range r.Metrics() {
				if m.Histogram == nil {
					got[m.Name+m.Labels] = m.Value
				}
			}
			return got
		}
		check := func(when string, want map[string]int64) {
			t.Helper()
			got := values()
			for name, value := range want {
				if got["liquiflow_ws_"+name] != value {
					t.Errorf("%s: %s = %d, want %d", when, name, got["liquiflow_ws_"+name], value)
				}
			}
		}
		s, latest := r.Stream("s", Ordered), r.Stream("latest", Latest)
		c, peer := open(t, r, ConnOptions{})
		_, idle := open(t, r, ConnOptions{})
		go idle.answerPings()
		subscribe(t, c, s, latest)
		s.Publish(text("12345"))
		check("before the client reads", map[string]int64{"connections": 2, "streams": 2, "subscriptions": 2, "sent_messages_total": 0, "blocked_connections": 0})
		time.Sleep(time.Second)
		latest.Publish(number(1))
		latest.Publish(number(2))
		check("blocked", map[string]int64{"blocked_connections": 1, "replaced_messages_total": 1})
		peer.want(ws.OpText, "12345")
		peer.want(ws.OpText, "2")
		synctest.Wait()
		check("after reading", map[string]int64{"sent_messages_total": 2, "sent_bytes_total": 7 + 3, "blocked_connections": 0})
		page := httptest.NewRecorder()
		metrics.Handler(r.Metrics).ServeHTTP(page, httptest.NewRequest("GET", "/metrics", nil))
		for _, line := range []string{ // one message has waited for 1 second, the other one not at all
			`liquiflow_ws_send_delay_seconds_bucket{le="0.005"} 1`,
			`liquiflow_ws_send_delay_seconds_bucket{le="0.5"} 1`,
			`liquiflow_ws_send_delay_seconds_bucket{le="1"} 2`,
			`liquiflow_ws_send_delay_seconds_sum 1`,
			`liquiflow_ws_send_delay_seconds_count 2`,
		} {
			if !strings.Contains(page.Body.String(), line+"\n") {
				t.Errorf("/metrics has no line %q:\n%s", line, page.Body)
			}
		}
		s.Publish(text("never read"))
		time.Sleep(6 * time.Second)
		synctest.Wait()
		check("after the age limit", map[string]int64{
			"connections": 1, "streams": 0, "subscriptions": 0,
			`slow_disconnects_total` + `reason="queue_age"`:  1,
			`slow_disconnects_total` + `reason="queue_full"`: 0,
		})
		r.CloseAll(ws.StatusGoingAway, "")
	})
}

func BenchmarkPublish(b *testing.B) {
	// The receivers have no socket and no goroutine. This is the time to queue
	// one shared frame for each of them, without waking a writer.
	for _, receivers := range []int{1, 50, 10_000} {
		b.Run("receivers="+strconv.Itoa(receivers), func(b *testing.B) {
			r := New(DefaultOptions())
			s := r.Stream("s", Ordered)
			conns := make([]*Conn, receivers)
			for i := range conns {
				conns[i] = idleConn(r)
				subscribe(b, conns[i], s)
			}
			payload := make([]byte, 170)
			b.ReportAllocs()
			for b.Loop() {
				s.Publish(func(Variant) *Frame { return NewFrame(false, payload) })
				if len(conns[0].queue) == maxBatch {
					b.StopTimer()
					for _, c := range conns {
						clear(c.queue)
						c.queue = c.queue[:0]
					}
					b.StartTimer()
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(receivers), "ns/receiver")
		})
	}
}

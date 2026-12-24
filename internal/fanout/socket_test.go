package fanout

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gobwas/ws"
)

// The tests in this file use real sockets on the loopback interface, never
// more than 25 connections at a time.

// serve starts an HTTP server that upgrades every request.
func serve(t testing.TB, r *Registry, onText func(*Conn, []byte)) (url string) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if _, err := r.Accept(w, req, ConnOptions{OnText: onText}); err != nil {
			t.Errorf("accept: %v", err)
		}
	}))
	t.Cleanup(server.Close)
	return "ws" + strings.TrimPrefix(server.URL, "http")
}

func dial(t testing.TB, url string) *client {
	t.Helper()
	conn, br, _, err := ws.Dialer{}.Dial(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	if br == nil {
		br = bufio.NewReader(conn)
	}
	return &client{t: t, conn: conn, r: br}
}

// waitFor polls, because a client cannot see when the server has done its part.
func waitFor(t testing.TB, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !ok(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timeout: %s", what)
		}
	}
}

func (r *Registry) openConns() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.conns)
}

func (r *Registry) blockedConns() int64 {
	for _, m := range r.Metrics() {
		if m.Name == "liquiflow_ws_blocked_connections" {
			return m.Value
		}
	}
	return -1
}

// subscribeAll handles any message as a request for the stream.
func subscribeAll(t testing.TB, s *Stream) func(*Conn, []byte) {
	return func(c *Conn, _ []byte) {
		if err := c.Subscribe(0, s); err != nil {
			t.Error(err)
		}
		if err := c.Send(NewFrame(false, []byte("ok"))); err != nil {
			t.Error(err)
		}
	}
}

func dialAndSubscribe(t testing.TB, url string) *client {
	t.Helper()
	c := dial(t, url)
	c.send(ws.OpText, "")
	c.want(ws.OpText, "ok")
	return c
}

func TestSlowClientDoesNotDelayOthers(t *testing.T) {
	const fast = 20
	r := New(DefaultOptions())
	s := r.Stream("s", Ordered)
	url := serve(t, r, subscribeAll(t, s))
	received := make(chan int, fast)
	for range fast {
		c := dialAndSubscribe(t, url)
		go func() {
			for want := 0; ; want++ {
				m, err := c.next()
				if err != nil {
					return
				}
				n, _, _ := strings.Cut(m.body, " ")
				if n != strconv.Itoa(want) {
					t.Errorf("got message %s, want %d", n, want)
					return
				}
				received <- want
			}
		}()
	}
	dialAndSubscribe(t, url) // reads nothing more

	filler := strings.Repeat(" ", 16<<10)
	var slowest time.Duration
	round := func(n int) {
		start := time.Now()
		s.Publish(text(strconv.Itoa(n) + filler))
		for range fast {
			select {
			case got := <-received:
				if got != n {
					t.Fatalf("a client got message %d in round %d", got, n)
				}
			case <-time.After(3 * time.Second): // the blocked connection stays for 5 seconds
				t.Fatalf("round %d: a client waits, %d connections are blocked", n, r.blockedConns())
			}
		}
		slowest = max(slowest, time.Since(start))
	}
	n := 0
	for ; r.blockedConns() == 0; n++ {
		if n == 2000 {
			t.Fatal("32 MB did not fill the socket of a client that does not read")
		}
		round(n)
	}
	slowest = 0
	for range 50 {
		round(n)
		n++
	}
	if r.blockedConns() != 1 {
		t.Fatalf("%d blocked connections, so these rounds prove nothing", r.blockedConns())
	}
	t.Logf("slowest of 50 rounds with a blocked connection: %v", slowest)
	waitFor(t, "the blocked client is closed", func() bool { return r.openConns() == fast })
	if r.slowAge.Load() != 1 || r.slowQueue.Load() != 0 {
		t.Errorf("slow disconnects: %d for the age, %d for the queue", r.slowAge.Load(), r.slowQueue.Load())
	}
	round(n)
}

// request is what the clients of TestSubscribeUnderTraffic send.
type request struct {
	Subscribe, Unsubscribe []string
}

// numbered is a stream whose messages carry the numbers 1, 2, 3 and so on.
type numbered struct {
	stream      *Stream
	begun, done atomic.Int64 // the newest number that Publish was called with, and has returned from
}

// Clients subscribe and unsubscribe while three streams are busy. Nothing is
// missing after a confirmation, and nothing arrives after the confirmed end.
func TestSubscribeUnderTraffic(t *testing.T) {
	const clients, rounds = 12, 30
	r := New(DefaultOptions())
	names := []string{"a", "b", "c"}
	streams := map[string]*numbered{}
	for _, name := range names {
		streams[name] = &numbered{stream: r.Stream(name, Ordered)}
	}

	// The server confirms a request with one number for each stream. After a
	// subscription it is the newest number that may have been missed. Before the
	// end of one it is the newest number that must have been sent.
	url := serve(t, r, func(c *Conn, b []byte) {
		var req request
		if err := json.Unmarshal(b, &req); err != nil {
			t.Errorf("request %q: %v", b, err)
		}
		reply := map[string]int64{}
		for _, name := range req.Subscribe {
			if err := c.Subscribe(0, streams[name].stream); err != nil {
				t.Error(err)
			}
			reply[name] = streams[name].begun.Load()
		}
		for _, name := range req.Unsubscribe {
			reply[name] = streams[name].done.Load()
			c.Unsubscribe(streams[name].stream)
		}
		body, _ := json.Marshal(reply)
		if err := c.Send(NewFrame(false, body)); err != nil {
			t.Error(err)
		}
	})

	stop := make(chan struct{})
	var publishers, readers sync.WaitGroup
	for _, name := range names {
		publishers.Go(func() {
			for n := int64(1); ; n++ {
				select {
				case <-stop:
					return
				case <-time.After(time.Duration(rand.IntN(300)) * time.Microsecond):
				}
				streams[name].begun.Store(n)
				streams[name].stream.Publish(text(fmt.Sprintf("%s %d", name, n)))
				streams[name].done.Store(n)
			}
		})
	}
	for range clients {
		c := dial(t, url)
		readers.Go(func() {
			if err := subscribeAndCheck(c, names, rounds); err != nil {
				t.Error(err)
			}
		})
	}
	readers.Wait()
	close(stop)
	publishers.Wait()
}

func subscribeAndCheck(c *client, names []string, rounds int) error {
	newest := map[string]int64{} // of each active subscription, 0 before its first message
	missed := map[string]int64{} // from the confirmation of a subscription, until its first message

	// read handles one frame and returns the reply if it is one.
	read := func() (reply map[string]int64, err error) {
		m, err := c.next()
		if err != nil {
			return nil, err
		}
		if m.op != ws.OpText {
			return nil, fmt.Errorf("frame %v", m)
		}
		if json.Unmarshal([]byte(m.body), &reply) == nil {
			return reply, nil
		}
		name, number, _ := strings.Cut(m.body, " ")
		n, err := strconv.ParseInt(number, 10, 64)
		if err != nil {
			return nil, err
		}
		before, active := newest[name]
		limit, confirmed := missed[name]
		switch {
		case !active:
			return nil, fmt.Errorf("message %q without a subscription", m.body)
		case before != 0 && n != before+1:
			return nil, fmt.Errorf("message %q after %d", m.body, before)
		case before == 0 && confirmed && n > limit+1:
			return nil, fmt.Errorf("the first message is %q, but %d was the newest when the subscription was confirmed", m.body, limit)
		}
		newest[name] = n
		return nil, nil
	}
	ask := func(req request) (reply map[string]int64, err error) {
		body, _ := json.Marshal(req)
		c.send(ws.OpText, string(body))
		for reply == nil && err == nil {
			reply, err = read()
		}
		return reply, err
	}

	for range rounds {
		var chosen []string
		for _, i := range rand.Perm(len(names))[:1+rand.IntN(len(names))] {
			chosen = append(chosen, names[i])
			newest[names[i]] = 0
		}
		reply, err := ask(request{Subscribe: chosen})
		if err != nil {
			return err
		}
		missed = reply
		for range 1 + rand.IntN(20) {
			if _, err := read(); err != nil {
				return err
			}
		}
		reply, err = ask(request{Unsubscribe: chosen})
		if err != nil {
			return err
		}
		for _, name := range chosen {
			// The stream is busy, so a number above the confirmed one must have come.
			if sent := reply[name]; newest[name] < sent && sent > missed[name] {
				return fmt.Errorf("%s ended with %d, but %d was published before the request", name, newest[name], sent)
			}
			delete(newest, name)
			delete(missed, name)
		}
	}
	return nil
}

// Clients read at different speeds. Each one gets every message of an ordered
// stream, or a part without a gap and then the documented code or a reset.
func TestOrderedStreamIsCompleteOrClosed(t *testing.T) {
	const messages = 4000
	o := DefaultOptions()
	o.MaxQueueAge = 500 * time.Millisecond
	r := New(o)
	s := r.Stream("s", Ordered)
	url := serve(t, r, subscribeAll(t, s))
	type result struct {
		messages int
		code     ws.StatusCode
		err      error
	}
	results := make(chan result)
	pauses := []time.Duration{0, 0, 0, 60 * time.Millisecond, 150 * time.Millisecond, 400 * time.Millisecond}
	for _, pause := range pauses {
		c := dialAndSubscribe(t, url)
		if pause > 0 { // a small buffer could make a fast client slow too
			_ = c.conn.(*net.TCPConn).SetReadBuffer(8 << 10)
		}
		go func() {
			var res result
			for {
				m, err := c.next()
				if err != nil {
					res.err = err
					break
				}
				if m.op == ws.OpClose {
					res.code, _ = ws.ParseCloseFrameData([]byte(m.body))
					break
				}
				if n, _, _ := strings.Cut(m.body, " "); n != strconv.Itoa(res.messages) {
					t.Errorf("message %s after %d messages", n, res.messages)
				}
				res.messages++
				if res.messages < 10 { // then read what is left at once
					time.Sleep(pause)
				}
			}
			results <- res
		}()
	}
	filler := strings.Repeat(" ", 1000)
	for i := range messages {
		s.Publish(text(strconv.Itoa(i) + filler))
		if i%50 == 49 {
			time.Sleep(10 * time.Millisecond)
		}
	}
	r.CloseAll(1012, "end of the test")
	complete, slow := 0, 0
	for range pauses {
		switch res := <-results; {
		case res.messages == messages:
			complete++
		case res.code == 1013 || res.code == 0 && res.err != nil:
			slow++
		default:
			t.Errorf("%d of %d messages, then code %d and error %v", res.messages, messages, res.code, res.err)
		}
	}
	if n := r.slowAge.Load() + r.slowQueue.Load(); complete < 3 || slow == 0 || int(n) != slow {
		t.Errorf("%d clients got everything, %d were cut off, %d counted as slow", complete, slow, n)
	}
}

// However a connection ends, its goroutines and its socket go away.
func TestNothingIsLeftAfterClose(t *testing.T) {
	for name, end := range map[string]func(*testing.T, *Registry, []*client){
		"client sends close": func(_ *testing.T, _ *Registry, clients []*client) {
			for _, c := range clients {
				c.send(ws.OpClose, "\x03\xe8")
			}
		},
		"client disappears": func(_ *testing.T, _ *Registry, clients []*client) {
			for _, c := range clients {
				c.conn.Close()
			}
		},
		"server closes": func(_ *testing.T, r *Registry, _ []*client) {
			r.CloseAll(1012, "restart")
		},
		"protocol error": func(_ *testing.T, _ *Registry, clients []*client) {
			for _, c := range clients {
				_, _ = c.conn.Write([]byte("not a WebSocket frame"))
			}
		},
		"client stops reading": func(t *testing.T, r *Registry, _ []*client) {
			filler := make([]byte, 64<<10)
			waitFor(t, "every client is cut off", func() bool {
				r.Stream("s", Ordered).Publish(func(Variant) *Frame { return NewFrame(true, filler) })
				return r.openConns() == 0
			})
		},
		"drain": func(t *testing.T, r *Registry, _ []*client) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			r.Drain(ctx, func(*Conn, time.Duration) *Frame { return NewFrame(false, []byte("bye")) }, 200*time.Millisecond)
			if ctx.Err() != nil || r.openConns() != 0 {
				t.Errorf("Drain left %d connections", r.openConns())
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			const conns = 25
			o := DefaultOptions()
			o.MaxQueueAge = 200 * time.Millisecond
			r := New(o)
			s := r.Stream("s", Ordered)
			url := serve(t, r, nil)
			before := runtime.NumGoroutine()
			var clients []*client
			for range conns {
				clients = append(clients, dial(t, url))
			}
			waitFor(t, "connections", func() bool { return r.openConns() == conns })
			r.mu.Lock()
			for c := range r.conns {
				subscribe(t, c, s)
			}
			r.mu.Unlock()

			end(t, r, clients)
			waitFor(t, "connections are gone", func() bool { return r.openConns() == 0 })
			waitFor(t, "goroutines are gone", func() bool { return runtime.NumGoroutine() <= before })
			if n := r.subscriptions.Load(); n != 0 {
				t.Errorf("%d subscriptions left", n)
			}
			for i, c := range clients {
				_ = c.conn.SetReadDeadline(time.Now().Add(5 * time.Second))
				if _, err := io.Copy(io.Discard, c.conn); errors.Is(err, os.ErrDeadlineExceeded) {
					t.Errorf("socket %d is still open", i)
				}
			}
		})
	}
}

// Without a notice, the close frame is all that a client gets from Drain.
func TestDrainWithoutNotice(t *testing.T) {
	const conns = 5
	r := New(DefaultOptions())
	url := serve(t, r, nil)
	before := runtime.NumGoroutine()
	var clients sync.WaitGroup
	for range conns {
		c := dial(t, url)
		clients.Go(func() {
			if frames := c.wantClose(ws.StatusGoingAway, "server shutdown"); len(frames) != 0 {
				t.Errorf("got %v before the close frame", frames)
			}
		})
	}
	waitFor(t, "connections", func() bool { return r.openConns() == conns })
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	r.Drain(ctx, nil, 0)
	if ctx.Err() != nil || r.openConns() != 0 {
		t.Errorf("Drain left %d connections", r.openConns())
	}
	clients.Wait()
	waitFor(t, "goroutines are gone", func() bool { return runtime.NumGoroutine() <= before })
}

// A client may send its first message together with the handshake. The server
// must not lose it, and must not agree to compression.
func TestHandshake(t *testing.T) {
	r := New(DefaultOptions())
	got := make(chan string, 1)
	url := serve(t, r, func(_ *Conn, b []byte) { got <- string(b) })
	conn, err := net.Dial("tcp", strings.TrimPrefix(url, "ws://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	early := ws.MustCompileFrame(ws.MaskFrame(ws.NewTextFrame([]byte("early"))))
	// The key and its answer are the example of RFC 6455, section 1.3.
	_, err = conn.Write(append([]byte("GET /ws HTTP/1.1\r\nHost: test\r\nConnection: keep-alive, Upgrade\r\nUpgrade: websocket\r\n"+
		"Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"+
		"Sec-WebSocket-Extensions: permessage-deflate; client_max_window_bits\r\n\r\n"), early...))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols || resp.Header.Get("Sec-WebSocket-Accept") != "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=" {
		t.Errorf("answer %s %v", resp.Status, resp.Header)
	}
	if e := resp.Header.Get("Sec-WebSocket-Extensions"); e != "" {
		t.Errorf("the server agreed to %q", e)
	}
	select {
	case b := <-got:
		if b != "early" {
			t.Errorf("got %q", b)
		}
	case <-time.After(10 * time.Second):
		t.Error("the message that came with the handshake is lost")
	}
}

// Another WebSocket library accepts the frames, the pings and the close frame.
func TestOtherClientLibrary(t *testing.T) {
	o := DefaultOptions()
	o.PingInterval = 20 * time.Millisecond
	o.PongTimeout = 5 * time.Second
	r := New(o)
	url := serve(t, r, func(c *Conn, b []byte) { _ = c.Send(NewFrame(len(b) > 200, b)) })
	conn, _, err := websocket.Dial(t.Context(), url, &websocket.DialOptions{CompressionMode: websocket.CompressionContextTakeover})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	conn.SetReadLimit(1 << 20)
	for _, size := range []int{0, 1, 125, 126, 65535, 65536} {
		body := strings.Repeat("x", size)
		if err := conn.Write(t.Context(), websocket.MessageText, []byte(body)); err != nil {
			t.Fatal(err)
		}
		typ, got, err := conn.Read(t.Context())
		if err != nil || string(got) != body || (typ == websocket.MessageBinary) != (size > 200) {
			t.Fatalf("%d bytes came back as %d bytes of type %v, %v", size, len(got), typ, err)
		}
	}
	reading := conn.CloseRead(context.Background()) // answers pings
	if err := conn.Ping(t.Context()); err != nil {
		t.Errorf("ping: %v", err)
	}
	waitFor(t, "answers to the server's pings", func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		for c := range r.conns {
			c.mu.Lock()
			defer c.mu.Unlock()
			return c.pingNum > 5 && len(c.pings) < 3
		}
		return false
	})
	r.CloseAll(1012, "restart")
	select {
	case <-reading.Done():
	case <-time.After(10 * time.Second):
		t.Error("the client did not notice the close frame")
	}
	waitFor(t, "connection is gone", func() bool { return r.openConns() == 0 })
}

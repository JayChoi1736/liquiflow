package fanout

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/netip"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gobwas/ws"
)

// The tests in this file and in conn_test.go run on a fake clock. net.Pipe has
// no buffer, so a client that does not read blocks the next write at once.

// client is the other end of a connection.
type client struct {
	t    testing.TB
	conn net.Conn
	r    *bufio.Reader
}

type message struct {
	op   ws.OpCode
	body string
	at   time.Duration
}

func (m message) String() string { return fmt.Sprintf("%#x %q at %v", m.op, m.body, m.at) }

// open starts a connection of r without a handshake.
func open(t testing.TB, r *Registry, o ConnOptions) (*Conn, *client) {
	t.Helper()
	if refused := r.admit(netip.Addr{}); refused != nil {
		t.Fatal(refused)
	}
	return startAdmitted(t, r, o)
}

func startAdmitted(t testing.TB, r *Registry, o ConnOptions) (*Conn, *client) {
	server, conn := net.Pipe()
	return r.start(server, server, o), &client{t: t, conn: conn, r: bufio.NewReader(conn)}
}

// next returns the next frame, or an error if the connection was closed.
func (c *client) next() (message, error) {
	h, err := ws.ReadHeader(c.r)
	if err != nil {
		return message{}, err
	}
	if h.Masked || !h.Fin || h.Rsv != 0 {
		c.t.Errorf("server sent the header %+v", h)
	}
	body := make([]byte, h.Length)
	if _, err := io.ReadFull(c.r, body); err != nil {
		return message{}, err
	}
	return message{h.OpCode, string(body), now()}, nil
}

func (c *client) want(op ws.OpCode, body string) message {
	c.t.Helper()
	m, err := c.next()
	if err != nil || m.op != op || m.body != body {
		c.t.Fatalf("got %v, %v; want %#x %q", m, err, op, body)
	}
	return m
}

// wantClose reads until the close frame and answers it.
func (c *client) wantClose(code ws.StatusCode, reason string) (before []message) {
	c.t.Helper()
	for {
		m, err := c.next()
		if err != nil {
			c.t.Fatalf("got %v after %d frames, want close code %d", err, len(before), code)
		}
		if m.op != ws.OpClose {
			before = append(before, m)
			continue
		}
		if got, why := ws.ParseCloseFrameData([]byte(m.body)); got != code || why != reason {
			c.t.Fatalf("closed with %d %q, want %d %q", got, why, code, reason)
		}
		c.send(ws.OpClose, m.body[:2])
		if _, err := c.next(); err == nil {
			c.t.Fatal("got a frame after the close frame")
		}
		return before
	}
}

func (c *client) send(op ws.OpCode, body string) {
	c.t.Helper()
	c.sendFrame(ws.NewFrame(op, true, []byte(body)))
}

func (c *client) sendFrame(f ws.Frame) {
	c.t.Helper()
	if _, err := c.conn.Write(ws.MustCompileFrame(ws.MaskFrame(f))); err != nil {
		c.t.Errorf("client write: %v", err)
	}
}

// answerPings reads until the connection is closed and answers each ping. It
// returns the data frames.
func (c *client) answerPings() (data []message) {
	for {
		m, err := c.next()
		if err != nil {
			return data
		}
		switch m.op {
		case ws.OpPing:
			c.send(ws.OpPong, m.body)
		case ws.OpClose:
			c.send(ws.OpClose, m.body[:2])
		default:
			data = append(data, m)
		}
	}
}

func text(s string) func(Variant) *Frame {
	return func(Variant) *Frame { return NewFrame(false, []byte(s)) }
}

func number(n int) func(Variant) *Frame { return text(strconv.Itoa(n)) }

func subscribe(t testing.TB, c *Conn, streams ...*Stream) {
	t.Helper()
	if err := c.Subscribe(0, streams...); err != nil {
		t.Fatal(err)
	}
}

// inBubble runs f on a fake clock and fails if a connection or a goroutine is
// left at the end. f has to close every connection.
func inBubble(t *testing.T, o Options, f func(*testing.T, *Registry)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		r := New(o)
		f(t, r)
		synctest.Wait()
		r.mu.Lock()
		defer r.mu.Unlock()
		if len(r.conns) != 0 || r.admitted != 0 {
			t.Errorf("%d connections left, %d admitted", len(r.conns), r.admitted)
		}
		if n, s := r.subscriptions.Load(), r.activeStreams.Load(); n != 0 || s != 0 {
			t.Errorf("%d subscriptions left on %d streams", n, s)
		}
		if n := r.opts.RequestMemory.Used(); n != 0 {
			t.Errorf("%d bytes of the request memory left", n)
		}
	})
}

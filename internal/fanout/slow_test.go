package fanout

import (
	"bufio"
	"errors"
	"io"
	"net"
	"net/netip"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gobwas/ws"

	"github.com/JayChoi1736/liquiflow/internal/budget"
)

// The tests in this file are about clients that do not read, and about what
// is left of them.

// While one client blocks its connection, the others get each message without
// any delay, and the publisher does not wait either.
func TestBlockedClientDelaysNobody(t *testing.T) {
	for _, mode := range []Mode{Ordered, Latest} {
		inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
			s := r.Stream("s", mode)
			blocked, _ := open(t, r, ConnOptions{})
			reading, peer := open(t, r, ConnOptions{})
			subscribe(t, blocked, s) // first, so Publish comes to it first
			subscribe(t, reading, s)
			for i := range 40 { // 4 seconds
				start := now()
				s.Publish(number(i))
				if d := now() - start; d != 0 {
					t.Fatalf("Publish took %v", d)
				}
				if m := peer.want(ws.OpText, strconv.Itoa(i)); m.at != start {
					t.Fatalf("message %d arrived after %v", i, m.at-start)
				}
				time.Sleep(100 * time.Millisecond)
			}
			if !blocked.blocked(now()) {
				t.Error("the other client was not blocked, so this proves nothing")
			}
			reading.Close(ws.StatusGoingAway, "")
			peer.wantClose(ws.StatusGoingAway, "")
			time.Sleep(3 * time.Second) // the age limit ends the blocked connection
		})
	}
}

// 64 queued messages are a full write, so they do not wait for the end of the
// flush interval. Otherwise a client that keeps up could get a full queue.
func TestFullBatchDoesNotWait(t *testing.T) {
	inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
		c, peer := open(t, r, ConnOptions{})
		s := r.Stream("s", Ordered)
		subscribe(t, c, s)
		s.Publish(text("starts the flush interval"))
		peer.want(ws.OpText, "starts the flush interval")
		synctest.Wait()
		start := now()
		for i := range maxBatch {
			s.Publish(number(i))
			if i == 0 {
				synctest.Wait() // the writer waits for the flush interval now
			}
		}
		for i := range maxBatch {
			if m := peer.want(ws.OpText, strconv.Itoa(i)); m.at != start {
				t.Fatalf("message %d waited %v", i, m.at-start)
			}
		}
		c.Close(ws.StatusGoingAway, "")
		peer.wantClose(ws.StatusGoingAway, "")
	})
}

// A newer value moves the age limit if it replaces the oldest one.
func TestReplacedFrameHasNoAge(t *testing.T) {
	for _, change := range []string{"replace", "unsubscribe"} {
		inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
			c, peer := open(t, r, ConnOptions{})
			ordered := r.Stream("ordered", Ordered)
			subscribe(t, c, ordered)
			ordered.Publish(text("in the socket"))
			synctest.Wait()
			var latest []*Stream
			for i := range maxBatch + 1 {
				latest = append(latest, r.Stream(strconv.Itoa(i), Latest))
			}
			subscribe(t, c, latest...)
			for i, s := range latest {
				s.Publish(number(i))
			}
			time.Sleep(4 * time.Second)
			for i, s := range latest[:maxBatch] {
				s.Publish(number(i))
			}
			peer.want(ws.OpText, "in the socket")
			time.Sleep(500 * time.Millisecond)
			// The next write is blocked, and the only old frame is behind it.
			if change == "replace" {
				latest[maxBatch].Publish(number(maxBatch))
			} else {
				c.Unsubscribe(latest[maxBatch])
			}
			time.Sleep(4*time.Second + 499*time.Millisecond)
			synctest.Wait()
			if c.ending() {
				t.Errorf("%s: closed because of a frame that the connection does not hold any more", change)
			}
			time.Sleep(time.Millisecond) // the other frames are 5 seconds old
			synctest.Wait()
			if !c.ending() {
				t.Errorf("%s: a frame is held longer than 5 seconds", change)
			}
			peer.wantClose(1013, "slow consumer")
		})
	}
}

// After Close, a message can be from a state that the close code denies.
func TestPublishAfterClose(t *testing.T) {
	inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
		c, peer := open(t, r, ConnOptions{})
		s := r.Stream("s", Latest)
		subscribe(t, c, s)
		s.Publish(text("in the socket"))
		synctest.Wait()
		s.Publish(text("old state"))
		time.Sleep(100 * time.Millisecond) // the write is blocked
		r.CloseAll(1012, "restart")
		s.Publish(text("new state"))
		got := peer.wantClose(1012, "restart")
		if len(got) != 2 || got[1].body != "old state" {
			t.Errorf("got %v", got)
		}
	})
}

// Connections that end in the middle of a shared frame share the rest of it.
func TestCutFrameIsShared(t *testing.T) {
	const receivers, size = 40, 1 << 20
	inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
		s := r.Stream("s", Ordered)
		peers := make([]*client, receivers)
		for i := range peers {
			var c *Conn
			c, peers[i] = open(t, r, ConnOptions{})
			subscribe(t, c, s)
		}
		payload := make([]byte, size)
		s.Publish(func(Variant) *Frame { return NewFrame(false, payload) })
		for _, peer := range peers {
			if _, err := io.ReadFull(peer.conn, make([]byte, 1)); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(5*time.Second - time.Millisecond)
		synctest.Wait()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		time.Sleep(time.Millisecond) // the age limit
		synctest.Wait()
		runtime.ReadMemStats(&after)
		if r.slowAge.Load() != receivers {
			t.Errorf("%d connections ended", r.slowAge.Load())
		}
		if n := after.TotalAlloc - before.TotalAlloc; n > size {
			t.Errorf("%d bytes allocated to end %d connections that share a frame of %d bytes", n, receivers, size)
		}
		time.Sleep(2 * time.Second)
		runtime.KeepAlive(peers)
	})
}

// A reply that was cut off needs its memory until the connection is closed.
func TestCutReplyKeepsItsMemory(t *testing.T) {
	o := DefaultOptions()
	o.RequestMemory = budget.New(1000)
	inBubble(t, o, func(t *testing.T, r *Registry) {
		c, peer := open(t, r, ConnOptions{})
		if err := c.Send(NewFrame(false, make([]byte, 500))); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(peer.conn, make([]byte, 1)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5500 * time.Millisecond)
		synctest.Wait()
		if n := o.RequestMemory.Used(); !c.ending() || n != 504 {
			t.Errorf("%d bytes in use half a second after the end, want 504", n)
		}
		time.Sleep(time.Second) // inBubble checks that nothing is in use now
	})
}

// lingerConn records whether the gateway resets the socket.
type lingerConn struct {
	net.Conn
	reset bool
}

func (l *lingerConn) SetLinger(sec int) error { l.reset = sec == 0; return nil }

// The kernel must not keep data for a client that did not take it.
func TestResetUnlessFinished(t *testing.T) {
	for name, tc := range map[string]struct {
		client func(*Conn, *client)
		reset  bool
	}{
		"both sides close": {func(c *Conn, peer *client) {
			c.Close(ws.StatusGoingAway, "")
			peer.wantClose(ws.StatusGoingAway, "")
		}, false},
		"client closes": {func(_ *Conn, peer *client) {
			go peer.send(ws.OpClose, "\x03\xe8")
			for err := error(nil); err == nil; {
				_, err = peer.next()
			}
		}, false},
		"client closes and does not read": {func(_ *Conn, peer *client) {
			peer.send(ws.OpClose, "\x03\xe8")
		}, true},
		"client never reads": {func(*Conn, *client) {}, true},
		"client does not answer the close frame": {func(c *Conn, peer *client) {
			c.Close(ws.StatusGoingAway, "")
			for m := (message{}); m.op != ws.OpClose; {
				m, _ = peer.next()
			}
		}, true},
	} {
		t.Run(name, func(t *testing.T) {
			inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
				if refused := r.admit(netip.Addr{}); refused != nil {
					t.Fatal(refused)
				}
				server, conn := net.Pipe()
				sock := &lingerConn{Conn: server}
				c := r.start(sock, sock, ConnOptions{})
				s := r.Stream("s", Ordered)
				subscribe(t, c, s)
				s.Publish(text("x"))
				synctest.Wait()
				tc.client(c, &client{t: t, conn: conn, r: bufio.NewReader(conn)})
				time.Sleep(7 * time.Second)
				synctest.Wait()
				if sock.reset != tc.reset {
					t.Errorf("reset: %v, want %v", sock.reset, tc.reset)
				}
			})
		})
	}
}

// The same on a real socket, with the buffers of the kernel in between.
func TestSlowClientOnRealSocket(t *testing.T) {
	filler := strings.Repeat(" ", 1000)
	overflow := func(t *testing.T) (*Registry, *client) {
		r := New(DefaultOptions())
		s := r.Stream("s", Ordered)
		c := dialAndSubscribe(t, serve(t, r, subscribeAll(t, s)))
		for i := 0; r.slowQueue.Load() == 0; i++ {
			if i == 50_000 {
				t.Fatal("50 MB did not fill the queue of a client that does not read")
			}
			s.Publish(text(strconv.Itoa(i) + filler))
		}
		return r, c
	}
	t.Run("reads again", func(t *testing.T) {
		_, c := overflow(t)
		for i := 0; ; i++ {
			m, err := c.next()
			if err != nil {
				t.Fatalf("%d messages, then %v instead of the code", i, err)
			}
			if m.op == ws.OpClose {
				if code, reason := ws.ParseCloseFrameData([]byte(m.body)); code != 1013 || reason != "slow consumer" || i == 0 {
					t.Errorf("%d messages, then %d %q", i, code, reason)
				}
				return
			}
			if n, _, _ := strings.Cut(m.body, " "); n != strconv.Itoa(i) {
				t.Fatalf("message %s after %d messages", n, i)
			}
		}
	})
	t.Run("never reads", func(t *testing.T) {
		r, c := overflow(t)
		waitFor(t, "the gateway gives up", func() bool { return r.openConns() == 0 })
		_ = c.conn.SetReadDeadline(time.Now().Add(10 * time.Second))
		if _, err := io.Copy(io.Discard, c.conn); !errors.Is(err, syscall.ECONNRESET) {
			t.Errorf("the client's socket ended with %v, want a reset", err)
		}
	})
}

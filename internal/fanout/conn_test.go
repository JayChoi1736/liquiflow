package fanout

import (
	"bufio"
	"bytes"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gobwas/ws"

	"github.com/JayChoi1736/liquiflow/internal/budget"
)

func TestWritesAreBatched(t *testing.T) {
	inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
		c, peer := open(t, r, ConnOptions{})
		s := r.Stream("s", Ordered)
		subscribe(t, c, s)
		start := now()
		go func() {
			for i := range 6 {
				s.Publish(number(i))
				time.Sleep(7 * time.Millisecond) // the last one is published after 35 ms
			}
		}()
		// The first message goes out at once, the others wait for the end of a
		// flush interval and share a write.
		for i, want := range []time.Duration{0, 20, 20, 40, 40, 40} {
			if m := peer.want(ws.OpText, strconv.Itoa(i)); m.at-start != want*time.Millisecond {
				t.Errorf("message %d arrived after %v, want %d ms", i, m.at-start, want)
			}
		}
		// After a pause the next message goes out at once again.
		time.Sleep(time.Second)
		start = now()
		s.Publish(text("later"))
		if m := peer.want(ws.OpText, "later"); m.at != start {
			t.Errorf("message after a pause waited %v", m.at-start)
		}
		c.Close(ws.StatusGoingAway, "bye")
		peer.wantClose(ws.StatusGoingAway, "bye")
	})
}

func TestBacklogDoesNotWaitForTheFlushInterval(t *testing.T) {
	inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
		c, peer := open(t, r, ConnOptions{})
		s := r.Stream("s", Ordered)
		subscribe(t, c, s)
		synctest.Wait()
		start := now()
		for i := range 1000 {
			s.Publish(number(i))
		}
		var last message
		for i := range 1000 {
			last = peer.want(ws.OpText, strconv.Itoa(i))
		}
		// 1,000 frames are 16 writes. With a pause after each they would take 300 ms.
		if d := last.at - start; d > 40*time.Millisecond {
			t.Errorf("1,000 queued messages took %v", d)
		}
		c.Close(ws.StatusGoingAway, "")
		peer.wantClose(ws.StatusGoingAway, "")
	})
}

func TestLatestKeepsUp(t *testing.T) {
	inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
		c, peer := open(t, r, ConnOptions{})
		s := r.Stream("s", Latest)
		subscribe(t, c, s)
		go func() {
			for i := range 100 {
				s.Publish(number(i))
				time.Sleep(3 * time.Millisecond)
			}
			c.Close(ws.StatusGoingAway, "")
		}()
		got := peer.wantClose(ws.StatusGoingAway, "")
		if len(got) != 100 || r.replaced.Load() != 0 {
			t.Errorf("a client that keeps up got %d of 100 messages, %d were replaced", len(got), r.replaced.Load())
		}
	})
}

// A client that takes one write per second stays connected. It gets only new
// values, each newer than the one before, and at the end the newest one.
func TestLatestSlowClient(t *testing.T) {
	inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
		c, peer := open(t, r, ConnOptions{})
		streams := []*Stream{r.Stream("a", Latest), r.Stream("b", Latest)}
		subscribe(t, c, streams...)
		const last = 6000
		go func() {
			for i := range last + 1 {
				for j, s := range streams {
					s.Publish(text(strconv.Itoa(j) + ":" + strconv.Itoa(i)))
				}
				time.Sleep(5 * time.Millisecond) // 30 seconds in all
			}
		}()
		newest := map[string]int{"0": -1, "1": -1}
		var frames int
		for newest["0"] < last || newest["1"] < last {
			m, err := peer.next()
			if err != nil {
				t.Fatalf("after %d frames: %v", frames, err)
			}
			if m.op != ws.OpText {
				continue
			}
			frames++
			stream, value, _ := strings.Cut(m.body, ":")
			n, _ := strconv.Atoi(value)
			if n <= newest[stream] {
				t.Fatalf("stream %s: %d after %d", stream, n, newest[stream])
			}
			newest[stream] = n
			time.Sleep(time.Second)
		}
		if frames > 100 {
			t.Errorf("%d frames for a client that reads one per second", frames)
		}
		if sent := int64(frames) + r.replaced.Load(); sent != 2*(last+1) {
			t.Errorf("%d frames and %d replaced ones, want %d together", frames, r.replaced.Load(), 2*(last+1))
		}
		c.Close(ws.StatusGoingAway, "")
		peer.wantClose(ws.StatusGoingAway, "")
	})
}

func TestQueueOverflowClosesWithCode(t *testing.T) {
	for _, mode := range []Mode{Ordered, Latest} {
		inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
			c, peer := open(t, r, ConnOptions{})
			// Latest frames of different streams cannot replace each other.
			var streams []*Stream
			for i := range 1024 {
				streams = append(streams, r.Stream(strconv.Itoa(i), mode))
			}
			subscribe(t, c, streams...)
			for i := range maxQueue {
				streams[i].Publish(number(i))
				if i == 0 {
					synctest.Wait() // the first frame is in the socket write now
				}
			}
			if c.ending() {
				t.Fatal("closed by a queue that is only full")
			}
			if err := c.Send(NewFrame(false, []byte("one too many"))); err != ErrClosed {
				t.Fatalf("Send to a full queue: %v", err)
			}
			// The client gets an unbroken beginning and then the reason.
			for i, m := range peer.wantClose(1013, "slow consumer") {
				if m.body != strconv.Itoa(i) {
					t.Fatalf("frame %d is %v", i, m)
				}
			}
			if r.slowQueue.Load() != 1 || r.slowAge.Load() != 0 {
				t.Errorf("slow disconnects: %d for the queue, %d for the age", r.slowQueue.Load(), r.slowAge.Load())
			}
		})
	}
}

// The full queue of a Latest stream has room for its own next value.
func TestLatestDoesNotOverflow(t *testing.T) {
	inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
		c, peer := open(t, r, ConnOptions{})
		s := r.Stream("s", Latest)
		subscribe(t, c, s)
		for i := range 3 * maxQueue { // at one moment, so no write counts as blocked
			s.Publish(number(i))
		}
		c.Close(ws.StatusGoingAway, "")
		got := peer.wantClose(ws.StatusGoingAway, "")
		if last := got[len(got)-1].body; last != strconv.Itoa(3*maxQueue-1) {
			t.Errorf("last value %s", last)
		}
		if !slices.IsSortedFunc(got, func(a, b message) int {
			x, _ := strconv.Atoi(a.body)
			y, _ := strconv.Atoi(b.body)
			return x - y
		}) {
			t.Error("an older value came after a newer one")
		}
	})
}

func TestAgeLimit(t *testing.T) {
	t.Run("client reads again", func(t *testing.T) {
		inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
			c, peer := open(t, r, ConnOptions{})
			s := r.Stream("s", Ordered)
			subscribe(t, c, s)
			start := now()
			s.Publish(text("a long message"))
			synctest.Wait()
			s.Publish(text("second"))
			// The client takes one byte of the first frame and then nothing.
			taken := make([]byte, 1)
			if _, err := io.ReadFull(peer.conn, taken); err != nil {
				t.Fatal(err)
			}
			peer.r = bufio.NewReader(io.MultiReader(bytes.NewReader(taken), peer.conn))
			time.Sleep(5*time.Second - time.Nanosecond)
			synctest.Wait()
			if c.ending() {
				t.Fatal("closed too early")
			}
			time.Sleep(time.Nanosecond)
			synctest.Wait()
			if !c.ending() || now()-start != 5*time.Second {
				t.Fatalf("still open after %v", now()-start)
			}
			// The frame that was cut off is completed, so the close frame can be parsed.
			got := peer.wantClose(1013, "slow consumer")
			if len(got) != 1 || got[0].body != "a long message" {
				t.Errorf("got %v before the close frame", got)
			}
			if r.slowAge.Load() != 1 || r.slowQueue.Load() != 0 {
				t.Errorf("slow disconnects: %d for the age, %d for the queue", r.slowAge.Load(), r.slowQueue.Load())
			}
		})
	})
	t.Run("client never reads", func(t *testing.T) {
		inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
			c, _ := open(t, r, ConnOptions{})
			s := r.Stream("s", Ordered)
			subscribe(t, c, s)
			s.Publish(text("x"))
			time.Sleep(6 * time.Second)
			// inBubble finds the connection if it is still there.
		})
	})
	t.Run("the frames of the next write", func(t *testing.T) {
		inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
			c, peer := open(t, r, ConnOptions{})
			s := r.Stream("s", Ordered)
			subscribe(t, c, s)
			start := now()
			for i := range 100 { // two writes
				s.Publish(number(i))
			}
			time.Sleep(4 * time.Second)
			for i := range 64 {
				peer.want(ws.OpText, strconv.Itoa(i))
			}
			time.Sleep(time.Second)
			synctest.Wait()
			if !c.ending() || now()-start != 5*time.Second {
				t.Error("frames of the second write are held longer than 5 seconds")
			}
			peer.wantClose(1013, "slow consumer")
		})
	})
	t.Run("a frame behind newer ones", func(t *testing.T) {
		inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
			c, peer := open(t, r, ConnOptions{})
			ordered := r.Stream("ordered", Ordered)
			subscribe(t, c, ordered)
			ordered.Publish(text("in the socket"))
			synctest.Wait()
			var latest []*Stream
			for i := range maxBatch {
				latest = append(latest, r.Stream(strconv.Itoa(i), Latest))
			}
			subscribe(t, c, latest...)
			start := now()
			publish := func() {
				for i, s := range latest {
					s.Publish(number(i))
				}
			}
			publish()
			ordered.Publish(text("old"))
			time.Sleep(4 * time.Second)
			publish() // makes the whole next write newer than the frame behind it
			peer.want(ws.OpText, "in the socket")
			time.Sleep(time.Second)
			synctest.Wait()
			if !c.ending() || now()-start != 5*time.Second {
				t.Error("a frame is held longer than 5 seconds")
			}
			peer.wantClose(1013, "slow consumer")
		})
	})
}

func TestPing(t *testing.T) {
	t.Run("answered", func(t *testing.T) {
		o := DefaultOptions()
		o.MaxLifetime = time.Hour
		inBubble(t, o, func(t *testing.T, r *Registry) {
			_, peer := open(t, r, ConnOptions{MaxMessages: 5})
			start := now()
			var pings []time.Duration
			for {
				m, err := peer.next()
				if err != nil {
					t.Fatal(err)
				}
				if m.op == ws.OpClose {
					if code, reason := ws.ParseCloseFrameData([]byte(m.body)); code != ws.StatusGoingAway || reason != "connection lifetime reached" || m.at-start != time.Hour {
						t.Errorf("closed after %v with %d %q", m.at-start, code, reason)
					}
					peer.send(ws.OpClose, m.body[:2])
					break
				}
				pings = append(pings, m.at-start)
				peer.send(ws.OpPong, m.body)
			}
			if len(pings) != 179 || pings[0] != 20*time.Second || pings[178] != 179*20*time.Second {
				t.Errorf("%d pings, from %v to %v", len(pings), pings[0], pings[len(pings)-1])
			}
		})
	})
	// Only the answer to a sent ping keeps the connection.
	for name, answer := range map[string]func(string) string{
		"silent client":  nil,
		"empty pong":     func(string) string { return "" },
		"other payload":  func(string) string { return "12345678" },
		"future payload": func(p string) string { return p[:7] + string(p[7]+1) },
	} {
		t.Run(name, func(t *testing.T) {
			inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
				c, peer := open(t, r, ConnOptions{})
				start := now()
				var closed message
				for closed.op != ws.OpClose {
					m, err := peer.next()
					if err != nil {
						t.Fatal(err)
					}
					if m.op == ws.OpPing && answer != nil {
						peer.send(ws.OpPong, answer(m.body))
					}
					closed = m
				}
				code, reason := ws.ParseCloseFrameData([]byte(closed.body))
				if code != ws.StatusPolicyViolation || reason != "no pong" || closed.at-start != 80*time.Second {
					t.Errorf("closed after %v with %d %q, want 1008 a minute after the first ping", closed.at-start, code, reason)
				}
				_ = c
				peer.conn.Close()
			})
		})
	}
	t.Run("one pong answers the pings before it", func(t *testing.T) {
		inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
			c, peer := open(t, r, ConnOptions{})
			for range 2 {
				if m, err := peer.next(); err != nil || m.op != ws.OpPing {
					t.Fatal(m, err)
				}
			}
			m, err := peer.next()
			if err != nil {
				t.Fatal(err)
			}
			peer.send(ws.OpPong, m.body) // to the third, after 60 seconds
			for range 2 {
				if m, err := peer.next(); err != nil || m.op != ws.OpPing {
					t.Fatal(m, err)
				}
			}
			c.Close(ws.StatusGoingAway, "")
			peer.wantClose(ws.StatusGoingAway, "")
		})
	})
}

// Data flows while the server waits for a pong, and a pong is handled while
// data flows.
func TestPingDoesNotDelayData(t *testing.T) {
	inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
		c, peer := open(t, r, ConnOptions{})
		s := r.Stream("s", Ordered)
		subscribe(t, c, s)
		published := make([]time.Duration, 0, 1000)
		go func() {
			for i := range 1000 { // 70 seconds, so three pings
				published = append(published, now())
				s.Publish(number(i))
				time.Sleep(70 * time.Millisecond)
			}
			c.Close(ws.StatusGoingAway, "")
		}()
		var got []message
		pings := 0
		for {
			m, err := peer.next()
			if err != nil {
				t.Fatal(err)
			}
			if m.op == ws.OpClose {
				peer.send(ws.OpClose, m.body[:2])
				break
			}
			if m.op == ws.OpPing {
				pings++ // no answer, and the limit of 80 seconds is not reached
				continue
			}
			got = append(got, m)
		}
		if len(got) != 1000 || pings != 3 {
			t.Fatalf("%d messages and %d pings", len(got), pings)
		}
		for i, m := range got {
			// A message can only wait for the flush interval after a ping.
			if d := m.at - published[i]; d > 20*time.Millisecond {
				t.Errorf("message %d waited %v", i, d)
			}
		}
	})
}

func TestPongIsSentWithData(t *testing.T) {
	inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
		c, peer := open(t, r, ConnOptions{})
		peer.send(ws.OpPing, "hello")
		peer.want(ws.OpPong, "hello")
		c.Close(ws.StatusGoingAway, "")
		peer.wantClose(ws.StatusGoingAway, "")
	})
}

func TestClientLimits(t *testing.T) {
	long := strings.Repeat("x", maxMessage)
	masked := func(op ws.OpCode, fin bool, body string) ws.Frame {
		return ws.MaskFrame(ws.NewFrame(op, fin, []byte(body)))
	}
	unmasked := ws.NewTextFrame([]byte("x"))
	reserved := masked(ws.OpText, true, "x")
	reserved.Header.Rsv = ws.Rsv(true, false, false)
	huge := ws.NewFrame(ws.OpContinuation, true, nil)
	huge.Header.Length = 1<<63 - 1

	for name, tc := range map[string]struct {
		frames []ws.Frame
		want   []string
		code   ws.StatusCode
		reason string
	}{
		"longest message":         {[]ws.Frame{masked(ws.OpText, true, long)}, []string{long}, 0, ""},
		"message too long":        {[]ws.Frame{masked(ws.OpText, true, long+"x")}, nil, 1009, "message is longer than 64 KiB"},
		"fragments":               {[]ws.Frame{masked(ws.OpText, false, "a"), masked(ws.OpPing, true, ""), masked(ws.OpContinuation, true, "b")}, []string{"ab"}, 0, ""},
		"long fragments":          {[]ws.Frame{masked(ws.OpText, false, long[1:]), masked(ws.OpContinuation, true, "x")}, []string{long}, 0, ""},
		"fragments too long":      {[]ws.Frame{masked(ws.OpText, false, long), masked(ws.OpContinuation, true, "x")}, nil, 1009, "message is longer than 64 KiB"},
		"largest length":          {[]ws.Frame{masked(ws.OpText, false, "x"), huge}, nil, 1009, "message is longer than 64 KiB"},
		"binary":                  {[]ws.Frame{masked(ws.OpBinary, true, "x")}, nil, 1003, "only text messages are accepted"},
		"not UTF-8":               {[]ws.Frame{masked(ws.OpText, true, "\xff")}, nil, 1007, "text is not valid UTF-8"},
		"no mask":                 {[]ws.Frame{unmasked}, nil, 1002, "frames from client to server must be masked"},
		"reserved bit":            {[]ws.Frame{reserved}, nil, 1002, "non-zero rsv bits with no extension negotiated"},
		"unexpected continuation": {[]ws.Frame{masked(ws.OpContinuation, true, "x")}, nil, 1002, "unexpected continuation data frame"},
		"empty last fragment":     {[]ws.Frame{masked(ws.OpText, false, "a"), masked(ws.OpContinuation, true, "")}, []string{"a"}, 0, ""},
	} {
		t.Run(name, func(t *testing.T) {
			o := DefaultOptions()
			o.RequestMemory = budget.New(1 << 20)
			inBubble(t, o, func(t *testing.T, r *Registry) {
				var got []string
				c, peer := open(t, r, ConnOptions{OnText: func(_ *Conn, b []byte) { got = append(got, string(b)) }})
				go func() {
					for _, f := range tc.frames {
						if f.Header.Length == 1<<63-1 {
							f.Header.Masked = true
							_ = ws.WriteHeader(peer.conn, f.Header)
							continue
						}
						_, _ = peer.conn.Write(ws.MustCompileFrame(f))
					}
					time.Sleep(time.Millisecond) // the reader handles the frames
					c.Close(ws.StatusGoingAway, "")
				}()
				if tc.code == 0 {
					tc.code = ws.StatusGoingAway
				}
				peer.wantClose(tc.code, tc.reason)
				time.Sleep(time.Second) // for the client goroutine
				if !slices.Equal(got, tc.want) {
					t.Errorf("OnText got %d messages, want %d", len(got), len(tc.want))
				}
			})
		})
	}
}

// The highest bit of a 64-bit length must be 0.
func TestInvalidLength(t *testing.T) {
	inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
		_, peer := open(t, r, ConnOptions{})
		go func() { _, _ = peer.conn.Write([]byte{0x81, 0xff, 0x80, 0, 0, 0, 0, 0, 0, 0, 1, 2, 3, 4}) }()
		peer.wantClose(ws.StatusProtocolError, ws.ErrHeaderLengthMSB.Error())
	})
}

func TestMessageRate(t *testing.T) {
	kinds := []ws.OpCode{ws.OpText, ws.OpPing, ws.OpPong}
	t.Run("allowed", func(t *testing.T) {
		inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
			c, peer := open(t, r, ConnOptions{MaxMessages: 5})
			go func() {
				for i := range 20 {
					if i%5 == 0 {
						time.Sleep(time.Second)
					}
					peer.send(kinds[i%3], "x")
				}
				time.Sleep(time.Millisecond) // the reader handles the frames
				c.Close(ws.StatusGoingAway, "")
			}()
			peer.wantClose(ws.StatusGoingAway, "")
		})
	})
	t.Run("too many", func(t *testing.T) {
		inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
			_, peer := open(t, r, ConnOptions{MaxMessages: 5})
			go func() {
				for i := range 6 {
					peer.send(kinds[i%3], "x")
					time.Sleep(199 * time.Millisecond)
				}
			}()
			peer.wantClose(ws.StatusPolicyViolation, "too many messages")
			time.Sleep(time.Second) // for the client goroutine
		})
	})
	// They would keep the reader busy without an end, because no other limit
	// counts them.
	t.Run("empty fragments", func(t *testing.T) {
		inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
			_, peer := open(t, r, ConnOptions{MaxMessages: 5})
			go func() {
				peer.sendFrame(ws.NewFrame(ws.OpText, false, nil))
				for range 5 {
					peer.sendFrame(ws.NewFrame(ws.OpContinuation, false, nil))
				}
			}()
			peer.wantClose(ws.StatusPolicyViolation, "too many messages")
			time.Sleep(time.Second) // for the client goroutine
		})
	})
	t.Run("no limit", func(t *testing.T) {
		inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
			n := 0
			c, peer := open(t, r, ConnOptions{OnText: func(*Conn, []byte) { n++ }})
			for range 1000 {
				peer.send(ws.OpText, "x")
			}
			synctest.Wait()
			c.Close(ws.StatusGoingAway, "")
			peer.wantClose(ws.StatusGoingAway, "")
			if n != 1000 {
				t.Errorf("%d of 1,000 messages", n)
			}
		})
	})
}

func TestStreamLimit(t *testing.T) {
	inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
		c, peer := open(t, r, ConnOptions{})
		var streams []*Stream
		for i := range 1025 {
			streams = append(streams, r.Stream(strconv.Itoa(i), Ordered))
		}
		if err := c.Subscribe(0, streams...); err != ErrTooManyStreams {
			t.Fatalf("1,025 streams: %v", err)
		}
		if n := len(c.Streams()); n != 0 {
			t.Fatalf("%d streams after a refused request", n)
		}
		subscribe(t, c, streams[:1024]...)
		// Streams that the connection already has need no more room.
		subscribe(t, c, append(slices.Clone(streams[:3]), streams[0])...)
		if err := c.Subscribe(0, streams[1024]); err != ErrTooManyStreams {
			t.Fatalf("stream 1,025: %v", err)
		}
		c.Unsubscribe(streams[7])
		subscribe(t, c, streams[1024])
		if got := c.Streams(); len(got) != 1024 || slices.Contains(got, streams[7]) || !slices.Contains(got, streams[1024]) {
			t.Errorf("%d streams at the end", len(got))
		}
		c.Close(ws.StatusGoingAway, "")
		peer.wantClose(ws.StatusGoingAway, "")
		if err := c.Subscribe(0, streams[0]); err != ErrClosed {
			t.Errorf("Subscribe after the end: %v", err)
		}
	})
}

func TestRequestMemory(t *testing.T) {
	o := DefaultOptions()
	o.RequestMemory = budget.New(1000)
	inBubble(t, o, func(t *testing.T, r *Registry) {
		var got []time.Duration
		c, peer := open(t, r, ConnOptions{OnText: func(*Conn, []byte) { got = append(got, now()) }})
		reply := NewFrame(false, make([]byte, 500)) // 504 bytes with its header
		start := now()
		if err := c.Send(reply); err != nil {
			t.Fatal(err)
		}
		if err := c.Send(reply); err != ErrNoMemory {
			t.Fatalf("second reply of 504 bytes: %v", err)
		}
		go peer.send(ws.OpText, strings.Repeat("x", 600))
		time.Sleep(time.Second)
		synctest.Wait()
		if len(got) != 0 {
			t.Fatal("a message of 600 bytes was read while 504 of 1,000 bytes were in use")
		}
		peer.want(ws.OpText, string(make([]byte, 500))) // frees the first reply
		time.Sleep(10 * time.Millisecond)
		synctest.Wait()
		if len(got) != 1 || got[0]-start > time.Second+10*time.Millisecond {
			t.Fatalf("the message was handled at %v", got)
		}
		// A frame that is still queued at the end gives its memory back too.
		if err := c.Send(reply); err != nil {
			t.Fatal(err)
		}
		peer.conn.Close()
	})
}

// A client that starts a long message must finish it, because it holds memory
// that others may need.
func TestUnfinishedMessage(t *testing.T) {
	o := DefaultOptions()
	o.RequestMemory = budget.New(1 << 20)
	o.PingInterval = 0
	inBubble(t, o, func(t *testing.T, r *Registry) {
		_, peer := open(t, r, ConnOptions{})
		start := now()
		go peer.sendFrame(ws.NewFrame(ws.OpText, false, make([]byte, 600)))
		peer.wantClose(ws.StatusPolicyViolation, "message was not completed in time")
		// The server cannot find the answer behind half a message, so it leaves
		// the client its second to read the close frame.
		if d := now() - start; d != time.Minute+time.Second {
			t.Errorf("closed after %v", d)
		}
	})
}

func TestUnsubscribe(t *testing.T) {
	inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
		c, peer := open(t, r, ConnOptions{})
		latest, ordered := r.Stream("latest", Latest), r.Stream("ordered", Ordered)
		subscribe(t, c, latest, ordered)
		ordered.Publish(text("in the socket"))
		synctest.Wait()
		latest.Publish(text("taken back 1"))
		ordered.Publish(text("still sent"))
		latest.Publish(text("taken back 2"))
		c.Unsubscribe(latest, ordered, r.Stream("never subscribed", Latest))
		if err := c.Send(NewFrame(false, []byte("done"))); err != nil {
			t.Fatal(err)
		}
		latest.Publish(text("too late"))
		ordered.Publish(text("too late"))
		for _, want := range []string{"in the socket", "still sent", "done"} {
			peer.want(ws.OpText, want)
		}
		c.Close(ws.StatusGoingAway, "")
		if got := peer.wantClose(ws.StatusGoingAway, ""); len(got) != 0 {
			t.Errorf("after the reply came %v", got)
		}
	})
}

func TestVariants(t *testing.T) {
	inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
		s := r.Stream("s", Latest)
		c1, peer1 := open(t, r, ConnOptions{})
		c2, peer2 := open(t, r, ConnOptions{})
		var encoded []Variant
		publish := func(body string) {
			encoded = nil
			s.Publish(func(v Variant) *Frame {
				encoded = append(encoded, v)
				if v == 9 {
					return nil
				}
				return NewFrame(v == 2, []byte(body+strconv.Itoa(int(v))))
			})
		}
		publish("nobody listens")
		if len(encoded) != 0 {
			t.Errorf("encoded %v without a subscriber", encoded)
		}
		_ = c1.Subscribe(1, s)
		_ = c2.Subscribe(1, s)
		publish("a")
		if !slices.Equal(encoded, []Variant{1}) {
			t.Errorf("encoded %v for two subscribers of variant 1", encoded)
		}
		peer1.want(ws.OpText, "a1")
		peer2.want(ws.OpText, "a1")

		publish("b") // waits for the flush interval
		_ = c2.Subscribe(2, s)
		publish("c")
		slices.Sort(encoded)
		if !slices.Equal(encoded, []Variant{1, 2}) {
			t.Errorf("encoded %v, want each variant once", encoded)
		}
		peer1.want(ws.OpText, "b1")
		peer1.want(ws.OpText, "c1")
		peer2.want(ws.OpText, "b1") // from before the change
		peer2.want(ws.OpBinary, "c2")

		_ = c1.Subscribe(9, s)
		publish("d")
		slices.Sort(encoded)
		if !slices.Equal(encoded, []Variant{2, 9}) {
			t.Errorf("encoded %v, but nobody has variant 1 any more", encoded)
		}
		peer2.want(ws.OpBinary, "d2")
		for i, c := range []*Conn{c1, c2} {
			c.Close(ws.StatusGoingAway, "")
			if got := []*client{peer1, peer2}[i].wantClose(ws.StatusGoingAway, ""); len(got) != 0 {
				t.Errorf("client %d got %v", i+1, got)
			}
		}
	})
}

// After a change of the variant, a frame of the new one must not take the
// place of an unsent one, because that place is before the reply.
func TestVariantChangeKeepsOrder(t *testing.T) {
	inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
		c, peer := open(t, r, ConnOptions{})
		s, quiet := r.Stream("s", Latest), r.Stream("quiet", Latest)
		subscribe(t, c, s, quiet)
		s.Publish(text("in the socket"))
		synctest.Wait()
		s.Publish(text("old"))
		quiet.Publish(text("only value"))
		time.Sleep(time.Second) // the write is blocked
		if err := c.Subscribe(1, s, quiet); err != nil {
			t.Fatal(err)
		}
		if err := c.Send(NewFrame(false, []byte("reply"))); err != nil {
			t.Fatal(err)
		}
		s.Publish(text("new"))
		s.Publish(text("newer"))
		for _, want := range []string{"in the socket", "old", "only value", "reply", "newer"} {
			peer.want(ws.OpText, want)
		}
		c.Close(ws.StatusGoingAway, "")
		peer.wantClose(ws.StatusGoingAway, "")
	})
}

func TestCloseByClient(t *testing.T) {
	for name, tc := range map[string]struct{ sent, want string }{
		"with a code":      {string(ws.NewCloseFrameBody(1000, "bye")), "\x03\xe8"},
		"without a code":   {"", ""},
		"code not allowed": {string(ws.NewCloseFrameBody(1005, "")), "\x03\xea"},
		"half a code":      {"\x03", "\x03\xea"},
		"invalid text":     {string(ws.NewCloseFrameBody(1000, "\xff")), "\x03\xea"},
	} {
		t.Run(name, func(t *testing.T) {
			inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
				_, peer := open(t, r, ConnOptions{})
				start := now()
				go peer.send(ws.OpClose, tc.sent)
				peer.want(ws.OpClose, tc.want)
				if _, err := peer.next(); err == nil || now() != start {
					t.Errorf("the socket was not closed at once: %v after %v", err, now()-start)
				}
			})
		})
	}
	t.Run("without a close frame, during a write", func(t *testing.T) {
		inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
			c, peer := open(t, r, ConnOptions{})
			s := r.Stream("s", Ordered)
			subscribe(t, c, s)
			s.Publish(text("x"))
			synctest.Wait()
			peer.conn.Close()
		})
	})
}

// Close sends what was queued before it, also if that takes several writes.
func TestCloseSendsTheQueue(t *testing.T) {
	inBubble(t, DefaultOptions(), func(t *testing.T, r *Registry) {
		c, peer := open(t, r, ConnOptions{})
		s := r.Stream("s", Ordered)
		subscribe(t, c, s)
		for i := range 200 {
			s.Publish(number(i))
		}
		c.Close(1012, "restart")
		c.Close(ws.StatusGoingAway, "only the first call counts")
		s.Publish(text("too late"))
		got := peer.wantClose(1012, "restart")
		if len(got) != 200 {
			t.Errorf("%d of 200 messages before the close frame", len(got))
		}
	})
}

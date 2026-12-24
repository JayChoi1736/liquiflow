//go:build unix

package fanout

import (
	"math"
	"net"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gobwas/ws"
)

// fdClient is a client without a Go connection, so the measurements below
// contain almost only the server's side.
type fdClient struct {
	fd    int
	close func()
}

func dialFD(t testing.TB, addr string) fdClient {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	raw, err := conn.(*net.TCPConn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	fd := -1
	if e := raw.Control(func(open uintptr) { fd, err = syscall.Dup(int(open)) }); e != nil || err != nil {
		t.Fatal(e, err)
	}
	c := fdClient{fd, sync.OnceFunc(func() { _ = syscall.Close(fd) })}
	t.Cleanup(c.close)
	if err := syscall.SetNonblock(fd, false); err != nil {
		t.Fatal(err)
	}
	c.write(t, "GET /ws HTTP/1.1\r\nHost: test\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n"+
		"Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n")
	if answer := c.read(t, 12); answer != "HTTP/1.1 101" {
		t.Fatalf("handshake: %q", answer)
	}
	for tail := ""; !strings.HasSuffix(tail, "\r\n\r\n"); {
		tail += c.read(t, 1)
	}
	return c
}

func (c fdClient) write(t testing.TB, s string) {
	for b := []byte(s); len(b) > 0; {
		n, err := syscall.Write(c.fd, b)
		if err != nil && err != syscall.EINTR {
			t.Fatalf("client write: %v", err)
		}
		b = b[max(n, 0):]
	}
}

func (c fdClient) read(t testing.TB, n int) string {
	b := make([]byte, n)
	c.readInto(t, b)
	return string(b)
}

func (c fdClient) readInto(t testing.TB, b []byte) {
	for got := 0; got < len(b); {
		n, err := syscall.Read(c.fd, b[got:])
		if err == syscall.EINTR {
			continue
		}
		if err != nil || n <= 0 {
			t.Fatalf("client read %d, %v", n, err)
		}
		got += n
	}
}

type fdServer struct {
	reg   *Registry
	addr  string
	peers []fdClient
}

// serveFD opens connections that subscribe to the first streams of the list.
func serveFD(t testing.TB, conns int, streams []*Stream) *fdServer {
	t.Helper()
	s := &fdServer{reg: streams[0].reg}
	url := serve(t, s.reg, func(c *Conn, _ []byte) {
		if err := c.Subscribe(0, streams...); err != nil {
			t.Error(err)
		}
		if err := c.Send(NewFrame(false, []byte("ok"))); err != nil {
			t.Error(err)
		}
	})
	s.addr = strings.TrimPrefix(url, "ws://")
	hello := string(ws.MustCompileFrame(ws.MaskFrame(ws.NewTextFrame([]byte("hello")))))
	for range conns {
		peer := dialFD(t, s.addr)
		peer.write(t, hello)
		if reply := peer.read(t, 4); reply != "\x81\x02ok" {
			t.Fatalf("reply %q", reply)
		}
		s.peers = append(s.peers, peer)
	}
	return s
}

type memory struct{ heap, stack float64 } // bytes per connection

func liveMemory() (heap, stack uint64) {
	runtime.GC()
	runtime.GC() // empties the sync.Pool victim caches
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc, m.StackInuse
}

// measureIdle returns what a connection with this many streams costs after it
// has received one write of 64 frames. Everything it has allocated for the
// subscriptions, the queue and the write stays allocated.
func measureIdle(t testing.TB, conns, streams int) memory {
	t.Helper()
	r := New(DefaultOptions())
	list := make([]*Stream, streams)
	for i := range list {
		list[i] = r.Stream(strconv.Itoa(i), Ordered)
	}
	// One connection before the baseline pays for what all of them share.
	first := serveFD(t, 1, list)
	heap, stack := liveMemory()
	s := serveFD(t, conns, list)

	frame := NewFrame(false, make([]byte, 170))
	for range maxBatch {
		list[0].Publish(func(Variant) *Frame { return frame })
	}
	buf := make([]byte, maxBatch*len(frame.data))
	for _, peer := range append(first.peers, s.peers...) {
		peer.readInto(t, buf)
	}
	waitFor(t, "the writers are idle", func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		for c := range r.conns {
			c.mu.Lock()
			idle := c.idle
			c.mu.Unlock()
			if !idle {
				return false
			}
		}
		return len(r.conns) == conns+1
	})
	heapAfter, stackAfter := liveMemory()
	// The next measurement must not add to these connections.
	for _, peer := range append(first.peers, s.peers...) {
		peer.close()
	}
	waitFor(t, "connections are gone", func() bool { return r.openConns() == 0 })
	return memory{
		heap:  (float64(heapAfter) - float64(heap)) / float64(conns),
		stack: (float64(stackAfter) - float64(stack)) / float64(conns),
	}
}

// The capacity calculation in docs/spot-api-architecture.md, section 8, allows
// 64 KiB of heap for each connection, also with the largest number of streams.
func TestIdleConnectionHeap(t *testing.T) {
	const conns, limit = 40, 64 << 10
	for _, streams := range []int{3, 1024} {
		m := measureIdle(t, conns, streams)
		t.Logf("%d streams: %.0f bytes of heap per idle connection", streams, m.heap)
		if m.heap > limit {
			t.Errorf("an idle connection with %d streams costs %.0f bytes of heap, want at most %d", streams, m.heap, limit)
		}
		if m.heap < readBuffer {
			t.Errorf("%.0f bytes is less than the read buffer, so the measurement is wrong", m.heap)
		}
	}
}

// The kernel memory in the same calculation follows from these sizes.
func TestSocketBuffers(t *testing.T) {
	r := New(DefaultOptions())
	serveFD(t, 1, []*Stream{r.Stream("s", Ordered)})
	r.mu.Lock()
	defer r.mu.Unlock()
	for c := range r.conns {
		raw, err := c.sock.(*net.TCPConn).SyscallConn()
		if err != nil {
			t.Fatal(err)
		}
		var send, receive int
		_ = raw.Control(func(fd uintptr) {
			send, _ = syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_SNDBUF)
			receive, _ = syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF)
		})
		// Linux doubles both values. macOS grows the receive buffer again when
		// data arrives, so its size there says nothing.
		if runtime.GOOS == "linux" {
			send, receive = send/2, receive/2
		} else {
			receive = recvBuffer
		}
		if send != sendBuffer || receive != recvBuffer {
			t.Errorf("SO_SNDBUF %d, SO_RCVBUF %d", send, receive)
		}
	}
}

func BenchmarkIdleConnection(b *testing.B) {
	for _, streams := range []int{3, 1024} {
		b.Run("streams="+strconv.Itoa(streams), func(b *testing.B) {
			var sum memory
			for b.Loop() {
				m := measureIdle(b, 49, streams)
				sum.heap += m.heap
				sum.stack += m.stack
			}
			b.ReportMetric(sum.heap/float64(b.N), "heap-B/conn")
			b.ReportMetric(sum.stack/float64(b.N), "stack-B/conn")
			b.ReportMetric(0, "ns/op") // setup time is not the result
		})
	}
}

// BenchmarkDeliver sends messages of 170 bytes to 50 connections on the
// loopback interface with the default limits, but without pings, because the
// clients do not answer them. Each round publishes a batch soon after a write,
// so every connection sends it in one write at the end of its flush interval.
//
// The result is the CPU time of the server's side in the fastest round. The
// time on the clock would be the flush interval. One processor is enough for
// 50 connections, and more of them would mostly show the cost of threads that
// go to sleep between two rounds. A busy gateway does not have that cost.
func BenchmarkDeliver(b *testing.B) {
	const conns = 50
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	for _, batch := range []int{1, 3, 11} {
		b.Run("batch="+strconv.Itoa(batch), func(b *testing.B) {
			o := DefaultOptions()
			o.PingInterval = 0
			r := New(o)
			s := r.Stream("s", Ordered)
			server := serveFD(b, conns, []*Stream{s})
			payload := make([]byte, 170)
			buf := make([]byte, (1+batch)*len(NewFrame(false, payload).data))
			sent := int64(conns) // the replies to the subscriptions
			allSent := func() bool { return r.sentMessages.Load() == sent }
			publish := func(messages int) {
				for range messages {
					s.Publish(func(Variant) *Frame { return NewFrame(false, payload) })
				}
				sent += int64(conns * messages)
			}
			waitFor(b, "replies", allSent)

			// round returns false if a connection did not wait for its flush
			// interval. Such a write needs no timer and costs less.
			round := func() (used int64, waited bool) {
				// One message lines up the connections.
				_, last := r.nextWrites()
				time.Sleep(last - now())
				publish(1)
				waitFor(b, "the first write", allSent)

				first, last := r.nextWrites()
				before := sent
				start := cpuTime(b)
				publish(batch)
				time.Sleep((first - now()) / 2) // the writers set their timers
				used = cpuTime(b) - start
				waited = now() < first

				// Keep the processor until all timers are due. It would go to sleep
				// between two of them, for which a busy gateway has no time.
				time.Sleep(first - now() - 5*time.Millisecond) // it can return some milliseconds late
				for now() < last {
				}
				start = cpuTime(b)
				// Checked after the clock has started, so that no write goes uncounted.
				waited = waited && r.sentMessages.Load() == before
				waitFor(b, "the second write", allSent)
				used += cpuTime(b) - start
				for _, peer := range server.peers {
					peer.readInto(b, buf)
				}
				return used, waited
			}
			fastest := int64(math.MaxInt64)
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			for b.Loop() {
				waitFor(b, "a round in which every connection waits", func() bool {
					used, waited := round()
					if waited {
						fastest = min(fastest, used)
					}
					return waited
				})
			}
			runtime.ReadMemStats(&after)
			b.ReportMetric(float64(after.Mallocs-before.Mallocs)/float64(sent-conns), "allocs/delivery")
			b.ReportMetric(float64(fastest)/conns, "cpu-ns/write")
			b.ReportMetric(float64(fastest)/float64(conns*batch), "cpu-ns/delivery")
		})
	}
}

// nextWrites returns when the flush interval ends for the first and for the
// last connection.
func (r *Registry) nextWrites() (first, last time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	first = math.MaxInt64
	for c := range r.conns {
		c.mu.Lock()
		next := c.writeStart + r.opts.FlushInterval
		c.mu.Unlock()
		first, last = min(first, next), max(last, next)
	}
	return first, last
}

// cpuTime returns the CPU time of this process in nanoseconds.
func cpuTime(t testing.TB) int64 {
	var u syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &u); err != nil {
		t.Fatal(err)
	}
	return u.Utime.Nano() + u.Stime.Nano()
}

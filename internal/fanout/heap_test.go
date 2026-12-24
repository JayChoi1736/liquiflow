//go:build unix

package fanout

import (
	"math"
	"net"
	"runtime"
	"runtime/metrics"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gobwas/ws"

	"github.com/JayChoi1736/liquiflow/internal/fanout/fanouttest"
)

type fdServer struct {
	reg   *Registry
	addr  string
	peers []*fanouttest.Client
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
	for range conns {
		peer := fanouttest.Dial(t, s.addr, "/ws")
		peer.Send(ws.OpText, "hello")
		if reply := string(peer.Read(4)); reply != "\x81\x02ok" {
			t.Fatalf("reply %q", reply)
		}
		s.peers = append(s.peers, peer)
	}
	return s
}

// measureIdle returns what a connection with this many streams costs after it
// has received one write of 64 frames. Everything it has allocated for the
// subscriptions, the queue and the write stays allocated.
func measureIdle(t testing.TB, conns, streams int) fanouttest.Memory {
	t.Helper()
	r := New(DefaultOptions())
	list := make([]*Stream, streams)
	for i := range list {
		list[i] = r.Stream(strconv.Itoa(i), Ordered)
	}
	// One connection before the baseline pays for what all of them share.
	first := serveFD(t, 1, list)
	before := fanouttest.LiveMemory()
	s := serveFD(t, conns, list)

	frame := NewFrame(false, make([]byte, 170))
	for range maxBatch {
		list[0].Publish(func(Variant) *Frame { return frame })
	}
	buf := make([]byte, maxBatch*len(frame.data))
	for _, peer := range append(first.peers, s.peers...) {
		peer.ReadInto(buf)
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
	after := fanouttest.LiveMemory()
	// The next measurement must not add to these connections.
	for _, peer := range append(first.peers, s.peers...) {
		peer.Close()
	}
	waitFor(t, "connections are gone", func() bool { return r.openConns() == 0 })
	return after.PerConn(before, conns)
}

// The capacity calculation in docs/capacity-10k.md allows 64 KiB of heap for
// each connection, also with the largest number of streams.
func TestIdleConnectionHeap(t *testing.T) {
	const conns, limit = 40, 64 << 10
	for _, streams := range []int{3, 1024} {
		m := measureIdle(t, conns, streams)
		t.Logf("%d streams: %.0f bytes of heap per idle connection", streams, m.Heap)
		if m.Heap > limit {
			t.Errorf("an idle connection with %d streams costs %.0f bytes of heap, want at most %d", streams, m.Heap, limit)
		}
		if m.Heap < readBuffer {
			t.Errorf("%.0f bytes is less than the read buffer, so the measurement is wrong", m.Heap)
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
			receive = ReceiveBuffer
		}
		if send != SendBuffer || receive != ReceiveBuffer {
			t.Errorf("SO_SNDBUF %d, SO_RCVBUF %d", send, receive)
		}
	}
}

func BenchmarkIdleConnection(b *testing.B) {
	for _, streams := range []int{3, 1024} {
		b.Run("streams="+strconv.Itoa(streams), func(b *testing.B) {
			var sum fanouttest.Memory
			for b.Loop() {
				m := measureIdle(b, 49, streams)
				sum.Heap += m.Heap
				sum.Stack += m.Stack
			}
			b.ReportMetric(sum.Heap/float64(b.N), "heap-B/conn")
			b.ReportMetric(sum.Stack/float64(b.N), "stack-B/conn")
			b.ReportMetric(0, "ns/op") // setup time is not the result
		})
	}
}

// BenchmarkDeliver sends messages of 170 bytes to 50 connections on the
// loopback interface with the default limits, but without pings, because the
// clients do not answer them. Each round publishes a batch soon after a write,
// so every connection sends it in one write at the end of its flush interval.
//
// The result is the CPU time of the server's side in the median round. The
// time on the clock would be the flush interval. One processor is enough for 50
// connections and shows the work alone. With all processors, most of them have
// nothing to do, and the result also has the cost of threads that go to sleep
// and wake up. A busy gateway is between the two.
func BenchmarkDeliver(b *testing.B) {
	for _, procs := range []string{"one", "all"} {
		for _, batch := range []int{1, 3, 11} {
			b.Run("processors="+procs+"/batch="+strconv.Itoa(batch), func(b *testing.B) {
				// Here, because the testing package sets it for each run.
				if procs == "one" {
					defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
				}
				benchmarkDeliver(b, batch)
			})
		}
	}
}

func benchmarkDeliver(b *testing.B, batch int) {
	const conns = 50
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
		for now() < last {
		}
		publish(1)
		waitFor(b, "the first write", allSent)

		first, last := r.nextWrites()
		before := sent
		start := fanouttest.CPUTime(b)
		publish(batch)
		time.Sleep(time.Millisecond) // the writers set their timers
		used = fanouttest.CPUTime(b) - start
		waited = now() < first

		// Work until all timers are due. After a pause of 20 ms, the processor
		// would be slow, and it would sleep again between two timers.
		for now() < last {
		}
		start = fanouttest.CPUTime(b)
		// Checked after the clock has started, so that no finished write goes uncounted.
		waited = waited && r.sentMessages.Load() == before
		waitFor(b, "the second write", allSent)
		used += fanouttest.CPUTime(b) - start
		for _, peer := range server.peers {
			peer.ReadInto(buf)
		}
		return used, waited
	}
	var rounds []int64
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	start := sent
	for b.Loop() {
		waitFor(b, "a round in which every connection waits", func() bool {
			used, waited := round()
			if waited {
				rounds = append(rounds, used)
			}
			return waited
		})
	}
	runtime.ReadMemStats(&after)
	used := float64(fanouttest.Median(rounds))
	b.ReportMetric(float64(after.Mallocs-before.Mallocs)/float64(sent-start), "allocs/delivery")
	b.ReportMetric(float64(after.TotalAlloc-before.TotalAlloc)/float64(sent-start), "B/delivery")
	b.ReportMetric(used/conns, "cpu-ns/write")
	b.ReportMetric(used/float64(conns*batch), "cpu-ns/delivery")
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

// BenchmarkPong takes a ping from each of 50 clients and answers it. A ping of
// the server and the pong of the client cost it the same: one frame in each
// direction. The result is the CPU time of the median round, with the system
// calls of the clients.
func BenchmarkPong(b *testing.B) {
	const conns = 50
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	o := DefaultOptions()
	o.PingInterval = 0
	r := New(o)
	server := serveFD(b, conns, []*Stream{r.Stream("s", Ordered)})
	sent := int64(conns)
	allSent := func() bool { return r.sentMessages.Load() == sent }
	waitFor(b, "replies", allSent)
	buf := make([]byte, len(ws.CompiledPong)+8)
	var rounds []int64
	for b.Loop() {
		start := fanouttest.CPUTime(b)
		for _, peer := range server.peers {
			peer.Send(ws.OpPing, "12345678")
		}
		sent += conns
		waitFor(b, "pongs", allSent)
		for _, peer := range server.peers {
			peer.ReadInto(buf)
		}
		rounds = append(rounds, fanouttest.CPUTime(b)-start)
	}
	b.ReportMetric(float64(fanouttest.Median(rounds))/conns, "cpu-ns/pong")
}

// BenchmarkWake publishes one message to 10,000 receivers whose writers sleep.
// The receivers have a goroutine but no socket. The result is the time on the
// goroutine of the feed in the median round: it queues the frame and wakes the
// writer, for one receiver after the other.
func BenchmarkWake(b *testing.B) {
	const receivers = 10_000
	r := New(DefaultOptions())
	s := r.Stream("s", Ordered)
	conns := make([]*Conn, receivers)
	slept := make(chan struct{}, receivers)
	for i := range conns {
		c := idleConn(r)
		subscribe(b, c, s)
		conns[i] = c
		go func() {
			for {
				c.mu.Lock()
				clear(c.queue)
				c.queue, c.idle = c.queue[:0], true
				c.mu.Unlock()
				slept <- struct{}{}
				if _, open := <-c.wake; !open {
					return
				}
			}
		}()
	}
	defer func() {
		for _, c := range conns {
			close(c.wake)
		}
	}()
	payload := make([]byte, 170)
	var rounds []time.Duration
	for b.Loop() {
		for range receivers {
			<-slept
		}
		start := now()
		s.Publish(func(Variant) *Frame { return NewFrame(false, payload) })
		rounds = append(rounds, now()-start)
	}
	b.ReportMetric(float64(fanouttest.Median(rounds))/receivers, "ns/receiver")
}

// BenchmarkCollect runs the garbage collector over the largest heap that the
// memory calculation allows 10,000 connections: 1,024 streams, a full queue and
// two goroutines for each. There are no sockets. One run needs about 1 GB.
func BenchmarkCollect(b *testing.B) {
	const conns, streams = 10_000, 1024
	r := New(DefaultOptions())
	list := make([]*Stream, streams)
	for i := range list {
		list[i] = r.Stream(strconv.Itoa(i), Ordered)
	}
	frame := NewFrame(false, make([]byte, 170))
	end := make(chan struct{})
	defer close(end)
	keep := make([]*Conn, conns)
	for i := range keep {
		c := idleConn(r)
		subscribe(b, c, list...)
		c.queue = make([]entry, maxQueue)
		for j := range c.queue {
			c.queue[j] = entry{frame, c.subs[j]}
		}
		keep[i] = c
		for range 2 {
			go func() {
				select {
				case <-c.wake:
				case <-end:
				}
			}()
		}
	}
	runtime.GC()
	cpu := []metrics.Sample{{Name: "/cpu/classes/gc/total:cpu-seconds"}}
	used := func() float64 {
		metrics.Read(cpu)
		return cpu[0].Value.Float64()
	}
	var cycles, pauses []float64
	var before, after runtime.MemStats
	for b.Loop() {
		runtime.ReadMemStats(&before)
		start := used()
		runtime.GC()
		cycles = append(cycles, used()-start)
		runtime.ReadMemStats(&after)
		pauses = append(pauses, float64(after.PauseTotalNs-before.PauseTotalNs))
	}
	b.ReportMetric(fanouttest.Median(cycles)*1e9, "cpu-ns/cycle")
	b.ReportMetric(fanouttest.Median(pauses), "pause-ns/cycle")
	b.ReportMetric(float64(after.HeapAlloc), "live-B")
	runtime.KeepAlive(keep)
}

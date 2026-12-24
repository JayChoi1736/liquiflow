package fanout

import (
	"cmp"
	"errors"
	"net"
	"slices"
	"sync"
	"time"
	"unsafe"

	"github.com/gobwas/ws"
)

const (
	maxQueue   = 1024                // frames that a connection holds, with those in the current write
	closeGrace = time.Second         // from the start of the end until the socket is closed
	statusSlow = ws.StatusCode(1013) // "try again later"
)

// What one connection can hold at most, in bytes. cmd/lfcapacity calculates
// with these sizes.
const (
	QueueBytes    = maxQueue * int(unsafe.Sizeof(entry{}))
	SendBuffer    = 64 << 10 // SO_SNDBUF
	ReceiveBuffer = 8 << 10  // SO_RCVBUF
)

var (
	ErrClosed         = errors.New("connection closed")
	ErrTooManyStreams = errors.New("too many streams")
	ErrNoMemory       = errors.New("request memory is full")
)

// Conn is one WebSocket connection. Its reader goroutine handles what the
// client sends. Its writer goroutine sends the queue and ends the connection.
// Neither waits for the other while the connection is open.
type Conn struct {
	// mu guards the fields up to pings. Publish uses the first ones.
	mu         sync.Mutex
	queue      []entry
	inWrite    int           // that many entries of the queue are in the current socket write
	writeStart time.Duration // of the current or the latest write
	end        *ending
	idle       bool // the writer waits for a frame

	readDone bool // the reader has ended
	answered bool // the client has sent a close frame
	nextPing time.Duration
	pingNum  uint64          // of the next ping
	pings    []time.Duration // when the pings without an answer were sent

	subMu sync.Mutex
	subs  []*subscription // sorted by Stream.id
	left  bool            // the connection takes no more subscriptions

	reg    *Registry
	sock   net.Conn
	opts   ConnOptions
	opened time.Duration
	nonce  uint64        // added to the number of a ping, so that a client cannot guess it
	wake   chan struct{} // has room for one token, which makes the writer look again
}

// entry is a queued frame. sub is nil if no later frame may replace it.
type entry struct {
	frame *Frame
	sub   *subscription
}

// ending says how a connection ends.
type ending struct {
	closeFrame []byte        // nil if the client cannot get one
	cut        *Frame        // was cut off by the write deadline, nil if none was
	cutAt      int64         // bytes of cut that the client has
	deadline   time.Duration // when the socket is closed at the latest
}

// Session returns ConnOptions.Session.
func (c *Conn) Session() any { return c.opts.Session }

// Subscribe adds the streams or, for those that the connection has, changes
// the variant. It takes effect before it returns: every later Publish reaches
// the connection. After an error nothing has changed.
func (c *Conn) Subscribe(v Variant, streams ...*Stream) error {
	streams = slices.Clone(streams)
	slices.SortFunc(streams, func(a, b *Stream) int { return cmp.Compare(a.id, b.id) })
	streams = slices.Compact(streams)

	c.subMu.Lock()
	defer c.subMu.Unlock()
	if c.left {
		return ErrClosed
	}
	added := 0
	for _, s := range streams {
		if _, have := c.find(s); !have {
			added++
		}
	}
	if limit := c.reg.opts.MaxStreams; limit > 0 && len(c.subs)+added > limit {
		return ErrTooManyStreams
	}
	c.subs = slices.Grow(c.subs, added)
	for _, s := range streams {
		i, have := c.find(s)
		if have {
			s.change(c.subs[i], v)
			continue
		}
		sub := &subscription{conn: c, stream: s}
		c.subs = slices.Insert(c.subs, i, sub)
		s.add(sub, v)
	}
	return nil
}

// Unsubscribe removes the streams. No later Publish reaches the connection.
// Unsent frames of Ordered streams are still sent. Those of Latest streams are
// taken back, except for frames from before a change of the variant.
func (c *Conn) Unsubscribe(streams ...*Stream) {
	c.subMu.Lock()
	defer c.subMu.Unlock()
	for _, s := range streams {
		if i, have := c.find(s); have {
			sub := c.subs[i]
			c.subs = slices.Delete(c.subs, i, i+1)
			s.remove(sub)
			c.takeBack(sub)
		}
	}
}

// Streams returns the streams that the connection subscribes to.
func (c *Conn) Streams() []*Stream {
	c.subMu.Lock()
	defer c.subMu.Unlock()
	streams := make([]*Stream, len(c.subs))
	for i, sub := range c.subs {
		streams[i] = sub.stream
	}
	return streams
}

func (c *Conn) find(s *Stream) (int, bool) {
	return slices.BinarySearchFunc(c.subs, s.id, func(sub *subscription, id uint32) int {
		return cmp.Compare(sub.stream.id, id)
	})
}

// leave ends all subscriptions.
func (c *Conn) leave() {
	c.subMu.Lock()
	defer c.subMu.Unlock()
	c.left = true
	for _, sub := range c.subs {
		sub.stream.remove(sub)
	}
	c.subs = nil
}

// Send queues a frame for this client alone, behind everything that is queued.
// Its bytes count against the request memory until the kernel has them.
func (c *Conn) Send(f *Frame) error {
	release, ok := c.reg.opts.RequestMemory.Reserve(len(f.data))
	if !ok {
		return ErrNoMemory
	}
	if !c.enqueue(&Frame{data: f.data, at: now(), release: release}) {
		release()
		return ErrClosed
	}
	return nil
}

func (c *Conn) enqueue(f *Frame) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.enqueueLocked(entry{frame: f})
}

// Close sends what is queued and then a close frame. The socket is closed when
// the client has answered, or after a second. Only the first call counts.
func (c *Conn) Close(code ws.StatusCode, reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.endLocked(closeFrame(code, reason))
}

// push queues a published frame. It never waits for the socket.
func (c *Conn) push(f *Frame, sub *subscription) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.end != nil {
		return
	}
	if sub.stream.mode == Latest && (c.blockedLocked(f.at) || len(c.queue) >= maxQueue) && c.replaceLocked(f, sub) {
		return
	}
	c.enqueueLocked(entry{f, sub})
}

// enqueueLocked returns false if the connection has ended or ends now, because
// the queue is full.
func (c *Conn) enqueueLocked(e entry) bool {
	if c.end != nil {
		return false
	}
	n := len(c.queue)
	if n >= maxQueue {
		c.reg.slowQueue.Add(1)
		c.slowLocked()
		return false
	}
	if n == cap(c.queue) {
		// append would pass the 1,024 entries that the memory calculation allows.
		grown := make([]entry, n, min(max(8, 2*n), maxQueue))
		copy(grown, c.queue)
		c.queue = grown
	}
	c.queue = append(c.queue, e)
	if c.idle || c.inWrite == 0 && n+1 == maxBatch { // a full batch does not wait for the flush interval
		c.idle = false
		c.signal()
	}
	return true
}

// replaceLocked puts f in the place of the unsent frames of sub. It returns
// false if there are none.
func (c *Conn) replaceLocked(f *Frame, sub *subscription) bool {
	first := slices.IndexFunc(c.queue[c.inWrite:], sub.owns)
	if first < 0 {
		return false
	}
	first += c.inWrite
	c.queue[first].frame = f
	c.reg.replaced.Add(int64(1 + c.removeLocked(first+1, sub)))
	c.limitWriteLocked(f.at)
	return true
}

// removeLocked removes the frames of sub from the queue, from this index on,
// and returns how many there were.
func (c *Conn) removeLocked(from int, sub *subscription) int {
	n := len(c.queue)
	c.queue = c.queue[:from+len(slices.DeleteFunc(c.queue[from:], sub.owns))]
	return n - len(c.queue)
}

// takeBack removes the unsent frames of a Latest subscription that has ended.
func (c *Conn) takeBack(sub *subscription) {
	if sub.stream.mode == Latest {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.removeLocked(c.inWrite, sub)
		c.limitWriteLocked(now())
	}
}

// detach makes sure that no later frame of sub replaces those in the queue.
func (c *Conn) detach(sub *subscription) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := range c.queue {
		if sub.owns(c.queue[i]) {
			c.queue[i].sub = nil
		}
	}
}

func (sub *subscription) owns(e entry) bool { return e.sub == sub }

func (c *Conn) signal() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// endLocked starts the end of the connection. Without a closeFrame the socket
// is closed at once.
func (c *Conn) endLocked(closeFrame []byte) {
	if c.end != nil {
		return
	}
	c.end = &ending{closeFrame: closeFrame, deadline: now()}
	if closeFrame != nil {
		c.end.deadline += closeGrace
	} else {
		c.dropLocked()
	}
	_ = c.sock.SetDeadline(wallTime(c.end.deadline)) // also ends a blocked write
	c.signal()
}

// slowLocked ends the connection of a client that is too slow. The client has
// to start again anyway, so the unsent frames are of no use to it.
func (c *Conn) slowLocked() {
	c.dropLocked()
	c.endLocked(closeFrame(statusSlow, "slow consumer"))
}

// dropLocked gives up the frames that are not in the current write.
func (c *Conn) dropLocked() {
	for _, e := range c.queue[c.inWrite:] {
		e.frame.done()
	}
	clear(c.queue[c.inWrite:])
	c.queue = c.queue[:c.inWrite]
}

// blockedLocked reports whether the current write has been waiting for the
// client for longer than the flush interval at the time t.
func (c *Conn) blockedLocked(t time.Duration) bool {
	return c.inWrite > 0 && t-c.writeStart > c.reg.blocked
}

func (c *Conn) blocked(t time.Duration) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.blockedLocked(t)
}

func (c *Conn) ending() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.end != nil
}

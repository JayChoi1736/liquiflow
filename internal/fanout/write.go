package fanout

import (
	"encoding/binary"
	"errors"
	"math"
	"net"
	"os"
	"slices"
	"time"

	"github.com/gobwas/ws"
)

const maxBatch = 64 // frames in one write

// writeLoop runs on the writer goroutine for the life of the connection.
func (c *Conn) writeLoop() {
	alarm := alarm{timer: time.NewTimer(math.MaxInt64), at: math.MaxInt64}
	defer alarm.timer.Stop()
	var parts, rest net.Buffers // reused for each write
	for {
		c.mu.Lock()
		c.idle = false
		t := now()
		next := c.tickLocked(t)
		if len(c.queue) == 0 {
			if c.end != nil {
				c.mu.Unlock()
				break
			}
			c.idle = true
			c.mu.Unlock()
			alarm.wait(c.wake, next)
			continue
		}
		// A full batch does not gain from waiting for more frames.
		ready := c.writeStart + c.reg.opts.FlushInterval
		if t < ready && len(c.queue) < maxBatch && c.end == nil {
			c.mu.Unlock()
			alarm.wait(c.wake, min(next, ready))
			continue
		}
		parts = c.takeLocked(parts[:0], t)
		c.mu.Unlock()

		rest = parts
		n, err := rest.WriteTo(c.sock)
		clear(parts) // an idle connection must not hold old frames
		c.wrote(n, err)
	}
	c.leave()
	c.hangUp(&alarm)
	c.reg.remove(c)
}

// tickLocked does what is due at t: ping, pong timeout and the end of the
// life of the connection. It returns when to call it again.
func (c *Conn) tickLocked(t time.Duration) time.Duration {
	next := time.Duration(math.MaxInt64)
	if c.end != nil {
		return next
	}
	o := &c.reg.opts
	if o.MaxLifetime > 0 {
		next = c.opened + o.MaxLifetime
		if t >= next {
			c.endLocked(closeFrame(ws.StatusGoingAway, "connection lifetime reached"))
			return t
		}
	}
	if o.PongTimeout > 0 && len(c.pings) > 0 {
		due := c.pings[0] + o.PongTimeout
		if t >= due {
			c.endLocked(closeFrame(ws.StatusPolicyViolation, "no pong"))
			return t
		}
		next = min(next, due)
	}
	if o.PingInterval > 0 {
		if t >= c.nextPing {
			c.nextPing = t + o.PingInterval
			c.pingLocked(t)
		}
		next = min(next, c.nextPing)
	}
	return next
}

// pingLocked queues a ping. A full queue gets none: it shows that the client
// does not read, and a ping must not be the frame that closes the connection.
func (c *Conn) pingLocked(t time.Duration) {
	if len(c.queue) >= maxQueue {
		return
	}
	payload := binary.BigEndian.AppendUint64(nil, c.nonce+c.pingNum)
	c.pingNum++
	if c.reg.opts.PongTimeout > 0 {
		c.pings = append(c.pings, t)
	}
	c.enqueueLocked(entry{frame: newFrame(ws.NewPingFrame(payload))})
}

// pong takes the client's answer to a ping, which also answers the pings
// before it. Any other pong changes nothing.
func (c *Conn) pong(payload []byte) {
	if len(payload) != 8 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	num := binary.BigEndian.Uint64(payload) - c.nonce
	oldest := c.pingNum - uint64(len(c.pings))
	if num >= oldest && num < c.pingNum {
		c.pings = slices.Delete(c.pings, 0, int(num-oldest)+1)
	}
}

// takeLocked starts a write at t and appends its bytes to parts.
func (c *Conn) takeLocked(parts net.Buffers, t time.Duration) net.Buffers {
	c.inWrite, c.writeStart = min(len(c.queue), maxBatch), t
	for _, e := range c.queue[:c.inWrite] {
		parts = append(parts, e.frame.data)
	}
	c.limitWriteLocked(t)
	return parts
}

// limitWriteLocked sets the write deadline from the oldest frame of the
// connection. No frame is newer than t. The oldest one can be behind the
// current batch, because a replaced frame is newer than its place in the queue.
func (c *Conn) limitWriteLocked(t time.Duration) {
	age := c.reg.opts.MaxQueueAge
	if age <= 0 || c.end != nil {
		return
	}
	oldest := t
	for _, e := range c.queue {
		oldest = min(oldest, e.frame.at)
	}
	_ = c.sock.SetWriteDeadline(wallTime(oldest + age))
}

// wrote takes the result of a write. The kernel has accepted n bytes.
func (c *Conn) wrote(n int64, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := now()
	c.reg.sentBytes.Add(n)
	var cut *Frame // the kernel has only the first cutAt bytes of it
	var cutAt int64
	sent, oldest := 0, t
	for _, e := range c.queue[:c.inWrite] {
		size := int64(len(e.frame.data))
		if n > 0 && n < size {
			cut, cutAt, n = e.frame, n, 0
			continue
		}
		e.frame.done()
		if n >= size {
			n -= size
			sent++
			oldest = min(oldest, e.frame.at)
		}
	}
	if sent > 0 {
		c.reg.sentMessages.Add(int64(sent))
		c.reg.sendDelay.Observe(t-oldest, sent)
	}
	c.queue = slices.Delete(c.queue, 0, c.inWrite)
	c.inWrite = 0

	switch {
	case err == nil:
	case c.end == nil && errors.Is(err, os.ErrDeadlineExceeded):
		c.reg.slowAge.Add(1)
		c.slowLocked()
		c.end.cut, c.end.cutAt = cut, cutAt
	default: // the client is gone, or it had its second after the end
		c.dropLocked()
		c.endLocked(nil)
		c.end.closeFrame = nil
		if cut != nil {
			cut.done()
		}
	}
}

// hangUp sends the close frame, waits for the answer and closes the socket.
func (c *Conn) hangUp(alarm *alarm) {
	c.mu.Lock()
	defer c.mu.Unlock()
	finished := false // both sides have sent a close frame
	if c.end.closeFrame != nil {
		last := net.Buffers{c.end.closeFrame}
		if f := c.end.cut; f != nil {
			defer f.done()
			last = net.Buffers{f.data[c.end.cutAt:], c.end.closeFrame}
		}
		c.mu.Unlock()
		_, err := last.WriteTo(c.sock)
		c.mu.Lock()
		for err == nil && !c.readDone && now() < c.end.deadline {
			c.mu.Unlock()
			alarm.wait(c.wake, c.end.deadline)
			c.mu.Lock()
		}
		finished = err == nil && c.answered
	}
	if s, ok := c.sock.(interface{ SetLinger(int) error }); ok && !finished {
		// Otherwise the kernel keeps the unsent data of a dead client.
		_ = s.SetLinger(0)
	}
	_ = c.sock.Close()
}

// alarm is the only timer of a connection.
type alarm struct {
	timer *time.Timer
	at    time.Duration // when it goes off
}

// wait returns when wake has a token, or at the time until. It can also return
// earlier: an alarm that is set for an earlier time stays, because setting it
// twice for each write costs more than looking once too often.
func (a *alarm) wait(wake <-chan struct{}, until time.Duration) {
	if t := now(); until < a.at || a.at <= t {
		a.timer.Reset(until - t)
		a.at = until
	}
	select {
	case <-wake:
	case <-a.timer.C:
	}
}

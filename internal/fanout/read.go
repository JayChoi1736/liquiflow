package fanout

import (
	"bufio"
	"errors"
	"io"
	"os"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/gobwas/ws"
)

const (
	readBuffer   = 512         // bytes for each connection
	maxMessage   = 64 << 10    // bytes of one message from a client
	smallMessage = 512         // bytes up to which a message does not count against the request memory
	longMessage  = time.Minute // for a client to send a message above smallMessage
)

// reader is the state of the reader goroutine of a connection.
type reader struct {
	conn    *Conn
	src     *bufio.Reader
	state   ws.State
	rate    window
	msg     []byte // the fragments of the current message
	release func() // gives back the request memory of msg; nil if it needs none
}

// readLoop runs on the reader goroutine until the client closes the
// connection or the socket is closed.
func (c *Conn) readLoop(src io.Reader) {
	r := reader{conn: c, src: bufio.NewReaderSize(src, readBuffer), state: ws.StateServerSide}
	answer, err := r.run()
	r.reset()
	if errors.Is(err, os.ErrDeadlineExceeded) {
		c.Close(ws.StatusPolicyViolation, "message was not completed in time")
		_, _ = io.Copy(io.Discard, r.src) // the client has until the deadline of the end to read the close frame
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.readDone, c.answered = true, err == nil
	if c.answered && c.end == nil {
		c.dropLocked() // the client does not want any more data
	}
	c.endLocked(answer)
	c.signal()
}

// run handles frames until the client sends a close frame. It returns the
// answer to that frame, or an error if there was none.
func (r *reader) run() (answer []byte, err error) {
	for {
		h, err := ws.ReadHeader(r.src)
		if err == nil {
			err = ws.CheckHeader(h, r.state)
		} else if err != ws.ErrHeaderLengthMSB {
			return nil, err
		}
		if err != nil {
			// What follows cannot be parsed. The client gets the close frame
			// only if the socket has no unread data at the end.
			r.conn.Close(ws.StatusProtocolError, err.Error())
			_, _ = io.Copy(io.Discard, r.src)
			return nil, err
		}
		if h.OpCode == ws.OpClose {
			payload, err := r.payload(h, nil)
			if err != nil {
				return nil, err
			}
			return closeAnswer(payload), nil
		}
		if h.OpCode.IsData() {
			r.state = ws.StateServerSide
			if !h.Fin {
				r.state = r.state.Set(ws.StateFragmented)
			}
		}
		if !r.allowed(h) {
			r.reset()
			if _, err := io.CopyN(io.Discard, r.src, h.Length); err != nil {
				return nil, err
			}
			continue
		}
		if err := r.handle(h); err != nil {
			return nil, err
		}
	}
}

// allowed closes the connection if the client passes a limit. It returns false
// if the connection ends, and then the payload is only skipped.
func (r *reader) allowed(h ws.Header) bool {
	// Fragments do not count, except for empty ones, which maxMessage does not
	// stop. The last fragment may be empty, because some clients always send it.
	if h.OpCode != ws.OpContinuation || h.Length == 0 && !h.Fin {
		t := now()
		if r.rate.wait(t, time.Second, r.conn.opts.MaxMessages) > 0 {
			r.conn.Close(ws.StatusPolicyViolation, "too many messages")
		}
		r.rate.add(t, time.Second)
	}
	switch {
	case h.OpCode == ws.OpBinary:
		r.conn.Close(ws.StatusUnsupportedData, "only text messages are accepted")
	case h.OpCode.IsData() && h.Length > int64(maxMessage-len(r.msg)):
		r.conn.Close(ws.StatusMessageTooBig, "message is longer than 64 KiB")
	}
	return !r.conn.ending()
}

func (r *reader) handle(h ws.Header) error {
	if h.OpCode.IsControl() {
		payload, err := r.payload(h, nil)
		if err != nil {
			return err
		}
		if h.OpCode == ws.OpPong {
			r.conn.pong(payload)
		} else {
			_ = r.conn.Send(newFrame(ws.NewPongFrame(payload))) // without memory the client gets no pong
		}
		return nil
	}

	if size := len(r.msg) + int(h.Length); size > smallMessage && r.release == nil {
		if !h.Fin {
			size = maxMessage // the length of the other fragments is unknown
		}
		r.reserve(size)
	}
	msg, err := r.payload(h, r.msg)
	if err != nil {
		return err
	}
	r.msg = msg
	if !h.Fin {
		return nil
	}
	if !utf8.Valid(msg) {
		r.conn.Close(ws.StatusInvalidFramePayloadData, "text is not valid UTF-8")
	} else if r.conn.opts.OnText != nil {
		r.conn.opts.OnText(r.conn, msg)
	}
	r.reset()
	return nil
}

// payload reads the payload of a frame and appends it to dst.
func (r *reader) payload(h ws.Header, dst []byte) ([]byte, error) {
	n := len(dst)
	dst = slices.Grow(dst, int(h.Length))[:n+int(h.Length)]
	if _, err := io.ReadFull(r.src, dst[n:]); err != nil {
		return nil, err
	}
	ws.Cipher(dst[n:], h.Mask, 0)
	return dst, nil
}

// reserve waits until the request memory has room for a message of n bytes, or
// until the connection ends, and prepares msg for it. From then on the client
// has limited time to send the message, because others may need the room.
func (r *reader) reserve(n int) {
	c := r.conn
	for !c.ending() {
		if release, ok := c.reg.opts.RequestMemory.Reserve(n); ok {
			r.release = release
			r.msg = append(make([]byte, 0, n), r.msg...)
			c.limitRead(wallTime(now() + longMessage))
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// reset forgets the current message.
func (r *reader) reset() {
	r.msg = nil
	if r.release != nil {
		r.release()
		r.release = nil
		r.conn.limitRead(time.Time{})
	}
}

// limitRead sets the read deadline, unless the connection ends and has one.
func (c *Conn) limitRead(deadline time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.end == nil {
		_ = c.sock.SetReadDeadline(deadline)
	}
}

// closeAnswer returns the reply to a close frame: the same code, or 1002 if
// the client may not send that code.
func closeAnswer(payload []byte) []byte {
	if len(payload) == 0 {
		return ws.CompiledClose
	}
	code, reason := ws.ParseCloseFrameData(payload)
	if ws.CheckCloseFrameData(code, reason) != nil {
		code = ws.StatusProtocolError
	}
	return closeFrame(code, "")
}

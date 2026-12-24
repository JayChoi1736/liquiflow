package fanout

import (
	"time"

	"github.com/gobwas/ws"
)

// Variant is one encoding of a stream, for example JSON or SBE. The caller
// defines what each value means.
type Variant uint8

// Frame is a complete WebSocket frame and the time of its publication. It is
// never modified, so any number of connections can share it.
type Frame struct {
	data    []byte
	at      time.Duration // when it was published, on the clock of now
	release func()        // gives back the request memory of a reply; nil for shared frames
}

// NewFrame returns a frame that is published now. It copies payload.
func NewFrame(binary bool, payload []byte) *Frame {
	op := ws.OpText
	if binary {
		op = ws.OpBinary
	}
	return newFrame(ws.NewFrame(op, true, payload))
}

func newFrame(f ws.Frame) *Frame {
	return &Frame{data: ws.MustCompileFrame(f), at: now()}
}

// closeFrame cuts reason to the length that a control frame can hold.
func closeFrame(code ws.StatusCode, reason string) []byte {
	reason = reason[:min(len(reason), ws.MaxControlFramePayloadSize-2)]
	return ws.MustCompileFrame(ws.NewCloseFrame(ws.NewCloseFrameBody(code, reason)))
}

var clockStart = time.Now()

// now is the monotonic clock of this package.
func now() time.Duration { return time.Since(clockStart) }

// wallTime converts a time on the clock of now for a socket deadline.
func wallTime(t time.Duration) time.Time { return clockStart.Add(t) }

// done says that a connection does not need the frame any more.
func (f *Frame) done() {
	if f.release != nil {
		f.release()
	}
}

//go:build unix

// Package fanouttest measures what a server spends on WebSocket connections
// whose clients are in the same process.
package fanouttest

import (
	"cmp"
	"net"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/gobwas/ws"
)

// Client is a client without a Go connection and without a goroutine, so a
// measurement contains almost only the server's side.
type Client struct {
	testing.TB
	fd int
	// Close closes the socket without a close frame.
	Close func()
}

// Dial opens a WebSocket connection to a path of the server at addr.
func Dial(t testing.TB, addr, path string) *Client {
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
	c := &Client{TB: t, fd: fd, Close: sync.OnceFunc(func() { _ = syscall.Close(fd) })}
	t.Cleanup(c.Close)
	if err := syscall.SetNonblock(fd, false); err != nil {
		t.Fatal(err)
	}
	c.write([]byte("GET " + path + " HTTP/1.1\r\nHost: test\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n" +
		"Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"))
	if answer := string(c.Read(12)); answer != "HTTP/1.1 101" {
		t.Fatalf("handshake: %q", answer)
	}
	for tail := ""; !strings.HasSuffix(tail, "\r\n\r\n"); {
		tail += string(c.Read(1))
	}
	return c
}

// Send sends a text message or a control frame.
func (c *Client) Send(op ws.OpCode, payload string) {
	c.write(ws.MustCompileFrame(ws.MaskFrame(ws.NewFrame(op, true, []byte(payload)))))
}

func (c *Client) write(b []byte) {
	for len(b) > 0 {
		n, err := syscall.Write(c.fd, b)
		if err != nil && err != syscall.EINTR {
			c.Fatalf("client write: %v", err)
		}
		b = b[max(n, 0):]
	}
}

// Read returns the next n bytes, which begin with the header of a frame.
func (c *Client) Read(n int) []byte {
	b := make([]byte, n)
	c.ReadInto(b)
	return b
}

// ReadInto is Read without an allocation.
func (c *Client) ReadInto(b []byte) {
	for got := 0; got < len(b); {
		n, err := syscall.Read(c.fd, b[got:])
		if err == syscall.EINTR {
			continue
		}
		if err != nil || n <= 0 {
			c.Fatalf("client read %d, %v", n, err)
		}
		got += n
	}
}

// Settle sends a ping and reads until its pong. The server sends the pong after
// everything that it had for the client.
func (c *Client) Settle() {
	c.Send(ws.OpPing, "")
	for {
		h, err := ws.ReadHeader(reader{c})
		if err != nil {
			c.Fatal(err)
		}
		c.Read(int(h.Length))
		if h.OpCode == ws.OpPong {
			return
		}
	}
}

type reader struct{ *Client }

func (r reader) Read(b []byte) (int, error) {
	r.ReadInto(b)
	return len(b), nil
}

// Memory is the memory of the Go runtime in bytes.
type Memory struct{ Heap, Stack float64 }

// LiveMemory returns what is in use after a garbage collection.
func LiveMemory() Memory {
	runtime.GC()
	runtime.GC() // empties the sync.Pool victim caches
	return UsedMemory()
}

// UsedMemory returns what is in use now, with garbage and with the full stacks
// of goroutines that have just worked.
func UsedMemory() Memory {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return Memory{float64(m.HeapAlloc), float64(m.StackInuse)}
}

// PerConn returns what each of n connections has added to before.
func (m Memory) PerConn(before Memory, n int) Memory {
	return Memory{(m.Heap - before.Heap) / float64(n), (m.Stack - before.Stack) / float64(n)}
}

// CPUTime returns the CPU time of this process in nanoseconds.
func CPUTime(t testing.TB) int64 {
	var u syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &u); err != nil {
		t.Fatal(err)
	}
	return u.Utime.Nano() + u.Stime.Nano()
}

// Median returns the middle value. A benchmark reports the median round,
// because one round can be interrupted by other work, and one can profit from
// work that the round before has already done.
func Median[T cmp.Ordered](rounds []T) T {
	rounds = slices.Sorted(slices.Values(rounds))
	return rounds[len(rounds)/2]
}

package feed

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Mock tokens only; no real secret is used anywhere in these tests.
var (
	mockToken = "mock-engine-token-" + strings.Repeat("a", 32)
	wrongTok  = "mock-engine-token-" + strings.Repeat("b", 32)
)

func writeTokenFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "engine.token")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// fakeEngine accepts one connection, reads the handshake line when expected,
// and answers like liquiflow-engine: hello on success, an error line on
// failure.
func fakeEngine(t *testing.T, network, addr string, wantAuth bool) (net.Listener, <-chan string) {
	t.Helper()
	ln, err := net.Listen(network, addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	got := make(chan string, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		line := ""
		if wantAuth {
			line, _ = bufio.NewReader(conn).ReadString('\n')
		}
		got <- line
		if wantAuth && line != "AUTH "+mockToken+"\n" {
			io.WriteString(conn, `{"type":"error","error":"authentication failed"}`+"\n")
			return
		}
		io.WriteString(conn, `{"seq":1,"type":"hello","symbols":["A"]}`+"\n"+`{"seq":2,"type":"trade","sym":"A"}`+"\n")
	}()
	return ln, got
}

func TestDialAuthenticatesAndKeepsFirstLine(t *testing.T) {
	ln, got := fakeEngine(t, "tcp", "127.0.0.1:0", true)
	conn, stream, err := Dial(context.Background(), ln.Addr().String(), writeTokenFile(t, "# rotated 2026-12\n"+mockToken+"\n"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if line := <-got; line != "AUTH "+mockToken+"\n" {
		t.Fatalf("handshake = %q", line)
	}
	var types []string
	err = Read(context.Background(), stream, func(ev Event) { types = append(types, ev.Type) })
	if err != nil || strings.Join(types, ",") != "hello,trade" {
		t.Fatalf("events = %v, err = %v", types, err)
	}
}

func TestDialReportsRejection(t *testing.T) {
	check := func(t *testing.T, err error, want string) {
		t.Helper()
		var authErr *AuthError
		if !errors.As(err, &authErr) || authErr.Reason != want {
			t.Fatalf("err = %v, want *AuthError %q", err, want)
		}
	}
	t.Run("wrong token", func(t *testing.T) {
		ln, _ := fakeEngine(t, "tcp", "127.0.0.1:0", true)
		_, _, err := Dial(context.Background(), ln.Addr().String(), writeTokenFile(t, wrongTok+"\n"))
		check(t, err, "authentication failed")
	})
	t.Run("no token file", func(t *testing.T) {
		ln := fakeEngineTimingOut(t)
		_, _, err := Dial(context.Background(), ln.Addr().String(), "")
		check(t, err, "authentication timeout")
	})
}

// fakeEngineTimingOut answers like the engine once a client has sent no
// handshake within its timeout.
func fakeEngineTimingOut(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		io.WriteString(conn, `{"type":"error","error":"authentication timeout"}`+"\n")
	}()
	return ln
}

func TestDialUnixSendsNoToken(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "e.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	received := make(chan int, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		io.WriteString(conn, `{"seq":1,"type":"hello"}`+"\n")
		conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		n, _ := conn.Read(make([]byte, 64))
		received <- n
	}()
	conn, _, err := Dial(context.Background(), "unix:"+sock, writeTokenFile(t, mockToken+"\n"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if n := <-received; n != 0 {
		t.Fatalf("engine received %d bytes over a Unix socket; want no token sent", n)
	}
}

func TestRemoteRefusedCallsNoHooks(t *testing.T) {
	ln, _ := fakeEngine(t, "tcp", "127.0.0.1:0", true)
	var hooks atomic.Int32
	r := &Remote{
		Addr:         ln.Addr().String(),
		TokenFile:    writeTokenFile(t, wrongTok+"\n"),
		OnConnect:    func() { hooks.Add(1) },
		OnDisconnect: func() { hooks.Add(1) },
	}
	connected, err := r.runOnce(context.Background(), func(Event) { t.Error("event emitted after refusal") })
	var authErr *AuthError
	if connected || !errors.As(err, &authErr) {
		t.Fatalf("connected=%v err=%v", connected, err)
	}
	if hooks.Load() != 0 {
		t.Fatalf("hooks called %d times on a refused connection", hooks.Load())
	}
}

func TestReadToken(t *testing.T) {
	cases := []struct {
		content, want, err string
	}{
		{"\n# comment\r\n" + mockToken + "\r\n" + wrongTok + "\n", mockToken, ""},
		{mockToken, mockToken, ""},
		{"", "", "no token"},
		{"short\n", "", "line 1"},
		{" " + mockToken + "\n", "", "line 1"},
		{strings.Repeat("x", 257), "", "line 1"},
	}
	for _, c := range cases {
		got, err := ReadToken(writeTokenFile(t, c.content))
		if got != c.want || (c.err == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), c.err)) {
			t.Errorf("ReadToken(%.20q) = %q, %v; want %q, %q", c.content, got, err, c.want, c.err)
		}
		if err != nil && strings.Contains(err.Error(), mockToken) {
			t.Errorf("error leaks the token: %v", err)
		}
	}
	if _, err := ReadToken(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Error("missing file: want error")
	}
}

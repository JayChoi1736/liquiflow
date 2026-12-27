package server

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/hub"
)

type shutdownArchive struct {
	opened chan *shutdownReader
}

func (a shutdownArchive) Open(context.Context, string, uint64) (ArchiveReader, error) {
	r := &shutdownReader{started: make(chan struct{}, 1), closed: make(chan struct{})}
	a.opened <- r
	return r, nil
}

type shutdownReader struct {
	started chan struct{}
	closed  chan struct{}
}

func (r *shutdownReader) Next(ctx context.Context) (feed.Event, error) {
	select {
	case r.started <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return feed.Event{}, ctx.Err()
}

func (r *shutdownReader) Close() { close(r.closed) }

func awaitShutdown(t *testing.T, ctx context.Context, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-ctx.Done():
		t.Fatalf("waiting for %s: %v", what, ctx.Err())
	}
}

func TestV1Shutdown(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	h := hub.NewWithJournal(16, 1, 1<<20)
	publishReplay(t, h, heartbeatHello)
	for seq := 2; seq <= 4; seq++ {
		publishReplay(t, h, heartbeatTrade(seq))
	}
	archive := shutdownArchive{opened: make(chan *shutdownReader, 2)}
	s := &Server{Hub: h, Archive: archive}
	httpSrv := httptest.NewServer(s.Handler())
	defer httpSrv.Close()
	get := func(path string, want int) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, httpSrv.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := httpSrv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { resp.Body.Close() })
		if resp.StatusCode != want {
			t.Fatalf("GET %s: HTTP %d, want %d", path, resp.StatusCode, want)
		}
		return resp
	}
	const query = "?epoch=e1&after=1"
	live := dialHeartbeatPeer(t, ctx, httpSrv.URL+"/v1/ws", nil)
	defer live.CloseNow()
	readHeartbeatText(t, ctx, live, heartbeatHello)
	replay := dialHeartbeatPeer(t, ctx, httpSrv.URL+"/v1/ws"+query, nil)
	defer replay.CloseNow()
	liveSSE := bufio.NewReader(get("/v1/stream", http.StatusOK).Body)
	if line, err := liveSSE.ReadString('\n'); line != "event: hello\n" || err != nil {
		t.Fatalf("live SSE started with %q (%v)", line, err)
	}
	replaySSE := get("/v1/replay"+query, http.StatusOK).Body
	readers := make([]*shutdownReader, 0, 2)
	for range 2 {
		select {
		case r := <-archive.opened:
			awaitShutdown(t, ctx, r.started, "archive replay to start")
			readers = append(readers, r)
		case <-ctx.Done():
			t.Fatal("archive replay did not open")
		}
	}

	s.StopAcceptingStreams()
	for _, path := range []string{"/v1/stream", "/v1/replay" + query} {
		get(path, http.StatusServiceUnavailable).Body.Close()
	}
	conn, resp, err := websocket.Dial(ctx, httpSrv.URL+"/v1/ws", nil)
	if conn != nil {
		conn.CloseNow()
	}
	if err == nil || resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("new WebSocket during shutdown: response %v, error %v", resp, err)
	}
	get("/healthz", http.StatusOK).Body.Close()
	publishReplay(t, h, heartbeatTrade(5))
	readHeartbeatText(t, ctx, live, heartbeatTrade(5))

	cutoff, force := context.WithCancel(ctx)
	defer force()
	done := s.CloseStreams(cutoff)
	for _, c := range []*websocket.Conn{live, replay} {
		_, _, err := c.Read(ctx)
		var ce websocket.CloseError
		if !errors.As(err, &ce) || ce.Code != 1001 || ce.Reason != "shutdown" {
			t.Fatalf("WebSocket ended with %v, want 1001 shutdown", err)
		}
	}
	for _, body := range []io.Reader{liveSSE, replaySSE} {
		data, err := io.ReadAll(body)
		if err != nil || strings.Contains(string(data), "event: error") {
			t.Fatalf("SSE did not end at clean EOF: %q (%v)", data, err)
		}
	}
	awaitShutdown(t, ctx, done, "stream handlers to return")
	for _, r := range readers {
		awaitShutdown(t, ctx, r.closed, "archive reader to close")
	}
	if got := h.Stats().Subscribers; got != 0 {
		t.Fatalf("subscribers after shutdown: %d", got)
	}
	if inUse, _ := slots(t, s); inUse != 0 {
		t.Fatalf("archive slots in use after shutdown: %d", inUse)
	}
}

func TestV1ShutdownUnresponsiveWebSocket(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	s := &Server{Hub: hub.New(16), WaitReady: true}
	httpSrv := httptest.NewServer(s.Handler())
	defer httpSrv.Close()
	peer := dialHeartbeatPeer(t, ctx, httpSrv.URL+"/v1/ws", nil)
	defer peer.CloseNow()

	cutoff, force := context.WithTimeout(ctx, 200*time.Millisecond)
	defer force()
	awaitShutdown(t, ctx, s.CloseStreams(cutoff), "unresponsive WebSocket handler to return")
}

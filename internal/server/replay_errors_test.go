package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
)

func replayErrorFixture(t *testing.T) (*Server, func(int)) {
	t.Helper()
	h := hub.NewWithJournal(1, 1, 1<<20)
	a := &memArchive{}
	publish := func(line string) {
		ev := logEvent(t, line)
		a.add(ev)
		h.Publish(ev)
	}
	publish(heartbeatHello)
	for seq := 2; seq <= 4; seq++ {
		publish(heartbeatTrade(seq))
	}
	return &Server{Hub: h, Archive: a}, func(seq int) { publish(heartbeatTrade(seq)) }
}

type faultyReplayArchive struct {
	Archive
	opened atomic.Bool
	fault  *faultyReplayReader
}

func (a *faultyReplayArchive) Open(ctx context.Context, epoch string, after uint64) (ArchiveReader, error) {
	r, err := a.Archive.Open(ctx, epoch, after)
	if err == nil && !a.opened.Swap(true) {
		a.fault.ArchiveReader = r
		return a.fault, nil
	}
	return r, err
}

type faultyReplayReader struct {
	ArchiveReader
	beforeFailure int
	event         feed.Event
	err           error
	closed        chan struct{}
}

func (r *faultyReplayReader) Next(ctx context.Context) (feed.Event, error) {
	if r.beforeFailure > 0 {
		r.beforeFailure--
		return r.ArchiveReader.Next(ctx)
	}
	return r.event, r.err
}
func (r *faultyReplayReader) Close() {
	r.ArchiveReader.Close()
	close(r.closed)
}

func TestArchiveReplayErrorSignals(t *testing.T) {
	cases := []struct {
		name, event string
		err         error
		code        websocket.StatusCode
		reason      string
		receive     int
	}{
		{"temporary read error", "", errors.New("broker unavailable"), 1013, "replay interrupted", 1},
		{"read timeout", "", fmt.Errorf("read request: %w", context.DeadlineExceeded), 1013, "replay interrupted", 0},
		{"epoch change", `{"epoch":"e2","seq":1,"type":"hello","symbols":["A"]}`, nil, 4409, "snapshot required", 0},
		{"unfiltered sequence gap", `{"epoch":"e1","seq":3,"type":"heartbeat"}`, nil, 4409, "snapshot required", 0},
		{"retention overtook reader", "", fmt.Errorf("fetch offset: %w", kafkalog.ErrNotRetained), 4409, "snapshot required", 0},
	}
	const query = "epoch=e1&after=1&types=trade"
	for _, tc := range cases {
		for _, protocol := range []string{"WS", "SSE"} {
			t.Run(protocol+"/"+tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				s, publish := replayErrorFixture(t)
				fault := &faultyReplayReader{beforeFailure: tc.receive, err: tc.err, closed: make(chan struct{})}
				if tc.event != "" {
					fault.event = logEvent(t, tc.event)
				}
				s.Archive = &faultyReplayArchive{Archive: s.Archive, fault: fault}
				url, ended := startHeartbeatServer(t, s)
				if protocol == "WS" {
					conn := dialHeartbeatPeer(t, ctx, url+"?"+query, nil)
					for seq := 2; seq < 2+tc.receive; seq++ {
						readHeartbeatText(t, ctx, conn, heartbeatTrade(seq))
					}
					wantReplayClose(t, ctx, conn, tc.code, tc.reason)
				} else {
					req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(url, "/v1/ws")+"/v1/replay?"+query, nil)
					if err != nil {
						t.Fatal(err)
					}
					resp, err := http.DefaultClient.Do(req)
					if err != nil {
						t.Fatal(err)
					}
					defer resp.Body.Close()
					body, err := io.ReadAll(resp.Body)
					want := fmt.Sprintf("event: error\ndata: {\"code\":%d,\"error\":%q}\n\n", tc.code, tc.reason)
					if tc.receive == 1 {
						want = fmt.Sprintf("event: trade\nid: 2\ndata: %s\n\n", heartbeatTrade(2)) + want
					}
					if resp.StatusCode != 200 || err != nil || string(body) != want {
						t.Fatalf("SSE %d body %q (%v), want 200 and %q", resp.StatusCode, body, err, want)
					}
				}
				waitHeartbeatHandler(t, ctx, ended, query)
				awaitShutdown(t, ctx, fault.closed, "failed archive reader to close")
				assertReplayResourcesFree(t, s)

				if protocol == "WS" && tc.code == 1013 {
					resumeQuery := fmt.Sprintf("epoch=e1&after=%d&types=trade", 1+tc.receive)
					conn := dialHeartbeatPeer(t, ctx, url+"?"+resumeQuery, nil)
					for seq := 2 + tc.receive; seq <= 4; seq++ {
						readHeartbeatText(t, ctx, conn, heartbeatTrade(seq))
					}
					waitForReplayHandover(t, ctx, s)
					publish(5)
					readHeartbeatText(t, ctx, conn, heartbeatTrade(5))
					_ = conn.CloseNow()
					waitHeartbeatHandler(t, ctx, ended, resumeQuery)
					assertReplayResourcesFree(t, s)
				}
			})
		}
	}
}

func waitForReplayHandover(t *testing.T, ctx context.Context, s *Server) {
	t.Helper()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for s.Hub.Stats().Subscribers != 1 || len(s.archiveSlots()) != 0 {
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatalf("waiting for replay to hand over to live delivery: %v", ctx.Err())
		}
	}
}

type pausedWriterListener struct {
	net.Listener
	pause, writing, resume chan struct{}
	peer                   string // empty pauses every peer; set before closing pause
}

func (l *pausedWriterListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &pausedWriterConn{Conn: c, listener: l}, nil
}

type pausedWriterConn struct {
	net.Conn
	listener *pausedWriterListener
}

func (c *pausedWriterConn) Write(p []byte) (int, error) {
	l := c.listener
	select {
	case <-l.pause:
		if l.peer != "" && c.RemoteAddr().String() != l.peer {
			break
		}
		select {
		case l.writing <- struct{}{}:
		default:
		}
		<-l.resume
	default:
	}
	return c.Conn.Write(p)
}

func TestWSReplaySlowConsumerResumesAtLastEvent(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s, publish := replayErrorFixture(t)
	handler := s.Handler()
	ended := make(chan string, 2)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(w, r)
		ended <- r.URL.RawQuery
	}))
	l := &pausedWriterListener{Listener: srv.Listener, pause: make(chan struct{}), writing: make(chan struct{}, 1), resume: make(chan struct{})}
	srv.Listener = l
	srv.Start()
	t.Cleanup(srv.Close)
	resume := sync.OnceFunc(func() { close(l.resume) })
	defer resume()

	const query = "epoch=e1&after=1"
	conn := dialHeartbeatPeer(t, ctx, srv.URL+"/v1/ws?"+query, nil)
	for seq := 2; seq <= 4; seq++ {
		readHeartbeatText(t, ctx, conn, heartbeatTrade(seq))
	}
	waitForReplayHandover(t, ctx, s)
	close(l.pause)
	publish(5)
	awaitShutdown(t, ctx, l.writing, "live WebSocket write to pause")
	publish(6) // fills the one-event subscriber queue
	publish(7) // drops the slow subscriber
	publish(8)
	resume()
	readHeartbeatText(t, ctx, conn, heartbeatTrade(5))
	readHeartbeatText(t, ctx, conn, heartbeatTrade(6))
	wantReplayClose(t, ctx, conn, 1013, "slow consumer")
	waitHeartbeatHandler(t, ctx, ended, query)
	assertReplayResourcesFree(t, s)

	const resumeQuery = "epoch=e1&after=6"
	resumed := dialHeartbeatPeer(t, ctx, srv.URL+"/v1/ws?"+resumeQuery, nil)
	for seq := 7; seq <= 8; seq++ {
		readHeartbeatText(t, ctx, resumed, heartbeatTrade(seq))
	}
	waitForReplayHandover(t, ctx, s)
	publish(9)
	readHeartbeatText(t, ctx, resumed, heartbeatTrade(9))
	_ = resumed.CloseNow()
	waitHeartbeatHandler(t, ctx, ended, resumeQuery)
	assertReplayResourcesFree(t, s)
}

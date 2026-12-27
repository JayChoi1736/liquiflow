package server

import (
	"context"
	"crypto/rand"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/hub"
)

func startHeartbeatServer(t *testing.T, s *Server) (string, <-chan string) {
	t.Helper()
	ended := make(chan string, 2)
	handler := s.Handler()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(w, r)
		ended <- r.URL.RawQuery
	}))
	t.Cleanup(srv.Close)
	return srv.URL + "/v1/ws", ended
}

func dialHeartbeatPeer(t *testing.T, ctx context.Context, url string, opts *websocket.DialOptions) *websocket.Conn {
	t.Helper()
	conn, _, err := websocket.Dial(ctx, url, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.CloseNow() })
	return conn
}

func heartbeatTrade(seq int) string {
	return fmt.Sprintf(`{"epoch":"e1","seq":%d,"type":"trade","sym":"A"}`, seq)
}

func readHeartbeatText(t *testing.T, ctx context.Context, conn *websocket.Conn, want string) {
	t.Helper()
	typ, msg, err := conn.Read(ctx)
	if err != nil || typ != websocket.MessageText || string(msg) != want {
		t.Fatalf("read %v %q (%v), want text %q", typ, msg, err, want)
	}
}

func waitHeartbeatHandler(t *testing.T, ctx context.Context, ended <-chan string, query string) {
	t.Helper()
	select {
	case got := <-ended:
		if got != query {
			t.Fatalf("handler for %q ended, want %q", got, query)
		}
	case <-ctx.Done():
		t.Fatalf("handler for %q did not end: %v", query, ctx.Err())
	}
}

const heartbeatHello = `{"epoch":"e1","seq":1,"type":"hello","symbols":["A"]}`

func TestWSHeartbeatKeepsTradesMovingWhilePongIsPending(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	h := hub.New(16)
	h.Publish(logEvent(t, heartbeatHello))
	url, ended := startHeartbeatServer(t, &Server{Hub: h, Heartbeat: 20 * time.Millisecond})
	var wire net.Conn
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
		wire = info.Conn
	}})
	var pingAt time.Time
	var payload []byte
	laterPing := false
	conn := dialHeartbeatPeer(t, ctx, url, &websocket.DialOptions{
		OnPingReceived: func(_ context.Context, data []byte) bool {
			if pingAt.IsZero() {
				pingAt = time.Now()
				payload = append([]byte(nil), data...)
				h.Publish(logEvent(t, heartbeatTrade(2)))
				h.Publish(logEvent(t, heartbeatTrade(3)))
				return false
			}
			if !laterPing {
				laterPing = true
				h.Publish(logEvent(t, heartbeatTrade(4)))
			}
			return true
		},
	})
	readHeartbeatText(t, ctx, conn, heartbeatHello)
	readHeartbeatText(t, ctx, conn, heartbeatTrade(2))
	readHeartbeatText(t, ctx, conn, heartbeatTrade(3))
	if pingAt.IsZero() || laterPing {
		t.Fatal("trades were not delivered while the first ping was pending")
	}

	// Hold the first pong for at least 250 ms. Read is idle here, so this is
	// the only client write. The test asserts order, not scheduler latency.
	time.Sleep(time.Until(pingAt.Add(250 * time.Millisecond)))
	pong := []byte{0x8a, 0x80 | byte(len(payload)), 0, 0, 0, 0}
	rand.Read(pong[2:6])
	for i, b := range payload {
		pong = append(pong, b^pong[2+i%4])
	}
	if _, err := wire.Write(pong); err != nil {
		t.Fatal(err)
	}
	readHeartbeatText(t, ctx, conn, heartbeatTrade(4))
	conn.CloseNow()
	waitHeartbeatHandler(t, ctx, ended, "")
	if n := h.Stats().Subscribers; n != 0 {
		t.Fatalf("%d subscribers remain after disconnect", n)
	}
}

func TestWSHeartbeatClosesOnlyThePeerMissingPong(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 16*time.Second)
	defer cancel()
	h := hub.New(16)
	h.Publish(logEvent(t, heartbeatHello))
	url, ended := startHeartbeatServer(t, &Server{Hub: h, Heartbeat: 50 * time.Millisecond})
	healthy := dialHeartbeatPeer(t, ctx, url, nil)
	readHeartbeatText(t, ctx, healthy, heartbeatHello)
	const unresponsiveQuery = "symbols=A"
	var pingAt time.Time
	bad := dialHeartbeatPeer(t, ctx, url+"?"+unresponsiveQuery, &websocket.DialOptions{
		OnPingReceived: func(context.Context, []byte) bool {
			if pingAt.IsZero() {
				pingAt = time.Now()
			}
			return false
		},
	})
	readHeartbeatText(t, ctx, bad, heartbeatHello)

	// A healthy peer must keep reading to answer pings while its neighbor times out.
	var healthyMsg []byte
	var healthyErr error
	healthyRead := make(chan struct{})
	go func() {
		defer close(healthyRead)
		_, healthyMsg, healthyErr = healthy.Read(ctx)
	}()
	_, _, err := bad.Read(ctx)
	if err == nil || ctx.Err() != nil || pingAt.IsZero() || time.Since(pingAt) < 9*time.Second {
		t.Fatalf("peer did not wait for the pong timeout and then close: read=%v, context=%v, ping=%v", err, ctx.Err(), pingAt)
	}
	waitHeartbeatHandler(t, ctx, ended, unresponsiveQuery)
	if n := h.Stats().Subscribers; n != 1 {
		t.Fatalf("%d subscribers remain after pong timeout, want the healthy peer only", n)
	}
	h.Publish(logEvent(t, heartbeatTrade(2)))
	<-healthyRead
	if healthyErr != nil || string(healthyMsg) != heartbeatTrade(2) {
		t.Fatalf("healthy peer stopped receiving trades: %q (%v)", healthyMsg, healthyErr)
	}
	healthy.CloseNow()
	waitHeartbeatHandler(t, ctx, ended, "")
}

type waitingHeartbeatArchive struct {
	started chan struct{}
	closed  chan struct{}
}

func (a *waitingHeartbeatArchive) Open(context.Context, string, uint64) (ArchiveReader, error) {
	return a, nil
}

func (a *waitingHeartbeatArchive) Next(ctx context.Context) (feed.Event, error) {
	select {
	case <-a.started:
	default:
		close(a.started)
	}
	<-ctx.Done()
	return feed.Event{}, ctx.Err()
}

func (a *waitingHeartbeatArchive) Close() { close(a.closed) }

func TestWSHeartbeatDuringWaitingArchiveReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	h := hub.NewWithJournal(16, 1, 1<<20)
	h.Publish(logEvent(t, heartbeatHello))
	for seq := 2; seq <= 4; seq++ {
		h.Publish(logEvent(t, heartbeatTrade(seq)))
	}
	archive := &waitingHeartbeatArchive{started: make(chan struct{}), closed: make(chan struct{})}
	s := &Server{Hub: h, Archive: archive, Heartbeat: 20 * time.Millisecond}
	url, ended := startHeartbeatServer(t, s)
	const query = "epoch=e1&after=1"
	pings := make(chan struct{}, 2)
	conn := dialHeartbeatPeer(t, ctx, url+"?"+query, &websocket.DialOptions{
		OnPingReceived: func(context.Context, []byte) bool {
			select {
			case pings <- struct{}{}:
			default:
			}
			return true
		},
	})
	conn.CloseRead(ctx)
	select {
	case <-archive.started:
	case <-ctx.Done():
		t.Fatal("archive replay never started")
	}
	for range 2 {
		select {
		case <-pings:
		case <-ctx.Done():
			t.Fatal("no heartbeat while archive replay is waiting for events")
		}
	}
	if n := len(s.archiveSlots()); n != 1 {
		t.Fatalf("%d archive slots in use during replay, want 1", n)
	}
	if err := conn.Close(websocket.StatusNormalClosure, ""); err != nil {
		t.Fatal(err)
	}
	waitHeartbeatHandler(t, ctx, ended, query)
	select {
	case <-archive.closed:
	default:
		t.Fatal("archive reader still open after client disconnect")
	}
	if n := len(s.archiveSlots()); n != 0 {
		t.Fatalf("%d archive slots remain after client disconnect", n)
	}
	if n := h.Stats().Subscribers; n != 0 {
		t.Fatalf("%d subscribers remain after client disconnect", n)
	}
}

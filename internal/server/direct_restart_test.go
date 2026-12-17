package server

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/hub"
)

// A gateway wired as `liquiflow -connect` (feed.Remote resetting the hub on
// connect and disconnect) across an engine restart. Streams opened before the
// restart must carry the old session up to its last event, then the new
// hello, its snapshot and its live events, with nothing from the old session
// after the new hello. The new session reuses seqs the old one already sent,
// so a leaked old event or cached book would show up as a wrong ts or symbol.
func TestDirectGatewaySequenceBoundaryAcrossEngineRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	engine, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := engine.Addr().String()

	h := hub.New(64)
	srv := httptest.NewServer((&Server{Hub: h}).Handler())
	remote := &feed.Remote{Addr: addr, OnConnect: h.Reset, OnDisconnect: h.Reset}
	feedDone := make(chan error, 1)
	go func() { feedDone <- remote.Run(ctx, h.Publish) }()
	defer func() {
		cancel() // ends the open streams first, so Close does not wait on them
		<-feedDone
		srv.Close()
		engine.Close()
	}()

	get := func(path string, body any) int {
		t.Helper()
		resp, err := srv.Client().Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if err := json.NewDecoder(resp.Body).Decode(body); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		return resp.StatusCode
	}
	type cursor struct {
		Epoch string `json:"epoch"`
		Seq   uint64 `json:"seq"`
	}
	waitCursor := func(step string, ready bool, seq uint64) cursor {
		t.Helper()
		var c cursor
		code := 0
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
			c = cursor{}
			code = get("/v1/cursor", &c)
			if ready && code == http.StatusOK && c.Seq == seq || !ready && code == http.StatusServiceUnavailable {
				return c
			}
		}
		t.Fatalf("%s: cursor %d %+v", step, code, c)
		return c
	}
	// Streams subscribe after their headers are sent, so wait for the hub
	// to hold them before the engine sends live events.
	waitSubscribers := func(n int) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); h.Stats().Subscribers != n; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("subscribers = %d, want %d", h.Stats().Subscribers, n)
			}
		}
	}
	accept := func(l net.Listener, lines ...string) net.Conn {
		t.Helper()
		conn, err := l.Accept()
		if err != nil {
			t.Fatal(err)
		}
		write(t, conn, lines...)
		return conn
	}

	// Session 1 announces A and B and runs up to seq 5.
	conn := accept(engine,
		`{"seq":1,"ts":100,"type":"hello","symbols":["A","B"]}`,
		`{"seq":1,"ts":101,"type":"bbo","sym":"A","bid":null,"ask":null,"snapshot":true}`,
		`{"seq":1,"ts":102,"type":"bbo","sym":"B","bid":null,"ask":null,"snapshot":true}`,
	)
	epoch1 := waitCursor("session 1 ready", true, 1).Epoch

	sse := openSSE(ctx, t, srv.URL+"/v1/stream")
	ws := openWS(ctx, t, srv.URL+"/v1/ws")
	waitSubscribers(2)
	session1 := []string{
		"hello//1/100", "bbo/A/1/101", "bbo/B/1/102", // cached snapshot
		"trade/A/2/103", "trade/B/3/104", "bbo/A/4/105", "trade/A/5/106",
	}
	write(t, conn,
		`{"seq":2,"ts":103,"type":"trade","sym":"A","px":100,"qty":1}`,
		`{"seq":3,"ts":104,"type":"trade","sym":"B","px":200,"qty":1}`,
		`{"seq":4,"ts":105,"type":"bbo","sym":"A","bid":{"px":99,"qty":1},"ask":null}`,
		`{"seq":5,"ts":106,"type":"trade","sym":"A","px":100,"qty":2}`,
	)
	for name, s := range map[string]*stream{"sse": sse, "ws": ws} {
		s.expect(t, name+" before restart", session1)
	}
	waitCursor("session 1 live", true, 5)

	// The engine process stops: its listener and connection both go away,
	// so the gateway's redials are refused until it is back.
	engine.Close()
	conn.Close()
	waitCursor("engine down", false, 0)
	var snapDown map[string]any
	if code := get("/v1/snapshot/A", &snapDown); code != http.StatusServiceUnavailable {
		t.Fatalf("snapshot while engine down: %d %v", code, snapDown)
	}

	// The restarted engine announces only A and starts its seq over.
	if engine, err = net.Listen("tcp", addr); err != nil {
		t.Fatal(err)
	}
	conn = accept(engine,
		`{"seq":1,"ts":200,"type":"hello","symbols":["A"]}`,
		`{"seq":1,"ts":201,"type":"bbo","sym":"A","bid":null,"ask":null,"snapshot":true}`,
	)
	defer conn.Close()
	epoch2 := waitCursor("session 2 ready", true, 1).Epoch
	if epoch2 == epoch1 {
		t.Fatalf("epoch %q survived the engine restart", epoch1)
	}

	// Old session state is gone from REST and from a new subscriber's snapshot.
	var symbols struct{ Symbols []string }
	if get("/v1/symbols", &symbols); fmt.Sprint(symbols.Symbols) != "[A]" {
		t.Fatalf("symbols after restart: %v", symbols.Symbols)
	}
	var snapB map[string]any
	if code := get("/v1/snapshot/B", &snapB); code != http.StatusNotFound {
		t.Fatalf("old session's book B after restart: %d %v", code, snapB)
	}
	var snapA struct{ BBO struct{ TS uint64 } }
	if code := get("/v1/snapshot/A", &snapA); code != http.StatusOK || snapA.BBO.TS != 201 {
		t.Fatalf("book A after restart: %d %+v, want the new snapshot (ts 201)", code, snapA)
	}
	fresh := openSSE(ctx, t, srv.URL+"/v1/stream")
	waitSubscribers(3)

	write(t, conn,
		`{"seq":2,"ts":202,"type":"trade","sym":"A","px":101,"qty":1}`,
		`{"seq":3,"ts":203,"type":"trade","sym":"A","px":102,"qty":1}`,
	)
	session2 := []string{"hello//1/200", "bbo/A/1/201", "trade/A/2/202", "trade/A/3/203"}
	for name, s := range map[string]*stream{"sse": sse, "ws": ws, "fresh sse": fresh} {
		s.expect(t, name+" after restart", session2)
	}
	waitCursor("session 2 live", true, 3)

	// Replay cursors are bound to their session.
	resp, err := srv.Client().Get(fmt.Sprintf("%s/v1/replay?epoch=%s&after=3", srv.URL, epoch1))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("replay from the old session: %d, want 409", resp.StatusCode)
	}
	openSSE(ctx, t, fmt.Sprintf("%s/v1/replay?epoch=%s&after=1", srv.URL, epoch2)).
		expect(t, "replay from the new session", []string{"trade/A/2/202", "trade/A/3/203"})

	var health struct {
		Disconnects uint64 `json:"feed_disconnects"`
		Reconnects  uint64 `json:"feed_reconnects"`
	}
	if code := get("/healthz", &health); code != http.StatusOK || health.Disconnects != 1 || health.Reconnects != 1 {
		t.Fatalf("health after restart: %d %+v", code, health)
	}
}

func write(t *testing.T, conn net.Conn, lines ...string) {
	t.Helper()
	for _, l := range lines {
		if _, err := io.WriteString(conn, l+"\n"); err != nil {
			t.Fatal(err)
		}
	}
}

// stream yields each received event as "type/sym/seq/ts", in order.
type stream struct{ events chan string }

func (s *stream) expect(t *testing.T, step string, want []string) {
	t.Helper()
	var got []string
	timeout := time.After(5 * time.Second)
	for len(got) < len(want) {
		select {
		case ev, ok := <-s.events:
			if !ok {
				t.Fatalf("%s: stream ended after %v", step, got)
			}
			got = append(got, ev)
		case <-timeout:
			t.Fatalf("%s: timed out after %v, want %v", step, got, want)
		}
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("%s:\n got %v\nwant %v", step, got, want)
	}
}

func eventKey(msg []byte) (string, uint64, error) {
	var ev struct {
		Type string `json:"type"`
		Sym  string `json:"sym"`
		Seq  uint64 `json:"seq"`
		TS   uint64 `json:"ts"`
	}
	if err := json.Unmarshal(msg, &ev); err != nil {
		return "", 0, err
	}
	return fmt.Sprintf("%s/%s/%d/%d", ev.Type, ev.Sym, ev.Seq, ev.TS), ev.Seq, nil
}

// openSSE also checks that each SSE id equals the event's seq.
func openSSE(ctx context.Context, t *testing.T, url string) *stream {
	t.Helper()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		t.Fatalf("%s: status %d", url, resp.StatusCode)
	}
	s := &stream{events: make(chan string, 64)}
	go func() {
		defer resp.Body.Close()
		defer close(s.events)
		sc := bufio.NewScanner(resp.Body)
		id := ""
		for sc.Scan() {
			line := sc.Text()
			if v, ok := strings.CutPrefix(line, "id: "); ok {
				id = v
			}
			data, ok := strings.CutPrefix(line, "data: ")
			if !ok {
				continue
			}
			key, seq, err := eventKey([]byte(data))
			if err != nil {
				key = "bad json: " + data
			} else if id != fmt.Sprint(seq) {
				key = fmt.Sprintf("%s (sse id %q)", key, id)
			}
			id = ""
			s.events <- key
		}
	}()
	return s
}

func openWS(ctx context.Context, t *testing.T, url string) *stream {
	t.Helper()
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(url, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.CloseNow() })
	s := &stream{events: make(chan string, 64)}
	go func() {
		defer close(s.events)
		for {
			_, msg, err := conn.Read(ctx)
			if err != nil {
				return
			}
			key, _, err := eventKey(msg)
			if err != nil {
				key = "bad json: " + string(msg)
			}
			s.events <- key
		}
	}()
	return s
}

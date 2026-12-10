package server

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/coder/websocket"
)

func publishReplay(t *testing.T, h *hub.Hub, line string) {
	t.Helper()
	e, err := feed.Parse([]byte(line))
	if err != nil {
		t.Fatal(err)
	}
	h.Publish(e)
}

func TestReplayHTTPConflictAndSSE(t *testing.T) {
	h := hub.NewWithJournal(8, 8, 1024)
	publishReplay(t, h, `{"seq":1,"type":"hello"}`)
	epoch, _ := h.Cursor()
	publishReplay(t, h, `{"seq":2,"type":"trade","sym":"A"}`)
	publishReplay(t, h, `{"seq":3,"type":"trade","sym":"A"}`)
	srv := httptest.NewServer((&Server{Hub: h}).Handler())
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/v1/cursor")
	if err != nil {
		t.Fatal(err)
	}
	cursorBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(cursorBody), epoch) {
		t.Fatalf("cursor %d %s", resp.StatusCode, cursorBody)
	}
	resp, err = http.Get(srv.URL + "/v1/replay?epoch=stale&after=1")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict || !strings.Contains(string(body), "snapshot") {
		t.Fatalf("conflict %d %s", resp.StatusCode, body)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", srv.URL+"/v1/replay?epoch="+epoch, nil)
	req.Header.Set("Last-Event-ID", "1")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	reader := bufio.NewReader(resp.Body)
	var events string
	for strings.Count(events, "data: ") < 2 {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		events += line
	}
	if !strings.Contains(events, `"seq":2`) || !strings.Contains(events, `"seq":3`) || strings.Index(events, `"seq":2`) > strings.Index(events, `"seq":3`) {
		t.Fatalf("replay order: %s", events)
	}
}

func TestReplayWSOrdered(t *testing.T) {
	h := hub.NewWithJournal(8, 8, 1024)
	publishReplay(t, h, `{"seq":1,"type":"hello"}`)
	epoch, _ := h.Cursor()
	publishReplay(t, h, `{"seq":2,"type":"trade"}`)
	srv := httptest.NewServer((&Server{Hub: h}).Handler())
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http")+"/v1/ws?epoch="+epoch+"&after=1", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	publishReplay(t, h, `{"seq":3,"type":"trade"}`)
	for _, seq := range []string{`"seq":2`, `"seq":3`} {
		_, msg, err := conn.Read(ctx)
		if err != nil || !strings.Contains(string(msg), seq) {
			t.Fatalf("want %s got %s: %v", seq, msg, err)
		}
	}
}

func TestReplayWSConflict(t *testing.T) {
	h := hub.New(2)
	publishReplay(t, h, `{"seq":1,"type":"hello"}`)
	srv := httptest.NewServer((&Server{Hub: h}).Handler())
	defer srv.Close()
	_, resp, err := websocket.Dial(context.Background(), "ws"+strings.TrimPrefix(srv.URL, "http")+"/v1/ws?epoch=old&after=1", nil)
	if err == nil || resp == nil || resp.StatusCode != http.StatusConflict {
		t.Fatalf("dial %v %v", resp, err)
	}
}

func TestCursorUnavailableBeforeHello(t *testing.T) {
	srv := httptest.NewServer((&Server{Hub: hub.New(2)}).Handler())
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/v1/cursor")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status %d, want 503", resp.StatusCode)
	}
}

// Replay endpoints validate symbols/types the same way as plain streams.
func TestReplayRejectsInvalidFilters(t *testing.T) {
	h := hub.NewWithJournal(8, 8, 1024)
	publishReplay(t, h, `{"seq":1,"type":"hello","symbols":["A"]}`)
	epoch, _ := h.Cursor()
	srv := httptest.NewServer((&Server{Hub: h}).Handler())
	defer srv.Close()
	for _, path := range []string{
		"/v1/replay?epoch=" + epoch + "&after=1&symbols=NOPE",
		"/v1/replay?epoch=" + epoch + "&after=1&types=nope",
		"/v1/ws?epoch=" + epoch + "&after=1&symbols=NOPE",
	} {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(body), "unsupported") && !strings.Contains(string(body), "unknown") {
			t.Errorf("%s: %d %s, want 400 filter error", path, resp.StatusCode, body)
		}
	}
}

package server

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/JayChoi1736/liquiflow/internal/delaywire"
	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
)

const serverTestDelay = 3 * time.Second

func delayedTestEvent(t *testing.T, epoch string, seq uint64, kind string, ts int64) feed.Event {
	t.Helper()
	return logEvent(t, fmt.Sprintf(`{"type":%q,"seq":%d,"epoch":%q,"ts":%d,"sym":"A","symbols":["A"]}`, kind, seq, epoch, ts))
}

func delayedTestGet(h http.Handler, target string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, target, nil))
	return w
}

type delayedTestArchive func(context.Context, string, uint64) (ArchiveReader, error)

func (f delayedTestArchive) Open(ctx context.Context, epoch string, after uint64) (ArchiveReader, error) {
	return f(ctx, epoch, after)
}

func TestDelayedSelectorsRejectMalformedAndWrongTier(t *testing.T) {
	live := hub.New(16)
	live.Publish(delayedTestEvent(t, "live", 1, feed.TypeHello, 1))
	var opened int
	archive := delayedTestArchive(func(context.Context, string, uint64) (ArchiveReader, error) {
		opened++
		return nil, kafkalog.ErrNotRetained
	})
	active := (&Server{Hub: live, Delayed: &DelayedFeed{Duration: serverTestDelay, Hub: hub.New(16)}, Archive: archive}).Handler()
	inactive := (&Server{Hub: live, Archive: archive}).Handler()
	delayed := url.QueryEscape(delaywire.Epoch(serverTestDelay, "live"))
	wrongDelay := url.QueryEscape(delaywire.Epoch(2*time.Second, "live"))
	for _, path := range []string{"/v1/ws", "/v1/stream", "/v1/snapshot/A", "/v1/cursor"} {
		for _, query := range []string{"delay", "delay=", "delay=0s", "delay=-1s", "delay=1s", "delay=bogus", "delay=%zz", "de%6cay=%zz", "delay=3s&delay=3s", "x=1;delay=3s", "delay=3s;x=1", "delay=3s&other=%zz"} {
			if w := delayedTestGet(active, path+"?"+query); w.Code != http.StatusBadRequest {
				t.Errorf("%s?%s: status %d, want 400", path, query, w.Code)
			}
		}
		if w := delayedTestGet(inactive, path+"?delay=3s"); w.Code != http.StatusBadRequest {
			t.Errorf("%s: status %d with no delayed feed, want 400", path, w.Code)
		}
		for _, query := range []string{"epoch=" + delayed, "x=1;epoch=" + delayed, "delay=3s&epoch=live", "delay=3s&epoch=" + wrongDelay} {
			if w := delayedTestGet(active, path+"?"+query+"&after=1"); w.Code != http.StatusConflict {
				t.Errorf("%s?%s: status %d, want 409", path, query, w.Code)
			}
		}
	}
	for _, path := range []string{"/v1/replay", "/v1/cursor/check"} {
		if w := delayedTestGet(active, path+"?epoch=live&after=1;delay=3s"); w.Code != http.StatusBadRequest {
			t.Errorf("%s: status %d for explicit delay, want 400", path, w.Code)
		}
		if w := delayedTestGet(active, path+"?epoch="+delayed+"&after=1"); w.Code != http.StatusConflict {
			t.Errorf("%s: status %d for delayed epoch, want 409", path, w.Code)
		}
	}
	if opened != 0 {
		t.Fatalf("invalid or wrong-tier selectors opened the archive %d times", opened)
	}
}

func TestDelayedBootstrapAndSharedDrain(t *testing.T) {
	live, delayed := hub.New(16), hub.New(16)
	live.Publish(delayedTestEvent(t, "future-live", 1, feed.TypeHello, 1))
	live.Publish(delayedTestEvent(t, "future-live", 2, feed.TypeBBO, 2))
	var lagKnown atomic.Bool
	s := &Server{Hub: live, Delayed: &DelayedFeed{Duration: serverTestDelay, Hub: delayed, Lag: func() (int64, bool) {
		return 0, lagKnown.Load()
	}}}
	h := s.Handler()
	for _, path := range []string{"/v1/cursor", "/v1/snapshot/A"} {
		if w := delayedTestGet(h, path); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"epoch":"future-live"`) {
			t.Fatalf("live %s: status %d, body %s", path, w.Code, w.Body)
		}
		if w := delayedTestGet(h, path+"?delay=3s"); w.Code != http.StatusServiceUnavailable || strings.Contains(w.Body.String(), "future-live") {
			t.Fatalf("delayed %s before bootstrap: status %d, body %s", path, w.Code, w.Body)
		}
	}
	checkHealth := func(ready, lag bool) {
		t.Helper()
		w := delayedTestGet(h, "/healthz")
		var got struct {
			Live    bool           `json:"engine_ready"`
			Delayed map[string]any `json:"delayed"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		expectedFields := 2
		if lag {
			expectedFields++
		}
		if w.Code != http.StatusOK || !got.Live || len(got.Delayed) != expectedFields || got.Delayed["delay"] != "3s" || got.Delayed["ready"] != ready || (lag && got.Delayed["lag_ms"] != float64(0)) {
			t.Fatalf("health: status %d, body %s", w.Code, w.Body)
		}
		m := delayedTestGet(h, "/metrics").Body.String()
		readyLine := "liquiflow_delayed_ready 0\n"
		if ready {
			readyLine = "liquiflow_delayed_ready 1\n"
		}
		if !strings.Contains(m, readyLine) || strings.Contains(m, "liquiflow_delayed_lag_ms 0\n") != lag {
			t.Fatalf("metrics: %s", m)
		}
	}
	checkHealth(false, false)

	srv := httptest.NewServer(h)
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, srv.URL+"/v1/ws?delay=3s", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/v1/stream?delay=3000ms", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Last-Event-ID", "9000") // A browser without an epoch needs a fresh snapshot.
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("SSE status %d", resp.StatusCode)
	}

	const original = "past-due"
	epoch := delaywire.Epoch(serverTestDelay, original)
	delayed.Restore(epoch, 2, []feed.Event{
		delaywire.Event(serverTestDelay, delayedTestEvent(t, original, 1, feed.TypeHello, 1)),
		delaywire.Event(serverTestDelay, delayedTestEvent(t, original, 2, feed.TypeBBO, 2)),
	})
	lagKnown.Store(true)
	checkHealth(true, true)
	w := delayedTestGet(h, "/v1/cursor?delay=3s")
	var cursor struct {
		Epoch string `json:"epoch"`
		Seq   uint64 `json:"seq"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &cursor); err != nil || w.Code != http.StatusOK || cursor.Epoch != epoch || cursor.Seq != 2 {
		t.Fatalf("delayed cursor: status %d, body %s, err %v", w.Code, w.Body, err)
	}
	w = delayedTestGet(h, "/v1/snapshot/A?delay=3s")
	var snap struct{ BBO feed.Event }
	if err := json.Unmarshal(w.Body.Bytes(), &snap); err != nil || w.Code != http.StatusOK || snap.BBO.Epoch != epoch || snap.BBO.Seq != 2 {
		t.Fatalf("delayed snapshot: status %d, body %s, err %v", w.Code, w.Body, err)
	}
	readDelayedWS(t, ctx, conn, epoch, 1, feed.TypeHello)
	readDelayedWS(t, ctx, conn, epoch, 2, feed.TypeBBO)
	scan := bufio.NewScanner(resp.Body)
	readDelayedSSE(t, scan, epoch, 1, feed.TypeHello)
	readDelayedSSE(t, scan, epoch, 2, feed.TypeBBO)

	finished := s.CloseStreams(ctx)
	wantReplayClose(t, ctx, conn, websocket.StatusGoingAway, "shutdown")
	select {
	case <-finished:
	case <-ctx.Done():
		t.Fatal("delayed SSE/WS did not drain with the live server")
	}
}

func readDelayedEvent(t *testing.T, raw []byte, epoch string, seq uint64, kind string) {
	t.Helper()
	var ev feed.Event
	if err := json.Unmarshal(raw, &ev); err != nil || ev.Epoch != epoch || ev.Seq != seq || ev.Type != kind {
		t.Fatalf("want %s %s/%d, received %q (%v)", kind, epoch, seq, raw, err)
	}
}

func readDelayedWS(t *testing.T, ctx context.Context, conn *websocket.Conn, epoch string, seq uint64, kind string) {
	t.Helper()
	_, raw, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	readDelayedEvent(t, raw, epoch, seq, kind)
}

func readDelayedSSE(t *testing.T, scan *bufio.Scanner, epoch string, seq uint64, kind string) {
	t.Helper()
	for scan.Scan() {
		if raw, ok := strings.CutPrefix(scan.Text(), "data: "); ok {
			readDelayedEvent(t, []byte(raw), epoch, seq, kind)
			return
		}
	}
	t.Fatalf("missing SSE event %d: %v", seq, scan.Err())
}

func TestDelayedSSEReplaysWithExplicitCursor(t *testing.T) {
	live, delayed := hub.New(16), hub.New(16)
	epoch := delaywire.Epoch(serverTestDelay, "due")
	for i, kind := range []string{feed.TypeHello, feed.TypeBBO, feed.TypeTrade} {
		delayed.Publish(delaywire.Event(serverTestDelay, delayedTestEvent(t, "due", uint64(i+1), kind, 1)))
	}
	archive := delayedTestArchive(func(context.Context, string, uint64) (ArchiveReader, error) {
		t.Error("journal-contained cursor opened the archive")
		return nil, kafkalog.ErrNotRetained
	})
	srv := httptest.NewServer((&Server{Hub: live, Archive: archive, Delayed: &DelayedFeed{Duration: serverTestDelay, Hub: delayed}}).Handler())
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/v1/stream?delay=3s&epoch="+url.QueryEscape(epoch)+"&after=2", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("SSE replay status %d", resp.StatusCode)
	}
	readDelayedSSE(t, bufio.NewScanner(resp.Body), epoch, 3, feed.TypeTrade)
}

func TestDelayedReplayKeepsCursorAcrossGatewayCatchUp(t *testing.T) {
	const original = "002"
	events := []feed.Event{
		delaywire.Event(serverTestDelay, delayedTestEvent(t, original, 1, feed.TypeHello, 1)),
		delaywire.Event(serverTestDelay, delayedTestEvent(t, original, 2, feed.TypeBBO, 2)),
		delaywire.Event(serverTestDelay, delayedTestEvent(t, original, 3, feed.TypeTrade, 3)),
	}
	a, b := hub.New(16), hub.New(16)
	a.Publish(events[0])
	a.Publish(events[1])
	newGateway := func(delayed *hub.Hub) http.Handler {
		archive := delayedTestArchive(func(context.Context, string, uint64) (ArchiveReader, error) {
			t.Error("catch-up or journal replay opened the archive")
			return nil, kafkalog.ErrNotRetained
		})
		return (&Server{Hub: hub.New(16), Archive: archive, Delayed: &DelayedFeed{Duration: serverTestDelay, Hub: delayed}}).Handler()
	}
	w := delayedTestGet(newGateway(a), "/v1/cursor?delay=3s")
	var cursor struct {
		Epoch string `json:"epoch"`
		Seq   uint64 `json:"seq"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &cursor); err != nil || w.Code != http.StatusOK || cursor.Seq != 2 {
		t.Fatalf("get cursor at gateway A: status %d, body %s, err %v", w.Code, w.Body, err)
	}
	query := fmt.Sprintf("?delay=3s&epoch=%s&after=%d", url.QueryEscape(cursor.Epoch), cursor.Seq)
	h := newGateway(b)
	checkRetry := func(phase string) {
		t.Helper()
		for _, path := range []string{"/v1/ws", "/v1/stream"} {
			w := delayedTestGet(h, path+query)
			if w.Code != http.StatusServiceUnavailable {
				t.Errorf("%s %s: want retryable 503, got %d: %s", phase, path, w.Code, w.Body)
			}
		}
	}
	checkRetry("restarting")
	b.Publish(delaywire.Event(serverTestDelay, delayedTestEvent(t, "001", 1, feed.TypeHello, 1)))
	checkRetry("previous epoch")
	b.Publish(events[0])
	checkRetry("same epoch but one event behind")
	b.Publish(events[1])
	b.Publish(events[2])

	srv := httptest.NewServer(h)
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, srv.URL+"/v1/ws"+query, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	readDelayedWS(t, ctx, conn, cursor.Epoch, 3, feed.TypeTrade)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/v1/stream"+query, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("SSE replay status %d", resp.StatusCode)
	}
	readDelayedSSE(t, bufio.NewScanner(resp.Body), cursor.Epoch, 3, feed.TypeTrade)
	for _, path := range []string{"/v1/ws", "/v1/stream"} {
		ended := url.QueryEscape(delaywire.Epoch(serverTestDelay, "001"))
		w := delayedTestGet(h, path+"?delay=3s&epoch="+ended+"&after=2")
		if w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "without a cursor") {
			t.Errorf("older epoch %s: want 409 with snapshot recovery, got %d: %s", path, w.Code, w.Body)
		}
	}
}

func TestDelayedReplayNeverProbesArchiveForUnpublishedCursor(t *testing.T) {
	live, delayed := hub.New(16), hub.NewWithJournal(16, 0, 0)
	live.Publish(delayedTestEvent(t, "future", 1, feed.TypeHello, 1))
	live.Publish(delayedTestEvent(t, "future", 2, feed.TypeTrade, 2))
	var opened int
	archive := delayedTestArchive(func(context.Context, string, uint64) (ArchiveReader, error) {
		opened++
		return nil, kafkalog.ErrNotRetained
	})
	s := &Server{Hub: live, Archive: archive, Delayed: &DelayedFeed{Duration: serverTestDelay, Hub: delayed}}
	h := s.Handler()
	futureEpoch := url.QueryEscape(delaywire.Epoch(serverTestDelay, "future"))
	dueEpoch := url.QueryEscape(delaywire.Epoch(serverTestDelay, "due"))
	check := func(epoch, after string) {
		t.Helper()
		const wantBody = `{"error":"delayed replay unavailable; retry with the same cursor"}` + "\n"
		for _, path := range []string{"/v1/ws", "/v1/stream"} {
			w := delayedTestGet(h, path+"?delay=3s&epoch="+epoch+"&after="+after)
			if w.Code != http.StatusServiceUnavailable || w.Header().Get("Content-Type") != "application/json" || w.Body.String() != wantBody {
				t.Fatalf("%s: status %d, body %s", path, w.Code, w.Body)
			}
		}
	}
	check(futureEpoch, "1")
	delayed.Publish(delaywire.Event(serverTestDelay, delayedTestEvent(t, "due", 1, feed.TypeHello, 1)))
	check(futureEpoch, "1")
	check(dueEpoch, "9500")
	if opened != 0 {
		t.Fatalf("unpublished delayed cursors opened the archive %d times", opened)
	}
	if s.archiveSem != nil {
		t.Fatal("unpublished delayed cursors accessed archive slots")
	}
	if rejected := s.archiveRejected.Load(); rejected != 0 {
		t.Fatalf("unpublished delayed cursors changed the archive rejection counter to %d", rejected)
	}
	delayed.Publish(delaywire.Event(serverTestDelay, delayedTestEvent(t, "due", 2, feed.TypeTrade, 2)))
	for _, path := range []string{"/v1/ws", "/v1/stream"} {
		w := delayedTestGet(h, path+"?delay=3s&epoch="+dueEpoch+"&after=1")
		if w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "without a cursor") {
			t.Errorf("unretained cursor %s: want 409 with snapshot recovery, got %d: %s", path, w.Code, w.Body)
		}
	}
	if opened != 2 {
		t.Errorf("expected one archive lookup per published but unretained cursor, got %d", opened)
	}
}

type delayedTestReader struct {
	events []feed.Event
	reads  int
	closed chan struct{}
}

func (r *delayedTestReader) Next(context.Context) (feed.Event, error) {
	r.reads++
	if r.reads > len(r.events) {
		return feed.Event{}, io.EOF
	}
	return r.events[r.reads-1], nil
}

func (r *delayedTestReader) Close() { close(r.closed) }

func TestDelayedArchiveReplayStopsReadingAtFrontier(t *testing.T) {
	live, delayed := hub.New(16), hub.NewWithJournal(16, 0, 0)
	const original = "due"
	epoch := delaywire.Epoch(serverTestDelay, original)
	hello := delayedTestEvent(t, original, 1, feed.TypeHello, 1)
	delayed.Restore(epoch, 4, []feed.Event{delaywire.Event(serverTestDelay, hello)})
	reader := &delayedTestReader{closed: make(chan struct{})}
	for seq := uint64(2); seq <= 4; seq++ {
		reader.events = append(reader.events, delayedTestEvent(t, original, seq, feed.TypeTrade, 1))
	}
	reader.events = append(reader.events, delayedTestEvent(t, "unpublished", 1, feed.TypeHello, 1))
	archive := delayedTestArchive(func(_ context.Context, epoch string, after uint64) (ArchiveReader, error) {
		if epoch != original || after != 1 {
			t.Errorf("archive opened at %q/%d, want %q/1", epoch, after, original)
			return nil, kafkalog.ErrNotRetained
		}
		return reader, nil
	})
	srv := httptest.NewServer((&Server{Hub: live, Archive: archive, Delayed: &DelayedFeed{Duration: serverTestDelay, Hub: delayed}}).Handler())
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, srv.URL+"/v1/ws?delay=3s&epoch="+url.QueryEscape(epoch)+"&after=1", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	for seq := uint64(2); seq <= 4; seq++ {
		readDelayedWS(t, ctx, conn, epoch, seq, feed.TypeTrade)
	}
	select {
	case <-reader.closed:
	case <-ctx.Done():
		t.Fatal("archive reader did not hand off to the hub")
	}
	if reader.reads != 3 {
		t.Fatalf("Next called %d times; seq 5 was not published", reader.reads)
	}
	delayed.Publish(delaywire.Event(serverTestDelay, delayedTestEvent(t, original, 5, feed.TypeTrade, 1)))
	readDelayedWS(t, ctx, conn, epoch, 5, feed.TypeTrade)
}

func TestDelayedArchiveRejectsUnpublishedRecordsBeforeGapChecks(t *testing.T) {
	const original = "due"
	for _, tc := range []struct {
		name, epoch, kind string
		seq               uint64
		ts                int64
		code              websocket.StatusCode
		reason            string
	}{
		{"future epoch", "unpublished", feed.TypeHello, 1, 1, websocket.StatusTryAgainLater, "replay interrupted"},
		{"future sequence", original, feed.TypeTrade, 9500, 1, websocket.StatusTryAgainLater, "replay interrupted"},
		{"future timestamp", original, feed.TypeTrade, 2, time.Now().Add(time.Hour).UnixNano(), websocket.StatusTryAgainLater, "replay interrupted"},
		{"due gap", original, feed.TypeTrade, 3, 1, 4409, "snapshot required"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			delayed := hub.New(16)
			epoch := delaywire.Epoch(serverTestDelay, original)
			hello := delayedTestEvent(t, original, 1, feed.TypeHello, 1)
			delayed.Restore(epoch, 4, []feed.Event{delaywire.Event(serverTestDelay, hello)})
			reader := &delayedTestReader{events: []feed.Event{delayedTestEvent(t, tc.epoch, tc.seq, tc.kind, tc.ts)}, closed: make(chan struct{})}
			archive := delayedTestArchive(func(context.Context, string, uint64) (ArchiveReader, error) { return reader, nil })
			srv := httptest.NewServer((&Server{Hub: hub.New(16), Archive: archive, Delayed: &DelayedFeed{Duration: serverTestDelay, Hub: delayed}}).Handler())
			defer srv.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			conn, _, err := websocket.Dial(ctx, srv.URL+"/v1/ws?delay=3s&epoch="+url.QueryEscape(epoch)+"&after=1", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.CloseNow()
			wantReplayClose(t, ctx, conn, tc.code, tc.reason)
		})
	}
}

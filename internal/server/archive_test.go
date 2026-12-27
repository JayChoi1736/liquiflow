package server

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
)

// memArchive is the event log in memory; Next blocks at the end.
type memArchive struct {
	mu     sync.Mutex
	events []feed.Event
	opened int
}

func (a *memArchive) add(e feed.Event) { a.mu.Lock(); a.events = append(a.events, e); a.mu.Unlock() }

func (a *memArchive) Open(_ context.Context, epoch string, after uint64) (ArchiveReader, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.opened++
	for i, e := range a.events {
		if e.Epoch == epoch && e.Seq <= after && (i+1 == len(a.events) || a.events[i+1].Epoch != epoch || a.events[i+1].Seq > after) {
			return &memReader{a: a, i: i + 1}, nil
		}
	}
	return nil, kafkalog.ErrNotRetained
}

type memReader struct {
	a *memArchive
	i int
}

func (r *memReader) Next(ctx context.Context) (feed.Event, error) {
	for {
		r.a.mu.Lock()
		if r.i < len(r.a.events) {
			e := r.a.events[r.i]
			r.i++
			r.a.mu.Unlock()
			return e, nil
		}
		r.a.mu.Unlock()
		select {
		case <-ctx.Done():
			return feed.Event{}, ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func (r *memReader) Close() {}

func logEvent(t *testing.T, line string) feed.Event {
	t.Helper()
	e, err := feed.Parse([]byte(line))
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// A gateway that restarted (empty journal) serves an old cursor from the
// event log and hands over to live delivery without a gap or duplicate.
func TestReplayFromArchiveThenLive(t *testing.T) {
	h := hub.NewWithJournal(64, 4, 1<<20)
	arch := &memArchive{}
	publish := func(line string) {
		e := logEvent(t, line)
		arch.add(e)
		h.Publish(e)
	}
	publish(`{"epoch":"e1","seq":1,"type":"hello","symbols":["A","B"]}`)
	for seq := 2; seq <= 40; seq++ {
		sym := "A"
		if seq%2 == 0 {
			sym = "B"
		}
		publish(fmt.Sprintf(`{"epoch":"e1","seq":%d,"type":"trade","sym":"%s"}`, seq, sym))
	}
	srv := httptest.NewServer((&Server{Hub: h, Archive: arch}).Handler())
	defer srv.Close()

	// The journal holds 37..40 only, so seq 5 must come from the archive.
	resp, err := http.Get(srv.URL + "/v1/replay?epoch=e1&after=5&symbols=A")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || arch.opened != 1 {
		t.Fatalf("status %d, archive opened %d times", resp.StatusCode, arch.opened)
	}
	go func() {
		time.Sleep(100 * time.Millisecond)
		for seq := 41; seq <= 44; seq++ {
			sym := "A"
			if seq%2 == 0 {
				sym = "B"
			}
			publish(fmt.Sprintf(`{"epoch":"e1","seq":%d,"type":"trade","sym":"%s"}`, seq, sym))
		}
	}()
	var ids []string
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() && len(ids) < 19 {
		if id, ok := strings.CutPrefix(sc.Text(), "id: "); ok {
			ids = append(ids, id)
		}
	}
	// Odd seqs (symbol A) 7..43: archive up to the journal, then live.
	var want []string
	for seq := 7; seq <= 43; seq += 2 {
		want = append(want, fmt.Sprint(seq))
	}
	if fmt.Sprint(ids) != fmt.Sprint(want) {
		t.Fatalf("ids %v\nwant %v", ids, want)
	}

	// Cursors the log does not hold are still 409.
	for _, url := range []string{srv.URL + "/v1/replay?epoch=e0&after=5", srv.URL + "/v1/replay?epoch=e1&after=0"} {
		r, err := http.Get(url)
		if err != nil {
			t.Fatal(err)
		}
		r.Body.Close()
		if r.StatusCode != http.StatusConflict {
			t.Errorf("%s: %d, want 409", url, r.StatusCode)
		}
	}
}

func TestWSReplayFromArchiveEndsWithEpoch(t *testing.T) {
	h := hub.NewWithJournal(64, 2, 1<<20)
	arch := &memArchive{}
	publish := func(line string) {
		e := logEvent(t, line)
		arch.add(e)
		h.Publish(e)
	}
	publish(`{"epoch":"e1","seq":1,"type":"hello","symbols":["A"]}`)
	for seq := 2; seq <= 10; seq++ {
		publish(fmt.Sprintf(`{"epoch":"e1","seq":%d,"type":"trade","sym":"A"}`, seq))
	}
	// Keep catchUp in the archive even if the first poll batch expires.
	for seq := 11; seq <= 13; seq++ {
		h.Publish(logEvent(t, heartbeatTrade(seq)))
	}
	s := &Server{Hub: h, Archive: arch}
	url, ended := startHeartbeatServer(t, s)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	const query = "epoch=e1&after=3"
	conn := dialHeartbeatPeer(t, ctx, url+"?"+query, nil)
	for seq := 4; seq <= 10; seq++ {
		_, msg, err := conn.Read(ctx)
		if err != nil || !strings.Contains(string(msg), fmt.Sprintf(`"seq":%d,`, seq)) {
			t.Fatalf("seq %d: %s %v", seq, msg, err)
		}
	}
	// A new epoch (engine restart) ends the replay connection.
	publish(`{"epoch":"e2","seq":1,"type":"hello","symbols":["A"]}`)
	wantReplayClose(t, ctx, conn, 4409, "snapshot required")
	waitHeartbeatHandler(t, ctx, ended, query)
	assertReplayResourcesFree(t, s)
}

func wantReplayClose(t *testing.T, ctx context.Context, conn *websocket.Conn, code websocket.StatusCode, reason string) {
	t.Helper()
	_, msg, err := conn.Read(ctx)
	var ce websocket.CloseError
	if !errors.As(err, &ce) || ce.Code != code || ce.Reason != reason {
		t.Fatalf("read %q (%v), want close %d %q", msg, err, code, reason)
	}
}

func assertReplayResourcesFree(t *testing.T, s *Server) {
	t.Helper()
	if n := s.Hub.Stats().Subscribers; n != 0 {
		t.Errorf("%d subscribers remain", n)
	}
	if n := len(s.archiveSlots()); n != 0 {
		t.Errorf("%d archive slots remain in use", n)
	}
}

// A gap in the archive (e.g. retention overtook the reader) ends the replay:
// the client must not receive later events as if nothing was missed.
func TestReplayFromArchiveStopsAtGap(t *testing.T) {
	h := hub.NewWithJournal(64, 4, 1<<20)
	arch := &memArchive{}
	for seq := 1; seq <= 40; seq++ {
		line := fmt.Sprintf(`{"epoch":"e1","seq":%d,"type":"trade","sym":"A"}`, seq)
		if seq == 1 {
			line = `{"epoch":"e1","seq":1,"type":"hello","symbols":["A"]}`
		}
		e := logEvent(t, line)
		h.Publish(e)
		if seq != 10 {
			arch.add(e)
		}
	}
	srv := httptest.NewServer((&Server{Hub: h, Archive: arch}).Handler())
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/v1/replay?epoch=e1&after=5")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var ids []string
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		if id, ok := strings.CutPrefix(sc.Text(), "id: "); ok {
			ids = append(ids, id)
		}
	}
	if fmt.Sprint(ids) != "[6 7 8 9]" {
		t.Fatalf("ids %v, want [6 7 8 9] then the end of the stream", ids)
	}
}

// A cursor from an epoch this gateway has not read yet waits for it rather
// than failing with 409.
func TestReplayWaitsForLaterEpoch(t *testing.T) {
	h := hub.NewWithJournal(64, 16, 1<<20)
	h.Publish(logEvent(t, `{"epoch":"e1","seq":1,"type":"hello","symbols":["A"]}`))
	s := &Server{Hub: h, Archive: &memArchive{}}
	go func() {
		time.Sleep(50 * time.Millisecond)
		h.Publish(logEvent(t, `{"epoch":"e2","seq":1,"type":"hello","symbols":["A"]}`))
		h.Publish(logEvent(t, `{"epoch":"e2","seq":2,"type":"trade","sym":"A"}`))
	}()
	rp, code := s.replayFrom(httptest.NewRequest("GET", "/v1/replay?epoch=e2&after=2", nil), hub.Filter{})
	if code != 0 || rp.sub == nil {
		t.Fatalf("status %d, want a live subscription", code)
	}
	rp.close(h)
	// An older epoch is really gone: 409 at once.
	if _, code := s.replayFrom(httptest.NewRequest("GET", "/v1/replay?epoch=e0&after=2", nil), hub.Filter{}); code != http.StatusConflict {
		t.Fatalf("old epoch: %d, want 409", code)
	}
}

// The lookup that decides 503 vs 409 for a cursor this gateway has not
// reached counts against the archive replay limit.
func TestBehindCursorLookupUsesReplaySlots(t *testing.T) {
	h := hub.NewWithJournal(64, 16, 1<<20)
	h.Publish(logEvent(t, `{"epoch":"e1","seq":1,"type":"hello","symbols":["A"]}`))
	arch := &memArchive{}
	arch.add(logEvent(t, `{"epoch":"e2","seq":1,"type":"hello","symbols":["A"]}`))
	s := &Server{Hub: h, Archive: arch}
	req := func() int {
		_, code := s.replayFrom(httptest.NewRequest("GET", "/v1/replay?epoch=e2&after=1", nil), hub.Filter{})
		return code
	}
	// One free slot: the log holds the cursor, so 503 (retry), not 409.
	if code := req(); code != http.StatusServiceUnavailable || arch.opened != 1 {
		t.Fatalf("status %d after %d lookups; want 503 after 1", code, arch.opened)
	}
	for range cap(s.archiveSlots()) {
		s.archiveSlots() <- struct{}{}
	}
	if code := req(); code != http.StatusServiceUnavailable || arch.opened != 1 {
		t.Fatalf("with every slot taken: status %d after %d lookups; want 503 without a lookup", code, arch.opened)
	}
}

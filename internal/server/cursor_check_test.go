package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
)

func cursorCheckRequest(t *testing.T, h http.Handler, query, origin, allow string, status int) {
	t.Helper()
	r := httptest.NewRequest(http.MethodGet, "http://gateway.test/v1/cursor/check?"+query, nil)
	if origin != "" {
		r.Header.Set("Origin", origin)
	}
	// Unlike SSE replay, this endpoint uses only the query for the cursor.
	r.Header.Set("Last-Event-ID", "not-a-sequence")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != status {
		t.Errorf("%s from %q: got %d (%s), want %d", query, origin, w.Code, w.Body, status)
	}
	if hdr := w.Header(); hdr.Get("Cache-Control") != "no-store" || hdr.Get("Vary") != "Origin" || hdr.Get("Access-Control-Allow-Origin") != allow || hdr.Get("Access-Control-Allow-Credentials") != "" {
		t.Errorf("%s from %q: unexpected headers %v, want allowed origin %q", query, origin, hdr, allow)
	}
}

func TestCursorCheckJournal(t *testing.T) {
	h := hub.New(1)
	for _, line := range []string{
		`{"epoch":"e1","seq":1,"type":"hello","symbols":["A","B"]}`,
		`{"epoch":"e1","seq":2,"type":"trade","sym":"A"}`,
		`{"epoch":"e1","seq":3,"type":"depth","sym":"A"}`,
		`{"epoch":"e1","seq":4,"type":"trade","sym":"B"}`,
	} {
		h.Publish(logEvent(t, line))
	}
	s := &Server{Hub: h, OriginPatterns: []string{"HTTPS://*.PARTNER.TEST", "other.test:8080"}}
	handler := s.Handler()
	const cursor = "epoch=e1&after=1"
	const filtered = cursor + "&symbols=A&types=trade"
	for _, tc := range []struct {
		name, query, origin, allow string
		status                     int
	}{
		{"no origin", filtered, "", "", 200},
		{"same host", filtered, "http://Gateway.test", "http://Gateway.test", 200},
		{"host pattern", filtered, "http://OTHER.test:8080", "http://OTHER.test:8080", 200},
		{"scheme pattern", filtered, "https://one.partner.test", "https://one.partner.test", 200},
		{"wrong scheme", filtered, "http://one.partner.test", "", 403},
		{"unlisted origin", filtered, "https://unlisted.test", "", 403},
		{"queue overflow", cursor, "https://one.partner.test", "https://one.partner.test", 409},
		{"queue overflow with only a symbol filter", cursor + "&symbols=A", "", "", 409},
		{"queue overflow with only a type filter", cursor + "&types=trade", "", "", 409},
		{"epoch lost", "epoch=e0&after=4", "", "", 409},
		{"missing after", "epoch=e1", "", "", 400},
		{"repeat after", cursor + "&after=4", "", "", 400},
		{"uint64 overflow", "epoch=e1&after=18446744073709551616", "", "", 400},
		{"bad filter", cursor + "&types=book", "https://one.partner.test", "https://one.partner.test", 400},
		{"unknown symbol", cursor + "&symbols=unknown", "", "", 400},
		{"repeated filter", filtered + "&symbols=B", "", "", 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cursorCheckRequest(t, handler, tc.query, tc.origin, tc.allow, tc.status)
		})
	}
	assertReplayResourcesFree(t, s)
	s.StopAcceptingStreams()
	cursorCheckRequest(t, handler, filtered, "https://one.partner.test", "https://one.partner.test", 503)
	cursorCheckRequest(t, handler, filtered, "http://one.partner.test", "", 403)
}

type cursorCheckArchive func(context.Context, string, uint64) (ArchiveReader, error)

func (a cursorCheckArchive) Open(ctx context.Context, epoch string, after uint64) (ArchiveReader, error) {
	return a(ctx, epoch, after)
}

type cursorCheckReader struct {
	t      *testing.T
	closed int
}

func (r *cursorCheckReader) Next(context.Context) (feed.Event, error) {
	r.t.Fatal("cursor check read archive events")
	return feed.Event{}, nil
}

func (r *cursorCheckReader) Close() { r.closed++ }

func TestCursorCheckArchive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := hub.NewWithJournal(8, 1, 1<<20)
		for _, line := range []string{
			`{"epoch":"e1","seq":1,"type":"hello","symbols":["A"]}`,
			`{"epoch":"e1","seq":2,"type":"trade","sym":"A"}`,
			`{"epoch":"e1","seq":3,"type":"trade","sym":"A"}`,
		} {
			h.Publish(logEvent(t, line))
		}
		reader := &cursorCheckReader{t: t}
		opens := 0
		s := &Server{Hub: h, OriginPatterns: []string{"*"}}
		s.Archive = cursorCheckArchive(func(ctx context.Context, epoch string, after uint64) (ArchiveReader, error) {
			opens++
			if epoch != "e1" || len(s.archiveSlots()) != 1 {
				t.Fatalf("archive opened for %q with %d slots in use", epoch, len(s.archiveSlots()))
			}
			switch after {
			case 0:
				return nil, kafkalog.ErrNotRetained
			case 6:
				<-ctx.Done()
				return nil, ctx.Err()
			default:
				return reader, nil
			}
		})
		handler := s.Handler()
		const origin = "https://viewer.test"
		check := func(query string, code int) { cursorCheckRequest(t, handler, query, origin, origin, code) }
		for range cap(s.archiveSlots()) {
			s.archiveSlots() <- struct{}{}
		}
		check("epoch=e1&after=2", 200) // journal succeeds with all archive slots occupied
		check("epoch=e1&after=1", 503)
		if opens != 0 {
			t.Fatalf("archive opened %d times while slots were full", opens)
		}
		for range cap(s.archiveSlots()) {
			<-s.archiveSlots()
		}
		check("epoch=e1&after=1", 200)
		if opens != 1 || reader.closed != 1 {
			t.Fatalf("archive opens=%d closes=%d, want 1 each", opens, reader.closed)
		}
		assertReplayResourcesFree(t, s)
		check("epoch=e1&after=0", 409)
		check("epoch=e1&after=6", 503) // archive lookup times out
		check("epoch=e1&after=5", 503) // retained in Kafka, but this gateway is behind
		if opens != 4 || reader.closed != 2 {
			t.Fatalf("archive opens=%d closes=%d, want 4 and 2", opens, reader.closed)
		}
		go func() {
			time.Sleep(50 * time.Millisecond)
			h.Publish(logEvent(t, `{"epoch":"e1","seq":4,"type":"trade","sym":"A"}`))
		}()
		check("epoch=e1&after=4", 200) // catches up during the wait, no archive lookup
		if opens != 4 {
			t.Fatalf("unexpected archive lookup, opens=%d", opens)
		}
		assertReplayResourcesFree(t, s)
	})
}

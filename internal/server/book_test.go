package server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/history"
)

func (f *fakeHistory) BBO(_ context.Context, sym string, book history.BookRange) ([]history.BBO, error) {
	f.sym, f.book = sym, book
	f.calls++
	return f.rows, f.err
}

func (f *fakeHistory) BBOAt(_ context.Context, sym string, at time.Time) (*history.BBO, error) {
	f.sym, f.at = sym, at
	f.calls++
	return f.bbo, f.err
}

func getBBO(t *testing.T, h History, query string) (int, string) {
	t.Helper()
	w := httptest.NewRecorder()
	(&Server{History: h}).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/bbo/A"+query, nil))
	if typ := w.Header().Get("Content-Type"); !strings.HasPrefix(typ, "application/json") {
		t.Fatalf("%s: content type %q", query, typ)
	}
	return w.Code, strings.TrimSpace(w.Body.String())
}

func TestBBOEndpoint(t *testing.T) {
	f := &fakeHistory{}
	check := func(query string, status int, want string) {
		t.Helper()
		if code, got := getBBO(t, f, query); code != status || got != want {
			t.Fatalf("%s: %d %s, want %d %s", query, code, got, status, want)
		}
	}
	first := history.BBO{Epoch: "e1", Seq: 7, TS: 1000, Ask: &history.QuoteLevel{}}
	second := history.BBO{Epoch: "e2", Seq: 7, TS: 1000}
	f.rows = []history.BBO{first, second}
	check("?from=1000&to=2000&limit=1", http.StatusOK,
		`{"sym":"A","from":1000,"to":2000,"bbo":[{"epoch":"e1","seq":7,"ts":1000,"bid":null,"ask":{"px":0,"qty":0,"n":0}}],"next":"1000:7:e1"}`)
	if f.sym != "A" || f.book.From.UnixNano() != 1000 || f.book.To.UnixNano() != 2000 || f.book.Limit != 2 || f.book.After != nil {
		t.Fatalf("range passed to store: %q %+v", f.sym, f.book)
	}
	f.rows = []history.BBO{second}
	check("?from=1000&to=2000&limit=1&after=1000:7:e1", http.StatusOK,
		`{"sym":"A","from":1000,"to":2000,"bbo":[{"epoch":"e2","seq":7,"ts":1000,"bid":null,"ask":null}],"next":null}`)
	if f.book.After == nil || *f.book.After != (history.BookKey{TS: 1000, Seq: 7, Epoch: "e1"}) {
		t.Fatalf("continuation passed to store: %+v", f.book.After)
	}
	f.rows = nil
	check("?from=1000&to=2000&limit=10000", http.StatusOK, `{"sym":"A","from":1000,"to":2000,"bbo":[],"next":null}`)
	if f.book.Limit != 10001 {
		t.Fatalf("max limit with lookahead: %d", f.book.Limit)
	}
	before := time.Now()
	code, body := getBBO(t, f, "")
	if code != http.StatusOK || f.book.Limit != 1001 || f.book.To.Sub(f.book.From) != time.Hour || f.book.To.Before(before) || f.book.To.After(time.Now()) {
		t.Fatalf("defaults: %d %s, store saw %+v", code, body, f.book)
	}

	check("?at=0", http.StatusOK, `{"sym":"A","at":0,"bbo":null}`)
	f.bbo = &first
	check("?at=1970-01-01T00:00:00.000001Z", http.StatusOK,
		`{"sym":"A","at":1000,"bbo":{"epoch":"e1","seq":7,"ts":1000,"bid":null,"ask":{"px":0,"qty":0,"n":0}}}`)
	if f.at.UnixNano() != 1000 {
		t.Fatalf("point passed to store: %v", f.at)
	}
	check("?at=-9223372036854775808", http.StatusOK,
		`{"sym":"A","at":-9223372036854775808,"bbo":{"epoch":"e1","seq":7,"ts":1000,"bid":null,"ask":{"px":0,"qty":0,"n":0}}}`)
	check("?from=-9223372036854775808&to=9223372036854775807", http.StatusOK,
		`{"sym":"A","from":-9223372036854775808,"to":9223372036854775807,"bbo":[],"next":null}`)

	f.err = errors.New("connection refused")
	for _, q := range []string{"", "?at=1000"} {
		check(q, http.StatusBadGateway, `{"error":"history store unavailable"}`)
		if code, body := getBBO(t, nil, q); code != http.StatusServiceUnavailable || body != `{"error":"history store not configured"}` {
			t.Errorf("unconfigured %s: %d %s", q, code, body)
		}
	}
}

func TestBBOInvalidQuery(t *testing.T) {
	f := &fakeHistory{}
	for _, q := range []string{
		"?at", "?at=", "?at=1000&at=2000", "?at=yesterday", "?at=%ZZ",
		"?at=1000&from=", "?at=1000&to=", "?at=1000&limit=", "?at=1000&after=",
		"?at=9223372036854775808", "?at=2262-04-11T23:47:16.854775808Z",
		"?from=yesterday", "?from=2000&to=1000", "?from=1000&to=1000",
		"?from=1677-09-21T00:12:43.145224191Z", "?to=2262-04-11T23:47:16.854775808Z",
		"?limit=0", "?limit=10001", "?limit=nope",
	} {
		if code, body := getBBO(t, f, q); code != http.StatusBadRequest || !strings.HasPrefix(body, `{"error":`) {
			t.Errorf("%s: %d %s, want JSON 400", q, code, body)
		}
	}
	for _, after := range []string{"", "1000", "1000:1:", "1000:1:e:x", "1000:-1:e", "1000:18446744073709551616:e", "9223372036854775808:0:e", "999:1:e", "2000:1:e"} {
		q := "?from=1000&to=2000&after=" + after
		if code, body := getBBO(t, f, q); code != http.StatusBadRequest || !strings.HasPrefix(body, `{"error":`) {
			t.Errorf("%s: %d %s, want JSON 400", q, code, body)
		}
	}
	if f.calls != 0 {
		t.Fatalf("%d invalid requests reached the store", f.calls)
	}
}

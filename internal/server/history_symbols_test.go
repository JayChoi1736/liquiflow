package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/JayChoi1736/liquiflow/internal/history"
)

func (f *fakeHistory) Symbols(context.Context) ([]history.SymbolHistory, error) {
	return nil, f.err
}

func TestHistorySymbolsEndpoint(t *testing.T) {
	for _, tc := range []struct {
		name     string
		upstream int
		rows     string
		status   int
		body     string
	}{
		{"bounds", http.StatusOK, `{"kind":"bbo","sym":"Z","first":1767225600000000001,"last":1767225600000000002}
{"kind":"trades","sym":"A","first":-1,"last":0}
{"kind":"depth","sym":"Z","first":1767225600000000003,"last":1767225600000000003}`, http.StatusOK,
			`{"symbols":[{"sym":"A","trades":{"first":-1,"last":0},"bbo":null,"depth":null},{"sym":"Z","trades":null,"bbo":{"first":1767225600000000001,"last":1767225600000000002},"depth":{"first":1767225600000000003,"last":1767225600000000003}}]}`},
		{"empty", http.StatusOK, "", http.StatusOK, `{"symbols":[]}`},
		{"unconfigured", 0, "", http.StatusServiceUnavailable, `{"error":"history store not configured"}`},
		{"query error", http.StatusInternalServerError, "internal database details", http.StatusBadGateway, `{"error":"history store unavailable"}`},
		{"decode error", http.StatusOK, `{"kind":"trades","sym":"A","first":1,"last":2}` + "\ninvalid", http.StatusBadGateway, `{"error":"history store unavailable"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var s Server // No hub, so this endpoint cannot depend on live state.
			if tc.upstream != 0 {
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method != http.MethodGet {
						t.Errorf("ClickHouse request used %s, want GET", r.Method)
					}
					w.WriteHeader(tc.upstream)
					_, _ = w.Write([]byte(tc.rows))
				}))
				defer upstream.Close()
				s.History = &history.ClickHouse{URL: upstream.URL, Client: upstream.Client()}
			}
			w := httptest.NewRecorder()
			s.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/history/symbols", nil))
			if got := strings.TrimSpace(w.Body.String()); w.Code != tc.status || got != tc.body {
				t.Fatalf("got %d %s, want %d %s", w.Code, got, tc.status, tc.body)
			}
		})
	}
}

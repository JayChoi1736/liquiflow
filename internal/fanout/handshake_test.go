package fanout

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// Accept answers a request that is no handshake itself, in the form that the
// caller wants, and counts it as an attempt.
func TestRefusedHandshakes(t *testing.T) {
	const noHandshake, badVersion = "the request is not a WebSocket handshake", `handshake error: bad "Sec-WebSocket-Version" header`
	set := func(name, value string) func(*http.Request) {
		return func(r *http.Request) { r.Header.Set(name, value) }
	}
	tests := []struct {
		what   string
		change func(*http.Request)
		status int
		reason string
	}{
		{"HEAD", func(r *http.Request) { r.Method = http.MethodHead }, 400, noHandshake},
		{"POST", func(r *http.Request) { r.Method = http.MethodPost }, 400, noHandshake},
		{"no host", func(r *http.Request) { r.Host = "" }, 400, noHandshake},
		{"no Upgrade", func(r *http.Request) { r.Header.Del("Upgrade") }, 400, noHandshake},
		{"another protocol", set("Upgrade", "h2c"), 400, noHandshake},
		{"no Connection", func(r *http.Request) { r.Header.Del("Connection") }, 400, noHandshake},
		{"another Connection", set("Connection", "keep-alive, upgrades"), 400, noHandshake},
		{"no key", func(r *http.Request) { r.Header.Del("Sec-WebSocket-Key") }, 400, noHandshake},
		{"short key", set("Sec-WebSocket-Key", "c2hvcnQ="), 400, noHandshake},
		{"no version", func(r *http.Request) { r.Header.Del("Sec-WebSocket-Version") }, 400, noHandshake},
		{"old version", set("Sec-WebSocket-Version", "8"), 426, badVersion},
		{"HTTP/1.0", func(r *http.Request) { r.Proto, r.ProtoMinor = "HTTP/1.0", 0 }, 505, "handshake error: bad HTTP protocol version"},
	}
	r := New(Options{ConnectLimit: 2 * len(tests)})
	accept := func(change func(*http.Request), o ConnOptions) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		for name, value := range map[string]string{
			"Connection": "keep-alive, upgrade", "Upgrade": "WebSocket", "Sec-WebSocket-Version": "13", "Sec-WebSocket-Key": "bGlxdWlmbG93LXRlc3QtMQ==",
		} {
			req.Header.Set(name, value)
		}
		change(req)
		w := httptest.NewRecorder()
		if _, err := r.Accept(w, req, o); err == nil {
			t.Fatal("accepted")
		}
		return w
	}
	own := ConnOptions{Refuse: func(w http.ResponseWriter, status int, reason string) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte("own: " + reason))
	}}
	for _, tt := range tests {
		version := ""
		if tt.status == http.StatusUpgradeRequired {
			version = "13"
		}
		plain, refused := accept(tt.change, ConnOptions{}), accept(tt.change, own)
		if plain.Code != tt.status || strings.TrimSpace(plain.Body.String()) != tt.reason || plain.Header().Get("Sec-WebSocket-Version") != version {
			t.Errorf("%s: %d %q %v", tt.what, plain.Code, plain.Body, plain.Header())
		}
		if refused.Code != tt.status || refused.Body.String() != "own: "+tt.reason || refused.Header().Get("Sec-WebSocket-Version") != version {
			t.Errorf("%s with Refuse: %d %q %v", tt.what, refused.Code, refused.Body, refused.Header())
		}
	}
	if r.admitted != 0 {
		t.Errorf("%d connections counted", r.admitted)
	}
	w := accept(func(*http.Request) {}, own)
	if w.Code != http.StatusTooManyRequests || w.Body.String() != "own: too many connection attempts" || w.Header().Get("Retry-After") != "300" {
		t.Errorf("after the last attempt: %d %q %v", w.Code, w.Body, w.Header())
	}
}

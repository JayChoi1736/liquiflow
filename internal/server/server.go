// Package server exposes the hub over HTTP: Server-Sent Events, WebSocket
// and a few JSON endpoints.
package server

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/coder/websocket"

	"github.com/JayChoi1736/liquiflow/internal/hub"
)

//go:embed web
var webFS embed.FS

// Server serves the stream endpoints.
type Server struct {
	Hub *hub.Hub
	// OriginPatterns lists extra origins allowed to open WebSocket
	// connections (same-origin is always allowed). "*" allows all.
	OriginPatterns []string
	// Heartbeat is how often an idle stream gets a keep-alive.
	Heartbeat time.Duration
}

// Handler returns the HTTP routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /v1/symbols", s.handleSymbols)
	mux.HandleFunc("GET /v1/snapshot/{symbol}", s.handleSnapshot)
	mux.HandleFunc("GET /v1/stream", s.handleSSE)
	mux.HandleFunc("GET /v1/ws", s.handleWS)

	static, _ := fs.Sub(webFS, "web")
	mux.Handle("GET /", http.FileServerFS(static))
	return mux
}

func (s *Server) heartbeat() time.Duration {
	if s.Heartbeat > 0 {
		return s.Heartbeat
	}
	return 15 * time.Second
}

// parseFilter reads ?symbols=A,B&types=trade,bbo.
func parseFilter(r *http.Request) hub.Filter {
	set := func(v string) map[string]bool {
		if v == "" {
			return nil
		}
		m := make(map[string]bool)
		for p := range strings.SplitSeq(v, ",") {
			if p = strings.TrimSpace(p); p != "" {
				m[p] = true
			}
		}
		return m
	}
	q := r.URL.Query()
	return hub.Filter{Symbols: set(q.Get("symbols")), Types: set(q.Get("types"))}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	st := s.Hub.Stats()
	code := http.StatusOK
	if !st.EngineReady {
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, st)
}

func (s *Server) handleSymbols(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"symbols": s.Hub.Symbols()})
}

func (s *Server) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	depth, bbo, err := s.Hub.Snapshot(r.PathValue("symbol"))
	switch {
	case errors.Is(err, hub.ErrNotReady):
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	case err != nil:
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	raw := func(b []byte) json.RawMessage {
		if b == nil {
			return json.RawMessage("null")
		}
		return b
	}
	writeJSON(w, http.StatusOK, map[string]json.RawMessage{
		"depth": raw(depth),
		"bbo":   raw(bbo),
	})
}

// handleSSE streams events as Server-Sent Events. Each message uses the
// event type as the SSE event name and the engine seq as its id.
func (s *Server) handleSSE(w http.ResponseWriter, r *http.Request) {
	rc := http.NewResponseController(w)
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	if err := rc.Flush(); err != nil {
		return
	}

	sub := s.Hub.Subscribe(parseFilter(r))
	defer s.Hub.Unsubscribe(sub)

	tick := time.NewTicker(s.heartbeat())
	defer tick.Stop()

	var buf bytes.Buffer
	for {
		select {
		case <-r.Context().Done():
			return
		case <-tick.C:
			if _, err := w.Write([]byte(": ping\n\n")); err != nil {
				return
			}
			if err := rc.Flush(); err != nil {
				return
			}
		case msg, ok := <-sub.C:
			if !ok {
				if err := sub.Err(); err != nil {
					_, _ = w.Write([]byte("event: error\ndata: {\"error\":\"" + err.Error() + "\"}\n\n"))
					_ = rc.Flush()
				}
				return
			}
			buf.Reset()
			writeSSE(&buf, msg)
			// Drain whatever else is already queued into the same write.
			for drained := false; !drained && buf.Len() < 256<<10; {
				select {
				case m, ok := <-sub.C:
					if !ok {
						drained = true
						break
					}
					writeSSE(&buf, m)
				default:
					drained = true
				}
			}
			_ = rc.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if _, err := w.Write(buf.Bytes()); err != nil {
				return
			}
			if err := rc.Flush(); err != nil {
				return
			}
		}
	}
}

func writeSSE(buf *bytes.Buffer, msg []byte) {
	var hdr struct {
		Seq  uint64 `json:"seq"`
		Type string `json:"type"`
	}
	if json.Unmarshal(msg, &hdr) == nil && hdr.Type != "" {
		buf.WriteString("event: ")
		buf.WriteString(hdr.Type)
		buf.WriteString("\nid: ")
		buf.WriteString(jsonUint(hdr.Seq))
		buf.WriteByte('\n')
	}
	buf.WriteString("data: ")
	buf.Write(msg)
	buf.WriteString("\n\n")
}

func jsonUint(v uint64) string {
	b, _ := json.Marshal(v)
	return string(b)
}

// handleWS streams events over WebSocket, one JSON event per text message.
// The connection is write-only; client messages close it.
func (s *Server) handleWS(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		OriginPatterns:  s.OriginPatterns,
		CompressionMode: websocket.CompressionContextTakeover,
	})
	if err != nil {
		slog.Debug("websocket accept failed", "err", err)
		return
	}
	defer conn.CloseNow()

	ctx := conn.CloseRead(r.Context())
	sub := s.Hub.Subscribe(parseFilter(r))
	defer s.Hub.Unsubscribe(sub)

	tick := time.NewTicker(s.heartbeat())
	defer tick.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := conn.Ping(pctx)
			cancel()
			if err != nil {
				return
			}
		case msg, ok := <-sub.C:
			if !ok {
				if errors.Is(sub.Err(), hub.ErrSlowConsumer) {
					conn.Close(websocket.StatusTryAgainLater, "slow consumer")
				} else {
					conn.Close(websocket.StatusGoingAway, "")
				}
				return
			}
			wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := conn.Write(wctx, websocket.MessageText, msg)
			cancel()
			if err != nil {
				return
			}
		}
	}
}

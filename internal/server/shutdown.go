package server

import (
	"context"
	"net/http"
	"sync"
)

type streamDrain struct {
	mu       sync.Mutex
	sealed   bool
	active   int
	finished chan struct{}
	shutdown context.Context
	stop     context.CancelFunc
	abort    context.Context
	force    context.CancelFunc
}

// StopAcceptingStreams refuses new /v1 streams without disturbing open ones.
func (s *Server) StopAcceptingStreams() {
	s.v1.mu.Lock()
	s.v1.sealed = true
	s.v1.mu.Unlock()
}

// CloseStreams signals admitted handlers and returns a channel that closes
// after their cleanup. When cutoff ends, stalled stream I/O is interrupted.
func (s *Server) CloseStreams(cutoff context.Context) <-chan struct{} {
	g := &s.v1
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.finished == nil {
		g.sealed = true
		g.finished = make(chan struct{})
		if g.active == 0 {
			close(g.finished)
		} else {
			context.AfterFunc(cutoff, g.force)
			g.stop()
		}
	}
	return g.finished
}

func (g *streamDrain) wrap(next func(http.ResponseWriter, *http.Request, context.Context)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		g.mu.Lock()
		if g.sealed {
			g.mu.Unlock()
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "gateway shutting down"})
			return
		}
		if g.shutdown == nil {
			g.shutdown, g.stop = context.WithCancel(context.Background())
			g.abort, g.force = context.WithCancel(context.Background())
		}
		g.active++
		g.mu.Unlock()
		defer func() {
			g.mu.Lock()
			defer g.mu.Unlock()
			g.active--
			if g.active == 0 && g.finished != nil {
				close(g.finished)
			}
		}()

		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		stop := context.AfterFunc(g.shutdown, cancel)
		defer stop()
		next(w, r, ctx)
	}
}

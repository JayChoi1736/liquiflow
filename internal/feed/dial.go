package feed

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// Remote connects to a liquiflow-engine started with --listen and streams its
// events. On connect the engine sends hello plus a snapshot of every book, so
// after a reconnect the consumer is consistent again without replaying
// history. Connection failures are retried with backoff until ctx ends.
type Remote struct {
	// Addr is "host:port" for TCP or "unix:/path" for a Unix socket.
	Addr string
	// TokenFile authenticates TCP connections (see Dial). The engine
	// requires it for TCP; it is ignored for Unix sockets.
	TokenFile string
	// OnConnect is called once the engine has accepted a new connection,
	// before its first event; use it to drop state cached from the previous
	// connection. A refused connection calls neither hook.
	OnConnect func()
	// OnDisconnect is called when an accepted connection ends, so the
	// consumer can stop advertising stale state while the engine is
	// unreachable.
	OnDisconnect func()
}

// Run blocks until ctx is cancelled.
func (r *Remote) Run(ctx context.Context, emit func(Event)) error {
	mode := ModeTCP
	if strings.HasPrefix(r.Addr, "unix:") {
		mode = ModeUnix
	}
	st := stateLog{mode: mode, attrs: []any{"addr", Redact(r.Addr)}}

	const minBackoff, maxBackoff = 250 * time.Millisecond, 5 * time.Second
	backoff := minBackoff
	for {
		connected, err := r.runOnce(ctx, &st, emit)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if connected {
			backoff = minBackoff
		}
		st.retrying(ctx, err, backoff)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

// runOnce reports connected only once the engine has accepted the connection
// by sending its first line. A refused authentication is not a connection: it
// logs no connected or disconnected state and calls no hook, so readiness
// counters and bridge epochs do not move.
func (r *Remote) runOnce(ctx context.Context, st *stateLog, emit func(Event)) (bool, error) {
	conn, stream, err := Dial(ctx, r.Addr, r.TokenFile)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	st.connected(ctx)

	// Unblock the reader when ctx is cancelled.
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()

	if r.OnConnect != nil {
		r.OnConnect()
	}
	err = Read(ctx, stream, st.watch(ctx, emit))
	if r.OnDisconnect != nil {
		r.OnDisconnect()
	}
	if err == nil {
		err = errEngineClosed
	}
	err = fmt.Errorf("read: %w", err)
	if ctx.Err() == nil {
		st.disconnected(ctx, err)
	}
	return true, err
}

package feed

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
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
	const minBackoff, maxBackoff = 250 * time.Millisecond, 5 * time.Second
	backoff := minBackoff
	for {
		connected, err := r.runOnce(ctx, emit)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if connected {
			backoff = minBackoff
		}
		if authErr := (*AuthError)(nil); errors.As(err, &authErr) {
			slog.Error("engine refused authentication; check the engine token file", "addr", r.Addr, "reason", authErr.Reason, "retry_in", backoff)
		} else {
			slog.Warn("engine connection lost; reconnecting", "addr", r.Addr, "err", err, "in", backoff)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

func (r *Remote) runOnce(ctx context.Context, emit func(Event)) (bool, error) {
	conn, stream, err := Dial(ctx, r.Addr, r.TokenFile)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	slog.Info("connected to engine", "addr", r.Addr)

	// Unblock the reader when ctx is cancelled.
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()

	if r.OnConnect != nil {
		r.OnConnect()
	}
	err = Read(ctx, stream, emit)
	if r.OnDisconnect != nil {
		r.OnDisconnect()
	}
	if err == nil {
		err = errors.New("engine closed the connection")
	}
	return true, fmt.Errorf("read: %w", err)
}

package feed

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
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
	// OnConnect is called before reading from each new connection; use it to
	// drop state cached from the previous connection.
	OnConnect func()
	// OnDisconnect is called when a connection ends, so the consumer can stop
	// advertising stale state while the engine is unreachable.
	OnDisconnect func()
}

// Run blocks until ctx is cancelled.
func (r *Remote) Run(ctx context.Context, emit func(Event)) error {
	network, address := "tcp", r.Addr
	if path, ok := strings.CutPrefix(r.Addr, "unix:"); ok {
		network, address = "unix", path
	}

	const minBackoff, maxBackoff = 250 * time.Millisecond, 5 * time.Second
	backoff := minBackoff
	for {
		connected, err := r.runOnce(ctx, network, address, emit)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if connected {
			backoff = minBackoff
		}
		slog.Warn("engine connection lost; reconnecting", "addr", r.Addr, "err", err, "in", backoff)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

func (r *Remote) runOnce(ctx context.Context, network, address string, emit func(Event)) (bool, error) {
	d := net.Dialer{Timeout: 5 * time.Second, KeepAlive: 15 * time.Second}
	conn, err := d.DialContext(ctx, network, address)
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
	err = Read(ctx, conn, emit)
	if r.OnDisconnect != nil {
		r.OnDisconnect()
	}
	if err == nil {
		err = errors.New("engine closed the connection")
	}
	return true, fmt.Errorf("read: %w", err)
}

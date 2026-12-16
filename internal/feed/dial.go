package feed

import (
	"context"
	"fmt"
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
	mode, network, address := ModeTCP, "tcp", r.Addr
	if path, ok := strings.CutPrefix(r.Addr, "unix:"); ok {
		mode, network, address = ModeUnix, "unix", path
	}
	st := stateLog{mode: mode, attrs: []any{"addr", Redact(r.Addr)}}

	const minBackoff, maxBackoff = 250 * time.Millisecond, 5 * time.Second
	backoff := minBackoff
	for {
		connected, err := r.runOnce(ctx, network, address, &st, emit)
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

func (r *Remote) runOnce(ctx context.Context, network, address string, st *stateLog, emit func(Event)) (bool, error) {
	d := net.Dialer{Timeout: 5 * time.Second, KeepAlive: 15 * time.Second}
	conn, err := d.DialContext(ctx, network, address)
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
	err = Read(ctx, conn, st.watch(ctx, emit))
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

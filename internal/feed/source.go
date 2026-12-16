package feed

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"syscall"
	"time"
)

const maxLineBytes = 1 << 20

// Read parses NDJSON events from r and calls emit for each one until r is
// exhausted or ctx is cancelled. Malformed lines are logged and skipped.
func Read(ctx context.Context, r io.Reader, emit func(Event)) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), maxLineBytes)
	var lastSeq uint64
	for sc.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		ev, err := Parse(line)
		if err != nil {
			slog.Warn("skipping malformed engine line", "err", err)
			continue
		}
		// Live seqs are contiguous; hello starts a new sequence and snapshot
		// events repeat the current seq.
		switch {
		case ev.Type == TypeHello:
		case ev.Snapshot:
		case lastSeq != 0 && ev.Seq != lastSeq+1:
			slog.Warn("engine sequence gap", "expected", lastSeq+1, "got", ev.Seq)
		}
		lastSeq = ev.Seq
		emit(ev)
	}
	return sc.Err()
}

// Process supervises a liquiflow-engine subprocess and streams its events.
// If the engine exits it is restarted with backoff until ctx is cancelled.
type Process struct {
	Path string
	Args []string
	// OnStart is called before each (re)start; useful to reset caches since
	// the engine's sequence numbers start over.
	OnStart func()
	// OnDisconnect is called after each engine process exits, before any
	// restart; this includes the final exit when ctx is cancelled.
	OnDisconnect func()
}

// Run blocks until ctx is cancelled.
func (p *Process) Run(ctx context.Context, emit func(Event)) error {
	st := stateLog{mode: ModeProcess, attrs: []any{"path", p.Path, "args", RedactArgs(p.Args)}}
	backoff := 500 * time.Millisecond
	for {
		started := time.Now()
		err := p.runOnce(ctx, &st, emit)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if time.Since(started) > 10*time.Second {
			backoff = 500 * time.Millisecond
		}
		st.retrying(ctx, err, backoff)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 10*time.Second)
	}
}

func (p *Process) runOnce(ctx context.Context, st *stateLog, emit func(Event)) error {
	cmd := exec.CommandContext(ctx, p.Path, p.Args...)
	cmd.Stderr = os.Stderr
	// Ask the engine to stop cleanly; it flushes and exits on SIGTERM.
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 3 * time.Second

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if p.OnStart != nil {
		p.OnStart()
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start engine: %w", err)
	}
	st.connected(ctx, "pid", cmd.Process.Pid)

	readErr := Read(ctx, stdout, st.watch(ctx, emit))
	waitErr := cmd.Wait()
	if p.OnDisconnect != nil {
		p.OnDisconnect()
	}
	err = errEngineExited
	switch {
	case readErr != nil && !errors.Is(readErr, context.Canceled):
		err = readErr
	case waitErr != nil:
		err = waitErr
	}
	if ctx.Err() == nil {
		st.disconnected(ctx, err)
	}
	return err
}

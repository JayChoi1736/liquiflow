package feed

import (
	"bufio"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"syscall"
	"time"
)

// Feed connection states. Every transition of a gateway feed is logged by
// LogState as one record whose message is "feed <state>" and whose attrs
// always include "feed" (the connection mode) and "state". README section
// "Feed state logs" documents every field.
const (
	StateConnected    = "connected"    // transport is up; not serving yet
	StateReady        = "ready"        // state is complete; the gateway serves it
	StateDisconnected = "disconnected" // the transport ended
	StateUnready      = "unready"      // cached state dropped while the transport stays up (Kafka)
	StateRetrying     = "retrying"     // waiting before the next attempt
)

// Connection modes, logged as "feed".
const (
	ModeTCP     = "tcp"
	ModeUnix    = "unix"
	ModeProcess = "process"
	ModeKafka   = "kafka"
)

// LogState writes one feed state transition. attrs are extra key/value
// pairs; any "err" value is logged as its error kind ("err_kind") and its
// redacted message ("err").
func LogState(ctx context.Context, level slog.Level, mode, state string, attrs ...any) {
	out := make([]any, 0, len(attrs)+4)
	out = append(out, "feed", mode, "state", state)
	for i := 0; i+1 < len(attrs); i += 2 {
		if attrs[i] == "err" {
			if err, ok := attrs[i+1].(error); ok {
				out = append(out, "err_kind", ErrKind(err), "err", Redact(err.Error()))
				continue
			}
		}
		out = append(out, attrs[i], attrs[i+1])
	}
	slog.Log(ctx, level, "feed "+state, out...)
}

// errEngineClosed reports an orderly close by the engine (EOF);
// errEngineExited a spawned engine exiting with status 0.
var (
	errEngineClosed = errors.New("engine closed the connection")
	errEngineExited = errors.New("engine exited")
)

// ErrKind classifies err into a short stable token for log queries.
func ErrKind(err error) string {
	var (
		authErr *AuthError
		dnsErr  *net.DNSError
		exitErr *exec.ExitError
		netErr  net.Error
	)
	switch {
	case err == nil:
		return ""
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.As(err, &authErr):
		return "auth"
	case errors.Is(err, errEngineClosed), errors.Is(err, io.EOF):
		return "eof"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "refused"
	case errors.Is(err, syscall.ECONNRESET), errors.Is(err, syscall.EPIPE):
		return "reset"
	case errors.Is(err, os.ErrNotExist):
		return "not_found"
	case errors.Is(err, os.ErrPermission):
		return "permission"
	case errors.As(err, &dnsErr):
		return "dns"
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &netErr) && netErr.Timeout():
		return "timeout"
	case errors.As(err, &exitErr), errors.Is(err, errEngineExited):
		return "exit"
	case errors.Is(err, bufio.ErrTooLong):
		return "line_too_long"
	}
	return "other"
}

// userinfo matches "user:password@" or "token@" in an address or URL.
var userinfo = regexp.MustCompile(`[^\s/@,"'=]+@`)

// Redact removes credentials from s: the userinfo of addresses
// ("user:pw@host:port" becomes "REDACTED@host:port").
func Redact(s string) string { return userinfo.ReplaceAllString(s, "REDACTED@") }

// secretFlag matches flag names whose values must not be logged.
var secretFlag = regexp.MustCompile(`(?i)(pass|secret|token|credential|api[-_]?key|auth)`)

// RedactArgs returns args with credentials replaced: values of flags named
// like a secret ("--token x", "--token=x") and userinfo in any argument.
func RedactArgs(args []string) []string {
	out := make([]string, len(args))
	hideNext := false
	for i, a := range args {
		switch name, _, hasValue := strings.Cut(a, "="); {
		case hideNext:
			out[i], hideNext = "REDACTED", false
		case strings.HasPrefix(a, "-") && secretFlag.MatchString(name):
			if hasValue {
				out[i] = name + "=REDACTED"
			} else {
				out[i], hideNext = a, true
			}
		default:
			out[i] = Redact(a)
		}
	}
	return out
}

// stateLog logs the transitions of one engine feed (Remote or Process).
// attempt counts retries since the feed was last ready, so a feed that
// connects but never becomes ready keeps counting up.
type stateLog struct {
	mode    string
	attrs   []any // identify the endpoint, e.g. "addr"
	attempt int
	ready   bool
}

func (s *stateLog) log(ctx context.Context, level slog.Level, state string, attrs ...any) {
	all := append(append([]any{}, s.attrs...), "attempt", s.attempt)
	LogState(ctx, level, s.mode, state, append(all, attrs...)...)
}

func (s *stateLog) connected(ctx context.Context, attrs ...any) {
	s.ready = false
	s.log(ctx, slog.LevelInfo, StateConnected, attrs...)
}

// watch wraps emit to log StateReady at the first hello of a connection.
func (s *stateLog) watch(ctx context.Context, emit func(Event)) func(Event) {
	return func(ev Event) {
		if ev.Type == TypeHello && !s.ready {
			s.ready = true
			s.log(ctx, slog.LevelInfo, StateReady, "seq", ev.Seq)
			s.attempt = 0
		}
		emit(ev)
	}
}

func (s *stateLog) disconnected(ctx context.Context, err error) {
	s.log(ctx, slog.LevelWarn, StateDisconnected, "was_ready", s.ready, "err", err)
	s.ready = false
}

// retrying logs a refused authentication at ERROR: retrying cannot fix it
// until the token file changes.
func (s *stateLog) retrying(ctx context.Context, err error, backoff time.Duration) {
	s.attempt++
	level := slog.LevelWarn
	if ErrKind(err) == "auth" {
		level = slog.LevelError
	}
	s.log(ctx, level, StateRetrying, "backoff", backoff, "err", err)
}

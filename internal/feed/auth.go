package feed

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"time"
)

// AuthError means the engine refused the connection's authentication; the
// engine's own log has the detailed reason.
type AuthError struct{ Reason string }

func (e *AuthError) Error() string { return "engine rejected the connection: " + e.Reason }

// ReadToken returns the first token in a token file, the format the engine's
// --auth-token-file takes: one token per line, 32-256 printable characters
// without spaces; blank lines and lines starting with '#' are skipped. The
// error never contains token text.
func ReadToken(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("engine token file: %w", err)
	}
	n := 0
	for line := range strings.Lines(string(b)) {
		n++
		line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
		if line == "" || line[0] == '#' {
			continue
		}
		if len(line) < 32 || len(line) > 256 || strings.ContainsFunc(line, func(r rune) bool { return r <= ' ' || r >= 0x7f }) {
			return "", fmt.Errorf("engine token file %s line %d: a token must be 32-256 printable characters without spaces", path, n)
		}
		return line, nil
	}
	return "", fmt.Errorf("engine token file %s: no token", path)
}

// Dial connects to a liquiflow-engine started with --listen; addr is
// "host:port" or "unix:/path". Over TCP with a tokenFile it first sends
// "AUTH <token>\n" (the token file is read on every call, so rotating it needs
// no restart). Unix sockets are not authenticated and tokenFile is ignored.
//
// Dial returns once the engine has sent its first line, so a refusal is
// reported here as an *AuthError rather than as a stream event. The returned
// reader yields the whole stream, starting with that line.
func Dial(ctx context.Context, addr, tokenFile string) (net.Conn, io.Reader, error) {
	network, address := "tcp", addr
	if path, ok := strings.CutPrefix(addr, "unix:"); ok {
		network, address = "unix", path
	}
	var token string
	if network == "tcp" && tokenFile != "" {
		t, err := ReadToken(tokenFile)
		if err != nil {
			return nil, nil, err
		}
		token = t
	}
	d := net.Dialer{Timeout: 5 * time.Second, KeepAlive: 15 * time.Second}
	conn, err := d.DialContext(ctx, network, address)
	if err != nil {
		return nil, nil, err
	}
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	ok := false
	defer func() {
		if !ok {
			conn.Close()
		}
	}()

	if token != "" {
		_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		if _, err := io.WriteString(conn, "AUTH "+token+"\n"); err != nil {
			return nil, nil, fmt.Errorf("send auth: %w", err)
		}
		_ = conn.SetWriteDeadline(time.Time{})
	}
	br := bufio.NewReaderSize(conn, 64<<10)
	first, err := br.ReadBytes('\n')
	if err != nil {
		switch {
		case ctx.Err() != nil:
			err = fmt.Errorf("waiting for the engine's first line: %w", ctx.Err())
		case errors.Is(err, io.EOF):
			err = errors.New("engine closed the connection before sending data")
		}
		return nil, nil, err
	}
	var msg struct{ Type, Error string }
	if json.Unmarshal(first, &msg) == nil && msg.Type == "error" {
		return nil, nil, &AuthError{Reason: msg.Error}
	}
	ok = true
	return conn, io.MultiReader(bytes.NewReader(first), br), nil
}

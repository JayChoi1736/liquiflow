package feed

import (
	"context"
	"testing"
	"time"
)

func TestProcessNotifiesDisconnectOnExit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	connected := make(chan struct{}, 1)
	disconnected := make(chan struct{}, 1)
	p := &Process{
		Path:         "/bin/sh",
		Args:         []string{"-c", `printf '%s\n' '{"seq":1,"type":"hello","symbols":["A"]}'`},
		OnStart:      func() { connected <- struct{}{} },
		OnDisconnect: func() { disconnected <- struct{}{} },
	}
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx, func(Event) {}) }()
	select {
	case <-disconnected:
	case <-time.After(3 * time.Second):
		t.Fatal("engine exit did not notify disconnect")
	}
	select {
	case <-connected:
	default:
		t.Fatal("engine never started")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("process supervisor did not stop")
	}
}

package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"time"
)

type isolationResult struct {
	FastEvents   uint64
	FastFirstSeq uint64
	FastLastSeq  uint64
	SlowEvents   uint64
	SlowLastSeq  uint64
}

type fastState struct {
	sync.Mutex
	first, last, events uint64
	err                 error
}

// runIsolation connects a continuously reading peer first, then a peer which
// does not read for hold. It requires an EOF on the latter and live events on
// the former both before and after that EOF, with no sequence gap.
func runIsolation(ctx context.Context, network, addr string, hold time.Duration) (result isolationResult, err error) {
	dialer := net.Dialer{}
	fast, err := dialer.DialContext(ctx, network, addr)
	if err != nil {
		return result, fmt.Errorf("fast dial: %w", err)
	}
	defer fast.Close()
	slow, err := dialer.DialContext(ctx, network, addr)
	if err != nil {
		return result, fmt.Errorf("slow dial: %w", err)
	}
	defer slow.Close()
	stop := context.AfterFunc(ctx, func() { fast.Close(); slow.Close() })
	defer stop()
	state := &fastState{}
	defer func() {
		state.Lock()
		result.FastEvents, result.FastFirstSeq, result.FastLastSeq = state.events, state.first, state.last
		state.Unlock()
	}()
	go func() {
		scanner := bufio.NewScanner(fast)
		scanner.Buffer(make([]byte, 64<<10), 1<<20)
		for scanner.Scan() {
			h, ok := parseHeader(scanner.Bytes())
			if !ok {
				state.Lock()
				state.err = fmt.Errorf("fast: malformed event")
				state.Unlock()
				return
			}
			if h.Snapshot {
				continue
			}
			state.Lock()
			if state.events > 0 && h.Seq != state.last+1 {
				state.err = fmt.Errorf("fast: seq gap %d -> %d", state.last, h.Seq)
				state.Unlock()
				return
			}
			if state.events == 0 {
				state.first = h.Seq
			}
			state.events++
			state.last = h.Seq
			state.Unlock()
		}
		state.Lock()
		if err := scanner.Err(); err != nil {
			state.err = fmt.Errorf("fast read: %w", err)
		} else {
			state.err = io.EOF
		}
		state.Unlock()
	}()
	select {
	case <-time.After(hold):
	case <-ctx.Done():
		return result, fmt.Errorf("slow hold: %w", ctx.Err())
	}
	scanner := bufio.NewScanner(slow)
	scanner.Buffer(make([]byte, 64<<10), 1<<20)
	for scanner.Scan() {
		h, ok := parseHeader(scanner.Bytes())
		if !ok {
			return result, fmt.Errorf("slow: malformed event")
		}
		result.SlowEvents++
		result.SlowLastSeq = h.Seq
	}
	if err := scanner.Err(); err != nil {
		return result, fmt.Errorf("slow read: %w", err)
	}
	state.Lock()
	atDrop, before, fastErr := state.last, state.events, state.err
	state.Unlock()
	if fastErr != nil {
		return result, fmt.Errorf("fast disconnected before slow: %w", fastErr)
	}
	if before == 0 {
		return result, fmt.Errorf("fast: no live events before slow disconnect")
	}
	for {
		state.Lock()
		result.FastEvents, result.FastFirstSeq, result.FastLastSeq = state.events, state.first, state.last
		fastErr = state.err
		state.Unlock()
		if fastErr != nil {
			return result, fmt.Errorf("fast disconnected: %w", fastErr)
		}
		if result.FastLastSeq > atDrop {
			if result.FastLastSeq <= result.SlowLastSeq {
				return result, fmt.Errorf("fast: did not advance beyond slow peer's last seq %d", result.SlowLastSeq)
			}
			return result, nil
		}
		select {
		case <-ctx.Done():
			return result, fmt.Errorf("fast: no live events after slow disconnect: %w", ctx.Err())
		case <-time.After(2 * time.Millisecond):
		}
	}
}

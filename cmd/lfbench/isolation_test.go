package main

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"
)

// A controlled server proves the probe checks both peers, not just a slow EOF.
func TestIsolationRequiresFastContinuityAfterSlowDisconnect(t *testing.T) {
	for _, continueFast := range []bool{true, false} {
		t.Run(fmt.Sprint(continueFast), func(t *testing.T) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			go func() {
				fast, e := ln.Accept()
				if e != nil {
					return
				}
				defer fast.Close()
				slow, e := ln.Accept()
				if e != nil {
					return
				}
				defer slow.Close()
				fmt.Fprintln(fast, `{"seq":1,"ts":1,"type":"hello","snapshot":true}`)
				fmt.Fprintln(slow, `{"seq":1,"ts":1,"type":"hello","snapshot":true}`)
				fmt.Fprintln(fast, `{"seq":2,"ts":2,"type":"trade"}`)
				fmt.Fprintln(fast, `{"seq":3,"ts":3,"type":"trade"}`)
				slow.Close()
				if continueFast {
					time.Sleep(60 * time.Millisecond)
					fmt.Fprintln(fast, `{"seq":4,"ts":4,"type":"trade"}`)
				}
				<-time.After(300 * time.Millisecond)
			}()
			ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
			defer cancel()
			result, err := runIsolation(ctx, "tcp", ln.Addr().String(), 20*time.Millisecond)
			if continueFast && err != nil {
				t.Fatalf("result=%+v err=%v", result, err)
			}
			if !continueFast && err == nil {
				t.Fatalf("false pass: %+v", result)
			}
		})
	}
}

func TestIsolationDoesNotCountSnapshotAsContinuity(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		fast, e := ln.Accept()
		if e != nil {
			return
		}
		defer fast.Close()
		slow, e := ln.Accept()
		if e != nil {
			return
		}
		defer slow.Close()
		fmt.Fprintln(fast, `{"seq":1,"ts":1,"type":"hello","snapshot":true}`)
		fmt.Fprintln(slow, `{"seq":1,"ts":1,"type":"hello","snapshot":true}`)
		slow.Close()
		<-time.After(300 * time.Millisecond)
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	result, err := runIsolation(ctx, "tcp", ln.Addr().String(), 20*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "fast") {
		t.Fatalf("result=%+v err=%v", result, err)
	}
}

func TestIsolationReportsGapOnFastPeer(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		fast, e := ln.Accept()
		if e != nil {
			return
		}
		defer fast.Close()
		slow, e := ln.Accept()
		if e != nil {
			return
		}
		defer slow.Close()
		w := bufio.NewWriter(fast)
		fmt.Fprintln(w, `{"seq":1,"ts":1,"type":"hello","snapshot":true}`)
		fmt.Fprintln(w, `{"seq":2,"ts":2,"type":"trade"}`)
		fmt.Fprintln(w, `{"seq":4,"ts":4,"type":"trade"}`)
		w.Flush()
		fmt.Fprintln(slow, `{"seq":1,"ts":1,"type":"hello","snapshot":true}`)
		slow.Close()
		<-time.After(300 * time.Millisecond)
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	result, err := runIsolation(ctx, "tcp", ln.Addr().String(), 20*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "gap") {
		t.Fatalf("result=%+v err=%v", result, err)
	}
}

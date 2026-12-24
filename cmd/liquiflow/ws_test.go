package main

import (
	"flag"
	"io"
	"testing"
	"time"
)

func TestWSFlags(t *testing.T) {
	parse := func(args ...string) (c wsConfig, err error) {
		fs := flag.NewFlagSet("", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		c.flags(fs)
		if err := fs.Parse(args); err != nil {
			return c, err
		}
		return c, c.check()
	}

	c, err := parse()
	if err != nil {
		t.Fatal(err)
	}
	if c.MaxStreams != 1024 || c.maxMessages != 5 || c.ConnectLimit != 300 || c.MaxLifetime != 24*time.Hour ||
		c.PingInterval != 20*time.Second || c.PongTimeout != time.Minute || c.MaxConnections != 11_000 || c.AcceptRate != 2000 ||
		c.MaxQueueAge != 5*time.Second || c.FlushInterval != 20*time.Millisecond || c.drain != 30*time.Second {
		t.Errorf("defaults: %+v", c)
	}
	if _, ok := c.RequestMemory.Reserve(256<<20 + 1); ok {
		t.Error("the request memory has no limit of 256 MiB")
	}

	c, err = parse("-ws-max-streams", "0", "-request-memory", "0")
	if err != nil {
		t.Fatal(err)
	}
	if c.MaxStreams != 0 || c.RequestMemory != nil {
		t.Errorf("got %+v", c)
	}

	for _, args := range [][]string{{"-ws-max-messages", "-1"}, {"-drain", "-1s"}, {"-request-memory", "-1"}} {
		if _, err := parse(args...); err == nil {
			t.Errorf("%v is accepted", args)
		}
	}
}

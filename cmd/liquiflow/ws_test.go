package main

import (
	"flag"
	"io"
	"net/netip"
	"slices"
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
		c.MaxQueueAge != 5*time.Second || c.FlushInterval != 20*time.Millisecond || c.drain != 30*time.Second || c.TrustedProxies != nil {
		t.Errorf("defaults: %+v", c)
	}
	if _, ok := c.RequestMemory.Reserve(256<<20 + 1); ok {
		t.Error("the request memory has no limit of 256 MiB")
	}

	c, err = parse("-ws-max-streams", "0", "-request-memory", "0", "-trusted-proxies", "10.1.2.3/8, 192.0.2.7,2001:db8::/32")
	if err != nil {
		t.Fatal(err)
	}
	want := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("192.0.2.7/32"), netip.MustParsePrefix("2001:db8::/32")}
	if c.MaxStreams != 0 || c.RequestMemory != nil || !slices.Equal(c.TrustedProxies, want) {
		t.Errorf("got %+v", c)
	}

	for _, args := range [][]string{{"-ws-max-messages", "-1"}, {"-drain", "-1s"}, {"-request-memory", "-1"}, {"-trusted-proxies", "proxy"}, {"-trusted-proxies", ""}} {
		if _, err := parse(args...); err == nil {
			t.Errorf("%v is accepted", args)
		}
	}
}

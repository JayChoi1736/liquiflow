package main

import (
	"errors"
	"flag"
	"net/netip"
	"strings"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/budget"
	"github.com/JayChoi1736/liquiflow/internal/fanout"
)

// drainDelay is how long a gateway that stops keeps its connections, so that
// load balancers notice /readyz first.
const drainDelay = 5 * time.Second

// wsConfig has the limits of the WebSocket connections of the spot API.
type wsConfig struct {
	fanout.Options
	maxMessages     int
	requestMemoryMB int
	drain           time.Duration
}

// flags defines the flags of c with the documented defaults.
func (c *wsConfig) flags(fs *flag.FlagSet) {
	c.Options = fanout.DefaultOptions()
	o := &c.Options
	fs.IntVar(&o.MaxStreams, "ws-max-streams", o.MaxStreams, "streams per connection of the spot API; 0 for no limit, as with the other -ws limits")
	fs.IntVar(&c.maxMessages, "ws-max-messages", 5, "messages per second that a client may send, with ping and pong; more close the connection")
	fs.IntVar(&o.ConnectLimit, "ws-connect-limit", o.ConnectLimit, "connection attempts per client IP in 5 minutes")
	fs.DurationVar(&o.MaxLifetime, "ws-max-lifetime", o.MaxLifetime, "close a connection after this time")
	fs.DurationVar(&o.PingInterval, "ws-ping-interval", o.PingInterval, "time between two pings")
	fs.DurationVar(&o.PongTimeout, "ws-pong-timeout", o.PongTimeout, "close a connection that has not answered a ping for this time")
	fs.IntVar(&o.MaxConnections, "ws-max-connections", o.MaxConnections, "open connections of this gateway")
	fs.IntVar(&o.AcceptRate, "ws-accept-rate", o.AcceptRate, "new connections per second, for all clients together")
	fs.DurationVar(&o.MaxQueueAge, "ws-max-queue-age", o.MaxQueueAge, "close a connection that has not taken a message for this time")
	fs.DurationVar(&o.FlushInterval, "ws-flush-interval", o.FlushInterval, "shortest time between two writes to one connection; messages in between share a write")
	fs.IntVar(&c.requestMemoryMB, "request-memory", 256, "MiB for long requests and replies of all clients together; 0 for no limit")
	fs.Func("trusted-proxies", "comma-separated networks whose X-Forwarded-For header is believed, e.g. 10.0.0.0/8", func(s string) (err error) {
		o.TrustedProxies, err = parseNetworks(s)
		return err
	})
	fs.DurationVar(&c.drain, "drain", 30*time.Second, "after SIGTERM, close the connections of the spot API evenly over this time; 0 closes them at once")
}

// check returns why c cannot be used, and otherwise prepares it.
func (c *wsConfig) check() error {
	for _, n := range []int64{
		int64(c.MaxStreams), int64(c.maxMessages), int64(c.ConnectLimit), int64(c.MaxLifetime), int64(c.PingInterval), int64(c.PongTimeout),
		int64(c.MaxConnections), int64(c.AcceptRate), int64(c.MaxQueueAge), int64(c.FlushInterval), int64(c.requestMemoryMB), int64(c.drain),
	} {
		if n < 0 {
			return errors.New("the -ws limits, -request-memory and -drain must not be negative")
		}
	}
	c.RequestMemory = budget.New(int64(c.requestMemoryMB) << 20)
	return nil
}

func parseNetworks(s string) (networks []netip.Prefix, err error) {
	for part := range strings.SplitSeq(s, ",") {
		part = strings.TrimSpace(part)
		network, err := netip.ParsePrefix(part)
		if err != nil {
			ip, ipErr := netip.ParseAddr(part)
			if ipErr != nil {
				return nil, err
			}
			network = netip.PrefixFrom(ip, ip.BitLen())
		}
		networks = append(networks, network.Masked())
	}
	return networks, nil
}

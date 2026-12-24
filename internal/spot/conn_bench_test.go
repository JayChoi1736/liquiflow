//go:build unix

package spot

import (
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/fanout"
	"github.com/JayChoi1736/liquiflow/internal/fanout/fanouttest"
)

// The streams of the reference load in docs/capacity-10k.md, and the SBE
// streams with the same data.
const (
	referenceJSON = "/ws/btcusdt@aggTrade/btcusdt@bookTicker/btcusdt@depth@100ms"
	referenceSBE  = "/ws/btcusdt@trade/btcusdt@bestBidAsk/btcusdt@depth"
)

// benchGateway returns a gateway and a function that opens connections to it.
func benchGateway(b *testing.B, path string) (g *gateway, open func(n int) []*fanouttest.Client) {
	g = servingWithoutTimer(b, func(o *fanout.Options) { o.ConnectLimit = 0 })
	g.streams.MaxMessages = 0
	url := g.url
	if path == referenceSBE {
		url = g.sbeURL
	}
	return g, func(n int) (clients []*fanouttest.Client) {
		for range n {
			clients = append(clients, fanouttest.Dial(b, strings.TrimPrefix(url, "http://"), path))
		}
		return clients
	}
}

func (g *gateway) connections() int {
	return int(g.streams.Registry.Metrics()[0].Value)
}

func (g *gateway) hangUp(clients []*fanouttest.Client, left int) {
	for _, c := range clients {
		c.Close()
	}
	for g.connections() > left {
		time.Sleep(time.Millisecond)
	}
	g.opening.Wait()
}

// BenchmarkIdleClient returns what a client of the reference load costs while
// it waits for the next message. The stack is that of a connection which has
// just worked. The garbage collector would make an idle one smaller.
func BenchmarkIdleClient(b *testing.B) {
	for name, path := range map[string]string{"json": referenceJSON, "sbe": referenceSBE} {
		b.Run(name, func(b *testing.B) {
			const conns = 49
			g, open := benchGateway(b, path)
			after := time.Duration(0)
			trade := func(clients []*fanouttest.Client) {
				for range 10 {
					after += 200 * time.Millisecond // ends the windows of the depth streams
					g.trade(after, "BTC-USD", 6500000, 10, "buy")
					bid := fmt.Sprintf(`,"sym":"BTC-USD","u":%d,"bids":[[6500000,%d]],"asks":[]`, g.streams.last("BTC-USD")+1, after.Milliseconds())
					g.event(after, "level", bid)
					for _, c := range clients {
						c.Settle()
					}
				}
			}
			// One connection before the baseline pays for what all of them share.
			first := open(1)
			trade(first)
			var sum fanouttest.Memory
			for b.Loop() {
				before := fanouttest.LiveMemory()
				clients := open(conns)
				trade(append(clients, first...))
				busy := fanouttest.UsedMemory()
				sum.Heap += fanouttest.LiveMemory().PerConn(before, conns).Heap
				sum.Stack += busy.PerConn(before, conns).Stack
				g.hangUp(clients, len(first))
			}
			b.ReportMetric(sum.Heap/float64(b.N), "heap-B/conn")
			b.ReportMetric(sum.Stack/float64(b.N), "busy-stack-B/conn")
			b.ReportMetric(0, "ns/op") // most of it is the flush interval
		})
	}
}

// BenchmarkOpen accepts 50 connections with the streams of the reference load.
// The result is the CPU time in the median round for the TCP connection, the
// upgrade and the subscriptions. It contains the client's side.
func BenchmarkOpen(b *testing.B) {
	const conns = 50
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	g, open := benchGateway(b, referenceJSON)
	var rounds []int64
	for b.Loop() {
		start := fanouttest.CPUTime(b)
		clients := open(conns)
		g.opening.Wait()
		rounds = append(rounds, fanouttest.CPUTime(b)-start)
		if n := g.connections(); n != conns {
			b.Fatalf("%d connections", n)
		}
		g.hangUp(clients, 0)
	}
	b.ReportMetric(float64(fanouttest.Median(rounds))/conns, "cpu-ns/conn")
}

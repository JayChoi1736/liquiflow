package spot

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/fanout"
	"github.com/JayChoi1736/liquiflow/internal/feed/feedtest"
)

// collector keeps what a client receives.
type collector struct {
	*client
	replies chan struct{}
	done    chan struct{}
	got     []string // may be read after done
}

func collect(client *client) *collector {
	c := &collector{client: client, replies: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(c.done)
		for {
			_, msg, err := c.conn.Read(c.Context())
			if err != nil {
				return
			}
			if strings.HasPrefix(string(msg), `{"result":`) {
				c.replies <- struct{}{}
				continue
			}
			c.got = append(c.got, string(msg))
		}
	}()
	return c
}

// catchUp waits until the client has everything that was sent to it.
func (c *collector) catchUp() {
	c.Helper()
	c.send(`{"method":"LIST_SUBSCRIPTIONS","id":1}`)
	select {
	case <-c.replies:
	case <-c.done:
		c.Fatal("the connection has ended")
	}
}

// A gateway that begins to read the log later sends the same bytes for the
// same records, and the depth updates of a connection have no gap, also when
// the bridge or the engine has restarted.
func TestGatewaysSendTheSame(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	// Every message is written at once and read before the next step. No message
	// of a latest-value stream is then replaced.
	atOnce := func(o *fanout.Options) { o.FlushInterval = 0 }
	first, second := newGateway(t, true, atOnce), newGateway(t, true, atOnce)
	first.streams.MaxMessages, second.streams.MaxMessages = 0, 0
	e := feedtest.New(1, 1_798_074_011_526_000, "BTC-USD", "ETH-USD")
	epoch := 0
	record := func(lines []string) {
		for _, line := range lines {
			for _, g := range []*gateway{first, second} {
				if g == second && epoch == 0 {
					continue // it is not running yet
				}
				g.epoch = fmt.Sprintf("%08d", epoch)
				g.line(line)
			}
		}
	}
	step := func() []string {
		e.Now += rng.Int64N(int64(10 * time.Millisecond))
		return e.Step()
	}
	const path = "/stream?streams=btcusdt@depth@100ms/btcusdt@depth/btcusdt@depth5/btcusdt@depth20@100ms/btcusdt@bookTicker/btcusdt@trade/btcusdt@aggTrade/ethusdt@depth@100ms"

	record(e.Snapshot())
	for range 300 {
		record(step())
	}
	clients := []*collector{collect(first.dial(path)), collect(first.dialSBE("/ws/" + sbeStreamNames))}
	for i := range 3000 {
		record(step())
		if i%500 == 499 {
			for range rng.IntN(20) {
				step() // nobody records this
			}
			if i%1000 == 999 {
				next := feedtest.New(uint64(i), e.LastID()+1+rng.Int64N(1000), "BTC-USD", "ETH-USD")
				next.Now = max(next.Now, e.Now)
				e = next
			}
			epoch++
			record(e.Snapshot())
		}
		if len(clients) == 2 && second.streams.State.Err() == nil {
			clients = append(clients, collect(second.dial(path)), collect(second.dialSBE("/ws/"+sbeStreamNames)))
		}
		for _, c := range clients {
			c.catchUp()
		}
	}
	for i, c := range clients {
		c.catchUp()
		_ = c.conn.CloseNow()
		<-c.done
		if i%2 == 0 {
			checkContiguous(t, c.got)
		}
	}

	for i, format := range []string{"JSON", "SBE"} {
		sent := map[string]bool{}
		for _, msg := range clients[i].got {
			sent[msg] = true
		}
		for _, msg := range clients[i+2].got {
			if !sent[msg] {
				t.Fatalf("%s: only the second gateway has sent %q", format, msg)
			}
		}
		if n := len(clients[i+2].got); n < 1000 {
			t.Fatalf("%s: the second gateway has sent only %d messages", format, n)
		}
	}
}

// checkContiguous checks that each depth update continues the one before it.
func checkContiguous(t *testing.T, messages []string) {
	t.Helper()
	last := map[string]int64{}
	for _, msg := range messages {
		var m struct {
			Stream string
			Data   struct {
				Type  string `json:"e"`
				Time  int64  `json:"E"`
				First int64  `json:"U"`
				Last  int64  `json:"u"`
			}
		}
		if err := json.Unmarshal([]byte(msg), &m); err != nil {
			t.Fatalf("%v in %s", err, msg)
		}
		if m.Data.Type != "depthUpdate" {
			continue
		}
		if before := last[m.Stream]; before != 0 && m.Data.First != before+1 || m.Data.Last < m.Data.First {
			t.Fatalf("update %d is followed by %s", before, msg)
		}
		last[m.Stream] = m.Data.Last
	}
	if len(last) != 3 {
		t.Fatalf("depth updates of %v", last)
	}
}

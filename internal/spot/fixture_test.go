package spot

import (
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/JayChoi1736/liquiflow/internal/fanout"
	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/market"
)

func TestMain(m *testing.M) {
	slog.SetDefault(slog.New(slog.DiscardHandler))
	os.Exit(m.Run())
}

// second is a full second of engine time.
const second = int64(1_798_074_011_000_000_000)

const instruments = `[{"sym":"BTC-USD","base":"BTC","quote":"USDT","px_dec":2,"qty_dec":5,"min_px":1,"px_step":1,"min_qty":10,"qty_step":10},` +
	`{"sym":"ETH-USD","base":"ETH","quote":"USDT","px_dec":2,"qty_dec":4,"min_px":1,"px_step":1,"min_qty":10,"qty_step":10}]`

// gateway is a server with the streams and the state behind them. The test
// applies the events of the engine.
type gateway struct {
	*testing.T
	streams *Streams
	url     string
	seq     int
	epoch   string
}

func newGateway(t *testing.T, kafka bool, limits func(*fanout.Options)) *gateway {
	t.Helper()
	o := fanout.DefaultOptions()
	if limits != nil {
		limits(&o)
	}
	s := &Streams{Registry: fanout.New(o), MaxMessages: 5}
	s.State = market.NewState(s, market.Config{Source: market.SourceAny, Kafka: kafka})
	mux := http.NewServeMux()
	s.Handle(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(func() {
		s.Registry.CloseAll(1001, "")
		srv.Close()
	})
	return &gateway{T: t, streams: s, url: srv.URL, epoch: "1"}
}

// line applies a line of the engine.
func (g *gateway) line(line string) {
	g.Helper()
	ev, err := feed.Parse([]byte(line))
	if err != nil {
		g.Fatal(err)
	}
	ev.Epoch = g.epoch
	g.streams.State.Apply(ev)
}

// event applies a live event with this time after the full second.
func (g *gateway) event(after time.Duration, typ, fields string) {
	g.Helper()
	g.seq++
	g.line(fmt.Sprintf(`{"seq":%d,"ts":%d,"type":"%s"%s}`, g.seq, second+int64(after), typ, fields))
}

// begin applies the snapshot of a new connection to the engine.
func (g *gateway) begin(after time.Duration, instruments string, books ...string) {
	g.Helper()
	snapshot := func(typ, fields string) {
		g.line(fmt.Sprintf(`{"seq":%d,"ts":%d,"type":"%s","snapshot":true%s}`, g.seq, second+int64(after), typ, fields))
	}
	snapshot("hello", `,"symbols":[],"run":"a","id_base":100,"last_id":900,"instruments":`+instruments)
	for _, book := range books {
		snapshot("book", book)
	}
}

const (
	btcBook = `,"sym":"BTC-USD","u":500,"tid":300,"aid":200,"bids":[[6500000,30],[6499900,10]],"asks":[[6500100,20]]`
	ethBook = `,"sym":"ETH-USD","u":400,"tid":310,"aid":210,"bids":[],"asks":[[350000,10]]`
)

// serving returns a gateway with two books that answers.
func serving(t *testing.T, limits func(*fanout.Options)) *gateway {
	t.Helper()
	g := newGateway(t, false, limits)
	g.begin(-time.Millisecond, instruments, btcBook, ethBook)
	g.event(0, "heartbeat", "")
	if err := g.streams.State.Err(); err != nil {
		t.Fatal(err)
	}
	return g
}

type client struct {
	*testing.T
	conn *websocket.Conn
}

func (g *gateway) dial(path string) *client {
	g.Helper()
	conn, _, err := websocket.Dial(g.Context(), g.url+path, &websocket.DialOptions{HTTPHeader: http.Header{"X-Mbx-Apikey": {"ignored"}}})
	if err != nil {
		g.Fatal(err)
	}
	conn.SetReadLimit(1 << 20)
	g.Cleanup(func() { _ = conn.CloseNow() })
	return &client{g.T, conn}
}

func (c *client) read() string {
	c.Helper()
	typ, msg, err := c.conn.Read(c.Context())
	if err != nil {
		c.Fatal(err)
	}
	if typ != websocket.MessageText {
		c.Fatalf("got a message of type %v", typ)
	}
	return string(msg)
}

// want reads one message for each line.
func (c *client) want(lines ...string) {
	c.Helper()
	for _, line := range lines {
		if got := c.read(); got != line {
			c.Fatalf("\n got %s\nwant %s", got, line)
		}
	}
}

func (c *client) send(msg string) {
	c.Helper()
	if err := c.conn.Write(c.Context(), websocket.MessageText, []byte(msg)); err != nil {
		c.Fatal(err)
	}
}

func (c *client) ask(msg, reply string) {
	c.Helper()
	c.send(msg)
	if got := c.read(); got != reply {
		c.Fatalf("%s\n got %s\nwant %s", msg, got, reply)
	}
}

// wantClose reads until the server closes the connection.
func (c *client) wantClose(code websocket.StatusCode) {
	c.Helper()
	for {
		if _, _, err := c.conn.Read(c.Context()); err != nil {
			if got := websocket.CloseStatus(err); got != code {
				c.Fatalf("the connection ended with %v, want code %d", err, code)
			}
			return
		}
	}
}

func list(names []string) string { return `["` + strings.Join(names, `","`) + `"]` }

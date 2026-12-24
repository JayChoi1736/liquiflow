package main

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/JayChoi1736/liquiflow/internal/fanout"
	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/feed/feedtest"
	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/spot"
	"github.com/JayChoi1736/liquiflow/internal/stats"
)

func TestDecimal(t *testing.T) {
	for _, tt := range []struct {
		mantissa int64
		exponent int8
		want     string
	}{
		{6_500_000_000_000, -8, "65000.00000000"},
		{10_000, -8, "0.00010000"},
		{0, -8, "0.00000000"},
		{9_223_372_036_854_775_807, -8, "92233720368.54775807"},
		{15, -1, "1.5"},
		{15, 0, "15"},
		{15, 2, "1500"},
	} {
		if got := decimal(tt.mantissa, tt.exponent); got != tt.want {
			t.Errorf("%d × 10^%d is %s, want %s", tt.mantissa, tt.exponent, got, tt.want)
		}
	}
}

// A message that is cut off anywhere is an error, and fields that a later
// version of the schema adds to a block are skipped.
func TestDecodeOtherLengths(t *testing.T) {
	msg := []byte{
		18, 0, 0x10, 0x27, 1, 0, 0, 0, // block length, template 10000, schema 1:0
		1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0xf8, 0xfe, // times and exponents
		25, 0, 1, 0, 0, 0, // one trade
		7, 0, 0, 0, 0, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0, 9, 0, 0, 0, 0, 0, 0, 0, 1,
		2, 'A', 'B',
	}
	const want = `{"EventTime":1,"TransactTime":2,"PriceExponent":-8,"QtyExponent":-2,"Trades":[{"ID":7,"Price":8,"Qty":9,"IsBuyerMaker":true}],"Symbol":"AB"}`
	check := func(msg []byte) {
		t.Helper()
		event, err := decode(msg)
		if got, _ := json.Marshal(event); err != nil || string(got) != want {
			t.Errorf("got %s, %v", got, err)
		}
	}
	check(msg)
	for n := range msg {
		if event, err := decode(msg[:n]); err == nil {
			t.Errorf("%d of %d bytes are decoded as %v", n, len(msg), event)
		}
	}
	more := []byte{0xaa, 0xaa}
	check(slices.Concat([]byte{20}, msg[1:26], more, []byte{27}, msg[27:57], more, msg[57:]))
}

// follow prints and records what a gateway sends, and says why it has ended.
func TestFollow(t *testing.T) {
	best := []byte{50, 0, 0x11, 0x27, 1, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0, 0xfe, 0xff}
	for _, v := range []byte{101, 20, 102, 30} {
		best = append(best, v, 0, 0, 0, 0, 0, 0, 0)
	}
	best = append(best, 2, 'A', 'B')
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		_ = conn.Write(r.Context(), websocket.MessageBinary, best)
		_ = conn.Write(r.Context(), websocket.MessageText, []byte(`{"e":"serverShutdown"}`))
		_ = conn.Close(websocket.StatusGoingAway, "")
	}))
	defer srv.Close()
	var out, frames strings.Builder
	if err := follow(t.Context(), srv.URL, &out, &frames); websocket.CloseStatus(err) != websocket.StatusGoingAway {
		t.Errorf("follow has ended with %v", err)
	}
	if want := "AB best prices 5: bid 1.01 (2.0), ask 1.02 (3.0)\n{\"e\":\"serverShutdown\"}\n"; out.String() != want {
		t.Errorf("got %s", out.String())
	}
	want := fmt.Sprintf(`{"hex":"%x","want":{"fields":{"EventTime":1,"BookUpdateID":5,"PriceExponent":-2,"QtyExponent":-1,`+
		`"BidPrice":101,"BidQty":20,"AskPrice":102,"AskQty":30,"Symbol":"AB"},"message":"BestBidAskStreamEvent"}}`+"\n", best)
	if frames.String() != want {
		t.Errorf("got  %s\nwant %s", frames.String(), want)
	}
}

// The SBE streams have the IDs, times, prices and quantities of the JSON
// streams.
func TestSameAsJSON(t *testing.T) {
	slog.SetDefault(slog.New(slog.DiscardHandler))
	streams := &spot.Streams{Registry: fanout.New(fanout.DefaultOptions())}
	streams.Stats, streams.State = stats.New(streams, market.Config{Source: market.SourceAny}, nil)
	mux := http.NewServeMux()
	streams.Handle(mux)
	jsonServer, sbeServer := httptest.NewServer(mux), httptest.NewServer(streams.SBEHandler())
	defer jsonServer.Close()
	defer sbeServer.Close()

	engine := feedtest.New(1, 1_798_074_011_526_000, "BTC-USD", "ETH-USD")
	apply := func(lines []string) {
		for _, line := range lines {
			ev, err := feed.Parse([]byte(line))
			if err != nil {
				t.Fatal(err)
			}
			streams.State.Apply(ev)
		}
	}
	run := func(steps int) {
		for range steps {
			engine.Now += int64(3 * time.Millisecond)
			apply(engine.Step())
			time.Sleep(100 * time.Microsecond) // the clients must keep up
		}
	}
	apply(engine.Snapshot())
	run(400) // more than a second
	equal := compare(t, jsonServer.URL, sbeServer.URL, func() { run(2000) })
	for stream, least := range map[string]int{"trade": 500, "bookTicker": 20, "depth@100ms": 30, "depth20@100ms": 30} {
		if equal[stream] < least {
			t.Errorf("only %d messages of %s are equal", equal[stream], stream)
		}
	}
}

// TestRunningGateway compares the streams of a real gateway. LIQUIFLOW_SPOT_URL
// is the base URL of its -addr, for example http://127.0.0.1:8080, and
// LIQUIFLOW_SBE_URL that of its -sbe-addr. LIQUIFLOW_FOR is the duration.
func TestRunningGateway(t *testing.T) {
	jsonURL, sbeURL := os.Getenv("LIQUIFLOW_SPOT_URL"), os.Getenv("LIQUIFLOW_SBE_URL")
	if jsonURL == "" || sbeURL == "" {
		t.Skip("set LIQUIFLOW_SPOT_URL and LIQUIFLOW_SBE_URL to run it")
	}
	duration, err := time.ParseDuration(cmp.Or(os.Getenv("LIQUIFLOW_FOR"), "10s"))
	if err != nil {
		t.Fatal(err)
	}
	equal := compare(t, jsonURL, sbeURL, func() { time.Sleep(duration) })
	for _, stream := range []string{"trade", "bookTicker", "depth@100ms", "depth20@100ms"} {
		if equal[stream] == 0 {
			t.Errorf("no message of %s could be compared", stream)
		}
	}
}

// jsonEvent is a message of any of the JSON streams in compare. encoding/json
// ignores the case of a name that has no field of its own, so e and M have one.
type jsonEvent struct {
	Stream string
	Data   struct {
		Type         string `json:"e"`
		Time         int64  `json:"E"`
		Symbol       string `json:"s"`
		TradeID      int64  `json:"t"`
		TradeTime    int64  `json:"T"`
		Price        string `json:"p"`
		Qty          string `json:"q"`
		BuyerMaker   bool   `json:"m"`
		Ignore       bool   `json:"M"`
		FirstID      int64  `json:"U"`
		LastID       int64  `json:"u"`
		LastUpdateID int64  `json:"lastUpdateId"`

		Bids side `json:"bids"`
		Asks side `json:"asks"`

		B      json.RawMessage `json:"b"` // a price in bookTicker, levels in depthUpdate
		A      json.RawMessage `json:"a"`
		BidQty string          `json:"B"`
		AskQty string          `json:"A"`
	}
}

type side [][2]string

// compare subscribes to the JSON and to the SBE streams of BTCUSDT, waits for
// run, and compares what both have sent. It returns the number of equal
// messages of each JSON stream.
func compare(t *testing.T, jsonURL, sbeURL string, run func()) map[string]int {
	t.Helper()
	// What the SBE streams have sent, by ID.
	trades, best, books := map[int64]string{}, map[int64]string{}, map[int64]string{}
	var diffs []*DepthDiffStreamEvent
	// The SBE connection begins earlier and ends later than the other one.
	finishSBE := receive(t, sbeURL+"/ws", "btcusdt@trade/btcusdt@bestBidAsk/btcusdt@depth/btcusdt@depth20", func(typ websocket.MessageType, msg []byte) {
		event, err := decode(msg)
		if typ != websocket.MessageBinary || err != nil {
			t.Errorf("frame of type %v: %v: %x", typ, err, msg)
		}
		switch e := event.(type) {
		case *TradesStreamEvent:
			for _, tr := range e.Trades {
				trades[tr.ID] = fmt.Sprint(e.EventTime, e.Symbol, e.price(tr.Price), e.qty(tr.Qty), e.TransactTime, tr.IsBuyerMaker)
			}
		case *BestBidAskStreamEvent:
			best[e.BookUpdateID] = fmt.Sprintf("%s %q %q %q %q", e.Symbol, e.price(e.BidPrice), e.qty(e.BidQty), e.price(e.AskPrice), e.qty(e.AskQty))
		case *DepthSnapshotStreamEvent:
			books[e.BookUpdateID] = fmt.Sprint(e.side(e.Bids), e.side(e.Asks))
		case *DepthDiffStreamEvent:
			if n := len(diffs); n > 0 && e.FirstBookUpdateID != diffs[n-1].LastBookUpdateID+1 {
				t.Errorf("update %d is followed by %v", diffs[n-1].LastBookUpdateID, e)
			}
			diffs = append(diffs, e)
		}
	})
	var events []jsonEvent
	finishJSON := receive(t, jsonURL+"/stream?timeUnit=MICROSECOND", "btcusdt@trade/btcusdt@bookTicker/btcusdt@depth@100ms/btcusdt@depth20@100ms", func(_ websocket.MessageType, msg []byte) {
		var e jsonEvent
		if err := json.Unmarshal(msg, &e); err != nil {
			t.Errorf("%v: %s", err, msg)
		}
		events = append(events, e)
	})
	run()
	finishJSON()
	finishSBE()

	equal, all := map[string]int{}, map[string]int{}
	for _, e := range events {
		var got, want string
		ordered := true // else the SBE client gets fewer messages if it is behind
		_, stream, _ := strings.Cut(e.Stream, "@")
		switch d := e.Data; stream {
		case "trade":
			got = trades[d.TradeID]
			want = fmt.Sprint(d.Time, d.Symbol, d.Price, d.Qty, d.TradeTime, d.BuyerMaker)
		case "bookTicker":
			got, ordered = best[d.LastID], false
			want = fmt.Sprintf("%s %s %q %s %q", d.Symbol, d.B, d.BidQty, d.A, d.AskQty)
		case "depth20@100ms":
			got, ordered = books[d.LastUpdateID], false
			want = fmt.Sprint(d.Bids, d.Asks)
		case "depth@100ms":
			var bids, asks side
			if err := cmp.Or(json.Unmarshal(d.B, &bids), json.Unmarshal(d.A, &asks)); err != nil {
				t.Error(err)
			}
			got = join(diffs, d.FirstID, d.LastID)
			want = fmt.Sprint(d.Time, d.Symbol, last(bids), last(asks))
			ordered = equal[stream] > 0 // the first one can begin before the subscription
		}
		all[stream]++
		switch {
		case got == want:
			equal[stream]++
		case got != "" || ordered:
			t.Errorf("%s: SBE has\n %s and JSON has\n %s", stream, got, want)
		}
	}
	t.Logf("%v of %v JSON messages are equal to SBE messages", equal, all)
	return equal
}

func (e exponents) side(levels []Level) side {
	out := side{}
	for _, l := range levels {
		out = append(out, [2]string{e.price(l.Price), e.qty(l.Qty)})
	}
	return out
}

// last returns the last quantity for each price.
func last(levels side) map[string]string {
	out := map[string]string{}
	for _, l := range levels {
		out[l[0]] = l[1]
	}
	return out
}

// join returns the updates from first to end as one update, or "" if diffs do
// not have exactly these. A window of 100 ms ends where one of 10 ms ends.
func join(diffs []*DepthDiffStreamEvent, first, end int64) string {
	begin := slices.IndexFunc(diffs, func(e *DepthDiffStreamEvent) bool { return e.FirstBookUpdateID == first })
	if begin < 0 {
		return ""
	}
	var bids, asks side
	for _, e := range diffs[begin:] {
		bids, asks = append(bids, e.side(e.Bids)...), append(asks, e.side(e.Asks)...)
		if e.LastBookUpdateID == end {
			return fmt.Sprint(e.EventTime, e.Symbol, last(bids), last(asks))
		}
	}
	return ""
}

// receive subscribes to streams and passes each message on until finish has
// got the reply to another request, which comes after everything before it.
func receive(t *testing.T, url, streams string, message func(websocket.MessageType, []byte)) (finish func()) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	t.Cleanup(cancel)
	conn, _, err := websocket.Dial(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.CloseNow() })
	conn.SetReadLimit(16 << 20)
	send := func(request string) {
		if err := conn.Write(ctx, websocket.MessageText, []byte(request)); err != nil {
			t.Error(err)
		}
	}
	untilReply := func() {
		for {
			typ, msg, err := conn.Read(ctx)
			if err != nil {
				t.Error(err)
				return
			}
			if typ == websocket.MessageText && strings.HasPrefix(string(msg), `{"result":`) {
				return
			}
			message(typ, msg)
		}
	}
	send(`{"method":"SUBSCRIBE","params":["` + strings.ReplaceAll(streams, "/", `","`) + `"],"id":1}`)
	untilReply()
	done := make(chan struct{})
	go func() { defer close(done); untilReply() }()
	return func() { send(`{"method":"LIST_SUBSCRIPTIONS","id":2}`); <-done }
}

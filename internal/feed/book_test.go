package feed

import (
	"errors"
	"strings"
	"testing"
)

func event(t *testing.T, line string) Event {
	t.Helper()
	ev, err := Parse([]byte(line))
	if err != nil {
		t.Fatal(err)
	}
	return ev
}

func TestBookFollowsLevels(t *testing.T) {
	b, err := ParseBook(event(t, `{"seq":4,"ts":9,"type":"book","snapshot":true,"sym":"A","u":10,"tid":7,"aid":6,"bids":[[100,5],[99,1]],"asks":[[101,2]]}`))
	if err != nil {
		t.Fatal(err)
	}
	if b.U != 10 || b.TradeID != 7 || b.AggID != 6 {
		t.Fatalf("book %+v", b)
	}
	for _, line := range []string{
		`{"seq":5,"type":"level","sym":"A","u":11,"bids":[[100,0],[98,3]],"asks":[]}`,         // removes and adds
		`{"seq":6,"type":"level","sym":"A","u":12,"bids":[],"asks":[[101,7],[1000000000,1]]}`, // changes, far from the top
	} {
		if err := b.Apply(event(t, line)); err != nil {
			t.Fatal(err)
		}
	}
	const want = `"bids":[[99,1],[98,3]],"asks":[[101,7],[1000000000,1]]`
	if got := string(b.AppendLevels(nil)); got != want || b.U != 12 {
		t.Fatalf("%s at %d, want %s at 12", got, b.U, want)
	}
	for _, u := range []string{"12", "14", "0"} { // repeated, skipped, missing
		if err := b.Apply(event(t, `{"seq":7,"type":"level","sym":"A","u":`+u+`,"bids":[[99,0]],"asks":[]}`)); !errors.Is(err, ErrUpdateGap) {
			t.Errorf("u %s: %v", u, err)
		}
	}
	for _, line := range []string{
		`{"seq":7,"type":"level","sym":"A","u":13,"bids":[["99",0]],"asks":[]}`,
		`{"seq":7,"type":"depth","sym":"A","u":13,"bids":[[99,0,1]],"asks":[]}`,
	} {
		if err := b.Apply(event(t, line)); err == nil {
			t.Errorf("%s was applied", line)
		}
	}
	if got := string(b.AppendLevels(nil)); got != want || b.U != 12 {
		t.Fatalf("a refused event changed the book: %s at %d", got, b.U)
	}
	if got := string(NewBook(3).AppendLevels(nil)); got != `"bids":[],"asks":[]` {
		t.Fatalf("empty book: %s", got)
	}
}

func TestParseHello(t *testing.T) {
	const line = `{"seq":1,"ts":5,"type":"hello","symbols":["BTC-USD"],"run":"0123456789abcdef","id_base":10,"last_id":12,"source":"k1","unused":true,` +
		`"instruments":[{"sym":"BTC-USD","base":"BTC","quote":"USDT","px_dec":2,"qty_dec":5,"min_px":1,"px_step":1,"min_qty":10,"qty_step":10}]}`
	h, err := ParseHello([]byte(line))
	if err != nil {
		t.Fatal(err)
	}
	want := Instrument{Sym: "BTC-USD", Base: "BTC", Quote: "USDT", PxDec: 2, QtyDec: 5, MinPx: 1, PxStep: 1, MinQty: 10, QtyStep: 10}
	if h.Run != "0123456789abcdef" || h.IDBase != 10 || h.LastID != 12 || h.Time != 5 || h.Source != "k1" || !h.Unused ||
		len(h.Instruments) != 1 || h.Instruments[0] != want {
		t.Fatalf("hello %+v", h)
	}
	// An engine from before the IDs.
	if h, err := ParseHello([]byte(`{"seq":1,"type":"hello","symbols":["A"]}`)); err != nil || h.Run != "" || h.Unused {
		t.Fatalf("old hello %+v, %v", h, err)
	}
	if _, err := ParseHello([]byte(`{"id_base":"x"}`)); err == nil {
		t.Fatal("a bad hello was accepted")
	}
}

func TestTopicIDText(t *testing.T) {
	id := TopicID{0xe3, 0x01, 0x02, 0xff}
	text := id.String()
	var back TopicID
	if err := back.UnmarshalText([]byte(text)); err != nil || back != id || len(text) != 22 || strings.ContainsAny(text, "+/=") {
		t.Fatalf("%s gives %v, %v", text, back, err)
	}
	for _, bad := range []string{"", "AAAA", text + "AA", strings.Repeat("!", 22)} {
		if back.UnmarshalText([]byte(bad)) == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}

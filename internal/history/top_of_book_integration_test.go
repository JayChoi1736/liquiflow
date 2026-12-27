package history_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/history"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
	"github.com/JayChoi1736/liquiflow/internal/server"
)

func TestIntegrationBBO(t *testing.T) {
	kafka, chURL := os.Getenv("LIQUIFLOW_TEST_KAFKA"), os.Getenv("LIQUIFLOW_TEST_CLICKHOUSE")
	if kafka == "" || chURL == "" {
		t.Skip("LIQUIFLOW_TEST_KAFKA or LIQUIFLOW_TEST_CLICKHOUSE not set")
	}
	prod, err := kgo.NewClient(kgo.SeedBrokers(kafka))
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	ch := &history.ClickHouse{URL: chURL, User: os.Getenv("LIQUIFLOW_TEST_CLICKHOUSE_USER"), Password: os.Getenv("LIQUIFLOW_TEST_CLICKHOUSE_PASSWORD"), Client: &http.Client{Timeout: 5 * time.Second}}
	handler := (&server.Server{History: ch}).Handler()

	now := time.Now().UTC()
	nonce := now.UnixNano()
	sym := fmt.Sprintf("HISTORY-BBO-%x", nonce)
	oldSym := sym + "-OLD"
	// An isolated event-time window avoids overlapping the other test's engine epochs.
	base := now.AddDate(-20, 0, 0).UnixNano()
	var epochs [5]string
	for i := range epochs {
		epochs[i] = fmt.Sprintf("%016x", nonce+int64(i))
	}
	var records []*kgo.Record
	add := func(e int, seq uint64, delta int64, typ, fields string) {
		t.Helper()
		raw := fmt.Appendf(nil, `{"type":%q,"epoch":%q,"ts":%d,"seq":%d%s}`, typ, epochs[e], base+delta, seq, fields)
		ev, err := feed.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		records = append(records, kafkalog.NewRecord(kafkalog.DefaultTopic, ev))
	}
	hello := func(e int, seq uint64, delta int64, symbols ...string) {
		body, err := json.Marshal(append([]string{sym}, symbols...))
		if err != nil {
			t.Fatal(err)
		}
		add(e, seq, delta, feed.TypeHello, `,"snapshot":true,"symbols":`+string(body))
	}
	quote := func(e int, seq uint64, delta int64, bid, ask *history.QuoteLevel, snapshot bool) history.BBO {
		t.Helper()
		fields, err := json.Marshal(struct {
			Sym      string              `json:"sym"`
			Bid      *history.QuoteLevel `json:"bid"`
			Ask      *history.QuoteLevel `json:"ask"`
			Snapshot bool                `json:"snapshot"`
		}{sym, bid, ask, snapshot})
		if err != nil {
			t.Fatal(err)
		}
		add(e, seq, delta, feed.TypeBBO, ","+string(fields[1:len(fields)-1]))
		return history.BBO{Epoch: epochs[e], Seq: seq, TS: base + delta, Bid: bid, Ask: ask}
	}
	bid, ask := &history.QuoteLevel{Px: -4, Qty: 8, N: 2}, &history.QuoteLevel{Px: 10, Qty: 3, N: 1}
	zero := &history.QuoteLevel{}
	untracked := quote(0, 1, 0, nil, ask, false) // No recorded hello for this epoch.
	hello(1, 0, 2)
	s1 := quote(1, 0, 4, bid, ask, true)
	a := quote(1, 1, 5, nil, zero, false)
	quote(1, 1, 5, nil, zero, false) // At-least-once redelivery.
	b := quote(1, 2, 6, zero, nil, false)
	c := quote(1, 3, 6, bid, nil, false)
	add(1, 4, 9, feed.TypeHeartbeat, "")
	add(1, 4, 14, feed.TypeDisconnect, "") // A marker must not extend last_seen, even with ts.
	hello(2, 0, 17)
	s2 := quote(2, 0, 19, nil, ask, true)
	d := quote(2, 1, 20, bid, ask, false)
	add(2, 2, 22, feed.TypeTrade, fmt.Sprintf(`,"sym":%q,"px":10,"qty":1,"aggressor":"buy"`, sym))
	// No disconnect in the log for epoch 2: its last event still bounds it.
	hello(3, 0, 27, oldSym)
	quote(3, 0, 29, bid, ask, true)
	add(3, 0, 30, feed.TypeBBO, fmt.Sprintf(`,"sym":%q,"snapshot":true,"bid":null,"ask":null`, oldSym))
	e := quote(3, 1, 32, nil, nil, false)
	f := quote(3, 2, 34, nil, ask, false)
	h := quote(3, 3, 34, bid, nil, false)
	hello(4, 1, 34)
	quote(4, 1, 34, nil, ask, true)
	g := quote(4, 2, 34, zero, ask, false)
	add(4, 3, 37, feed.TypeHeartbeat, "")

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if err := kafkalog.EnsureTopics(ctx, prod, kafkalog.DefaultTopic, kafkalog.DefaultCheckpointTopic); err != nil {
		t.Fatal(err)
	}
	if err := prod.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatal(err)
	}

	get := func(path string, dst any) error {
		w := httptest.NewRecorder()
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil)
		handler.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			return fmt.Errorf("%s: HTTP %d: %s", path, w.Code, w.Body)
		}
		return json.Unmarshal(w.Body.Bytes(), dst)
	}
	point := func(symbol string, delta int64, want *history.BBO) error {
		var got struct {
			Sym string
			At  int64
			BBO *history.BBO
		}
		if err := get(fmt.Sprintf("/v1/bbo/%s?at=%d", symbol, base+delta), &got); err != nil {
			return err
		}
		if got.Sym != symbol || got.At != base+delta || !reflect.DeepEqual(got.BBO, want) {
			return fmt.Errorf("point %s at +%d: got %+v with quote %+v, want %+v", symbol, delta, got, got.BBO, want)
		}
		return nil
	}
	waitFor(t, "the last heartbeat and quote reach ClickHouse", func() error { return point(sym, 37, &g) })

	for _, tc := range []struct {
		delta int64
		want  *history.BBO
	}{
		{0, nil},  // Untracked history.
		{1, nil},  // Before first hello.
		{2, nil},  // At hello, before first quote.
		{3, nil},  // Still before the snapshot.
		{4, &s1},  // Snapshot at exactly at.
		{5, &a},   // A real zero is not null.
		{6, &c},   // Higher seq wins at the same timestamp.
		{9, &c},   // A heartbeat extends the epoch.
		{10, nil}, // Gap with disconnect.
		{14, nil}, // The disconnect does not extend the epoch.
		{17, nil}, // Reconnect, but before the new snapshot.
		{19, &s2}, // Reconnect snapshot.
		{22, &d},  // A trade extends the epoch.
		{23, nil}, // Gap without disconnect.
		{32, &e},  // A quote with both sides empty is still a quote.
		{34, &g},  // At the shared boundary, select the newer epoch.
		{38, nil}, // After the last recorded event.
	} {
		if err := point(sym, tc.delta, tc.want); err != nil {
			t.Error(err)
		}
	}
	if err := point(sym+"-MISSING", 34, nil); err != nil {
		t.Error(err)
	}
	if err := point(oldSym, 32, &history.BBO{Epoch: epochs[3], TS: base + 30}); err != nil {
		t.Error(err)
	}
	if err := point(oldSym, 34, nil); err != nil {
		t.Error(err)
	}

	page := func(from, to int64, limit int, after *string) ([]history.BBO, *string) {
		t.Helper()
		var got struct {
			Sym      string
			From, To int64
			BBO      []history.BBO
			Next     *string
		}
		path := fmt.Sprintf("/v1/bbo/%s?from=%d&to=%d&limit=%d", sym, from, to, limit)
		if after != nil {
			path += "&after=" + url.QueryEscape(*after)
		}
		if err := get(path, &got); err != nil {
			t.Fatal(err)
		}
		if got.Sym != sym || got.From != from || got.To != to || got.BBO == nil {
			t.Fatalf("range echo or BBO array: %+v", got)
		}
		return got.BBO, got.Next
	}
	if got, next := page(base, base+34, 100, nil); !reflect.DeepEqual(got, []history.BBO{untracked, a, b, c, d, e}) || next != nil {
		t.Fatalf("half-open range with no snapshots or duplicates: %+v, next %v", got, next)
	}
	want := []history.BBO{a, b, c, d, e, f, g, h}
	var after *string
	for i, quote := range want {
		got, next := page(base+5, base+35, 1, after)
		if !reflect.DeepEqual(got, []history.BBO{quote}) {
			t.Fatalf("page %d: %+v, want %+v", i, got, quote)
		}
		if i+1 == len(want) {
			if next != nil {
				t.Fatalf("final page has next %q", *next)
			}
		} else if token := fmt.Sprintf("%d:%d:%s", quote.TS, quote.Seq, quote.Epoch); next == nil || *next != token {
			t.Fatalf("page %d: next %v, want %q", i, next, token)
		}
		after = next
	}
	if got, next := page(base+35, base+38, 1, nil); len(got) != 0 || next != nil {
		t.Fatalf("empty range: %+v, next %v", got, next)
	}
}

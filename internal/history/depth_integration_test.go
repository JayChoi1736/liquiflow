package history_test

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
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

func TestIntegrationDepth(t *testing.T) {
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
	base := now.AddDate(-21, 0, 0).UnixNano()
	sym := fmt.Sprintf("HISTORY-DEPTH-%x", now.UnixNano())
	e1, e2 := fmt.Sprintf("%016x", now.UnixNano()), fmt.Sprintf("%016x", now.UnixNano()+1)
	var records []*kgo.Record
	add := func(kind, epoch string, seq uint64, delta int64, fields string) {
		t.Helper()
		raw := fmt.Appendf(nil, `{"type":%q,"epoch":%q,"seq":%d,"ts":%d%s}`, kind, epoch, seq, base+delta, fields)
		ev, err := feed.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		records = append(records, kafkalog.NewRecord(kafkalog.DefaultTopic, ev))
	}
	depth := func(epoch string, seq uint64, delta int64, bids, asks []history.QuoteLevel, snapshot bool) history.Depth {
		t.Helper()
		var fields []byte
		fields = fmt.Appendf(fields, `,"sym":%q,"snapshot":%t`, sym, snapshot)
		for _, side := range []struct {
			name   string
			levels []history.QuoteLevel
		}{{"bids", bids}, {"asks", asks}} {
			fields = fmt.Appendf(fields, `,%q:[`, side.name)
			for i, level := range side.levels {
				if i > 0 {
					fields = append(fields, ',')
				}
				fields = fmt.Appendf(fields, `[%d,%d,%d]`, level.Px, level.Qty, level.N)
			}
			fields = append(fields, ']')
		}
		add(feed.TypeDepth, epoch, seq, delta, string(fields))
		return history.Depth{Epoch: epoch, Seq: seq, TS: base + delta, Bids: bids, Asks: asks}
	}
	empty := []history.QuoteLevel{}
	bid := history.QuoteLevel{Px: -4, Qty: 8, N: 2}
	ask := history.QuoteLevel{Px: 10, Qty: 3, N: 1}
	bids, asks := []history.QuoteLevel{bid}, []history.QuoteLevel{ask}
	hello := fmt.Sprintf(`,"snapshot":true,"symbols":[%q]`, sym)
	add(feed.TypeHello, e1, 0, 0, hello)
	s1 := depth(e1, 0, 2, bids, empty, true)
	a := depth(e1, 1, 5, empty, asks, false)
	depth(e1, 1, 5, empty, asks, false)
	var wideBids, wideAsks []history.QuoteLevel
	for i := int64(0); i < 11; i++ {
		wideBids = append(wideBids, history.QuoteLevel{Px: math.MinInt64 + 10 - i, Qty: math.MaxUint64, N: math.MaxUint32})
		wideAsks = append(wideAsks, history.QuoteLevel{Px: math.MaxInt64 - 10 + i, Qty: math.MaxUint64, N: math.MaxUint32})
	}
	b := depth(e1, 2, 5, wideBids, wideAsks, false)
	b.Bids, b.Asks = b.Bids[:10], b.Asks[:10]
	best, err := json.Marshal(struct {
		Bid history.QuoteLevel `json:"bid"`
		Ask history.QuoteLevel `json:"ask"`
	}{b.Bids[0], b.Asks[0]})
	if err != nil {
		t.Fatal(err)
	}
	const bboDelta = 6
	add(feed.TypeBBO, e1, 3, bboDelta, fmt.Sprintf(`,"sym":%q,%s`, sym, best[1:len(best)-1]))
	add(feed.TypeHeartbeat, e1, 4, 8, "")
	add(feed.TypeDisconnect, e1, 4, 12, "")
	add(feed.TypeHello, e2, 0, 16, hello)
	s2 := depth(e2, 0, 18, empty, asks, true)
	c := depth(e2, math.MaxUint64, 20, empty, empty, false)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if err := kafkalog.EnsureTopics(ctx, prod, kafkalog.DefaultTopic, kafkalog.DefaultCheckpointTopic); err != nil {
		t.Fatal(err)
	}
	if err := prod.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	get := func(endpoint, query string, dst any) error {
		path := "/v1/" + endpoint + "/" + sym + "?" + query
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
		if w.Code != http.StatusOK {
			return fmt.Errorf("%s: HTTP %d: %s", path, w.Code, w.Body)
		}
		return json.Unmarshal(w.Body.Bytes(), dst)
	}
	point := func(delta int64, want *history.Depth) error {
		var got struct {
			Sym   string
			At    int64
			Depth *history.Depth
		}
		if err := get("depth", fmt.Sprintf("at=%d", base+delta), &got); err != nil {
			return err
		}
		if got.Sym != sym || got.At != base+delta || !reflect.DeepEqual(got.Depth, want) {
			return fmt.Errorf("at +%d: got %s at %d with %+v, want %+v", delta, got.Sym, got.At, got.Depth, want)
		}
		return nil
	}
	var quote struct{ BBO *history.BBO }
	waitFor(t, "both book views have consumed the records", func() error {
		if err := point(20, &c); err != nil {
			return err
		}
		quote.BBO = nil
		if err := get("bbo", fmt.Sprintf("at=%d", base+bboDelta), &quote); err != nil {
			return err
		}
		if quote.BBO == nil {
			return fmt.Errorf("no BBO at %d", base+bboDelta)
		}
		return nil
	})
	var book struct{ Depth *history.Depth }
	if err := get("depth", fmt.Sprintf("at=%d", quote.BBO.TS), &book); err != nil {
		t.Fatal(err)
	}
	if q, d := quote.BBO, book.Depth; q.TS != base+bboDelta || q.Seq != 3 ||
		!reflect.DeepEqual(d, &b) || q.Epoch != d.Epoch || q.Bid == nil || *q.Bid != d.Bids[0] ||
		q.Ask == nil || *q.Ask != d.Asks[0] {
		t.Fatalf("BBO %+v (bid %v, ask %v) disagrees with depth %+v at %d", q, q.Bid, q.Ask, d, q.TS)
	}
	for _, tc := range []struct {
		delta int64
		want  *history.Depth
	}{
		{1, nil}, {2, &s1}, {5, &b}, {8, &b}, {9, nil}, {12, nil}, {17, nil}, {18, &s2}, {21, nil},
	} {
		if err := point(tc.delta, tc.want); err != nil {
			t.Error(err)
		}
	}
	page := func(from, to int64, limit int, after, next string, want []history.Depth) {
		t.Helper()
		var got struct {
			Sym      string
			From, To int64
			Depth    []history.Depth
			Next     *string
		}
		query := fmt.Sprintf("from=%d&to=%d&limit=%d", base+from, base+to, limit)
		if after != "" {
			query += "&after=" + url.QueryEscape(after)
		}
		if err := get("depth", query, &got); err != nil {
			t.Fatal(err)
		}
		if got.Sym != sym || got.From != base+from || got.To != base+to || !reflect.DeepEqual(got.Depth, want) {
			t.Fatalf("range %s: got %+v, want rows %+v", query, got, want)
		}
		if next == "" && got.Next != nil || next != "" && (got.Next == nil || *got.Next != next) {
			t.Fatalf("range %s: got next %v, want %q", query, got.Next, next)
		}
	}
	cursor := fmt.Sprintf("%d:%d:%s", a.TS, a.Seq, a.Epoch)
	page(0, 20, 1, "", cursor, []history.Depth{a})
	page(0, 20, 1, cursor, "", []history.Depth{b})
	page(20, 21, 500, "", "", []history.Depth{c})
	page(5, 21, 100, "", "", []history.Depth{a, b, c})
	page(6, 20, 100, "", "", []history.Depth{})
}

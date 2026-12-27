package history_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/history"
	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/JayChoi1736/liquiflow/internal/server"
)

func TestIntegrationHistorySymbols(t *testing.T) {
	chURL := os.Getenv("LIQUIFLOW_TEST_CLICKHOUSE")
	if chURL == "" {
		t.Skip("LIQUIFLOW_TEST_CLICKHOUSE not set")
	}
	ch := &history.ClickHouse{URL: chURL, User: os.Getenv("LIQUIFLOW_TEST_CLICKHOUSE_USER"), Password: os.Getenv("LIQUIFLOW_TEST_CLICKHOUSE_PASSWORD")}
	get := func(h http.Handler, path string) *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
		if w.Code != http.StatusOK {
			t.Fatalf("%s: HTTP %d: %s", path, w.Code, w.Body)
		}
		return w
	}
	const path = "/v1/history/symbols"
	emptyURL := os.Getenv("LIQUIFLOW_TEST_HISTORY_SYMBOLS_EMPTY")
	if emptyURL != "" {
		empty := *ch
		empty.URL = emptyURL
		empty.Client = &http.Client{Timeout: 5 * time.Second}
		w := get((&server.Server{History: &empty}).Handler(), path)
		if got := strings.TrimSpace(w.Body.String()); got != `{"symbols":[]}` {
			t.Fatalf("empty catalogue: %s", got)
		}
	}

	meter := &symbolQueryMeter{}
	ch.Client = &http.Client{Transport: meter, Timeout: 10 * time.Second}
	h := hub.New(1)
	hello, err := feed.Parse([]byte(`{"type":"hello","epoch":"0000000000000001","seq":0,"ts":1767225600000000000,"symbols":["LIVE-USD"]}`))
	if err != nil {
		t.Fatal(err)
	}
	h.Publish(hello)
	handler := (&server.Server{History: ch, Hub: h}).Handler()
	w := get(handler, "/v1/symbols")
	if got := strings.TrimSpace(w.Body.String()); got != `{"symbols":["LIVE-USD"]}` {
		t.Fatalf("live symbols: %s", got)
	}

	const base = int64(946684800000000000) // 2000-01-01 UTC
	stamp := time.Now().UnixNano()
	retired, tradesOnly := fmt.Sprintf("RETIRED-%d", stamp), fmt.Sprintf("TRADES-ONLY-%d", stamp)
	exec := func(sql string) {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, chURL+"/?wait_end_of_query=1", strings.NewReader(sql))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-ClickHouse-User", ch.User)
		req.Header.Set("X-ClickHouse-Key", ch.Password)
		resp, err := ch.Client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("%s: %s: %s (%v)", sql, resp.Status, body, err)
		}
	}
	deleteRows := func(table, where string) {
		t.Helper()
		exec("DELETE FROM md." + table + " WHERE " + where + " SETTINGS lightweight_deletes_sync = 1")
	}
	for _, table := range []string{"trades", "bbo", "depth"} {
		t.Cleanup(func() { deleteRows(table, fmt.Sprintf("sym IN ('%s', '%s')", retired, tradesOnly)) })
	}
	insert := func(table, sym string, seq int, ts int64) {
		t.Helper()
		cols, vals := "snapshot", "1"
		if table == "trades" {
			cols, vals = "px, qty, aggressor", "10, 1, 'buy'"
		}
		exec(fmt.Sprintf("INSERT INTO md.%s (epoch, seq, ts, sym, %s) SELECT 'symbols', %d, fromUnixTimestamp64Nano(%d, 'UTC'), '%s', %s SETTINGS async_insert = 0",
			table, cols, seq, ts, sym, vals))
	}
	insert("trades", retired, 1, base+1)
	insert("trades", retired, 2, base+11)
	insert("bbo", retired, 3, base+2)
	insert("depth", retired, 4, base+3)
	insert("trades", tradesOnly, 5, base+4)

	bounds := func(first, last int64) *history.TimeBounds { return &history.TimeBounds{First: first, Last: last} }
	want := history.SymbolHistory{Sym: retired, Trades: bounds(base+1, base+11), BBO: bounds(base+2, base+2), Depth: bounds(base+3, base+3)}
	assertCatalogue := func(expected ...history.SymbolHistory) {
		t.Helper()
		meter.summary = ""
		var catalogue struct{ Symbols []history.SymbolHistory }
		if err := json.Unmarshal(get(handler, path).Body.Bytes(), &catalogue); err != nil {
			t.Fatal(err)
		}
		bySym := make(map[string]history.SymbolHistory)
		prev := ""
		for i, got := range catalogue.Symbols {
			if i > 0 && prev >= got.Sym {
				t.Fatalf("catalogue unsorted or repeated: %q before %q", prev, got.Sym)
			}
			prev = got.Sym
			bySym[got.Sym] = got
		}
		for _, w := range expected {
			if got := bySym[w.Sym]; !reflect.DeepEqual(got, w) {
				t.Errorf("%s: got %+v, want %+v", w.Sym, got, w)
			}
		}
	}
	expected := []history.SymbolHistory{want, {Sym: tradesOnly, Trades: bounds(base+4, base+4)}}
	if emptyURL != "" {
		legacy := bounds(time.Date(2010, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano(), time.Date(2010, 2, 1, 0, 0, 0, 127, time.UTC).UnixNano())
		expected = append(expected, history.SymbolHistory{Sym: "OLD-CATALOGUE-USD", Trades: legacy, BBO: legacy, Depth: legacy})
	}
	assertCatalogue(expected...)
	if emptyURL != "" {
		var summary struct {
			ReadRows uint64 `json:"read_rows,string"`
		}
		if err := json.Unmarshal([]byte(meter.summary), &summary); err != nil {
			t.Fatalf("ClickHouse summary %q: %v", meter.summary, err)
		}
		// All three branches together must read fewer than the rows in any
		// one legacy fixture table. A raw scan of one branch alone fails this.
		if summary.ReadRows == 0 || summary.ReadRows >= 4096 {
			t.Fatalf("catalogue scanned %d rows, want 1..4095", summary.ReadRows)
		}
		t.Logf("catalogue query read %d rows across the three tables", summary.ReadRows)
	}

	// These are separate synchronous inserts of the same event identities.
	insert("trades", retired, 1, base+1)
	insert("bbo", retired, 3, base+2)
	insert("depth", retired, 4, base+3)
	assertCatalogue(expected...)

	// Removing a bound from the base table must remove it from the projection.
	deleteRows("trades", fmt.Sprintf("sym = '%s' AND seq = 1", retired))
	want.Trades = bounds(base+11, base+11)
	expected[0] = want
	assertCatalogue(expected...)
}

type symbolQueryMeter struct {
	summary string
}

func (m *symbolQueryMeter) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method != http.MethodGet {
		return http.DefaultTransport.RoundTrip(r)
	}
	// Buffer this exact gateway query so the response header has final counters.
	r = r.Clone(r.Context())
	q := r.URL.Query()
	q.Set("wait_end_of_query", "1")
	r.URL.RawQuery = q.Encode()
	resp, err := http.DefaultTransport.RoundTrip(r)
	if err == nil {
		m.summary = resp.Header.Get("X-ClickHouse-Summary")
	}
	return resp, err
}

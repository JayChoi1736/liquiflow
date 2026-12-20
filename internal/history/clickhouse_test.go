package history

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestCandlesQueryAndDecode(t *testing.T) {
	var got *http.Request
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r
		w.Write([]byte(`{"t":60000000000,"o":10,"h":12,"l":9,"c":11,"v":7,"n":3}` + "\n" +
			`{"t":120000000000,"o":11,"h":11,"l":11,"c":11,"v":1,"n":1}` + "\n"))
	}))
	defer srv.Close()
	c := &ClickHouse{URL: srv.URL, User: "u", Password: "p"}
	from, to := time.Unix(60, 0), time.Unix(180, 0)
	candles, err := c.Candles(context.Background(), "A", time.Minute, from, to, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(candles) != 2 || candles[0] != (Candle{T: 60e9, Open: 10, High: 12, Low: 9, Close: 11, Volume: 7, Trades: 3}) {
		t.Fatalf("candles = %+v", candles)
	}
	if got.Method != http.MethodGet { // GET runs read-only in ClickHouse
		t.Errorf("method %s", got.Method)
	}
	q := got.URL.Query()
	for k, want := range map[string]string{
		"param_sym": "A", "param_step": "60000000000", "param_from": "60000000000",
		"param_to": "180000000000", "param_limit": "10", "output_format_json_quote_64bit_integers": "0",
	} {
		if q.Get(k) != want {
			t.Errorf("%s = %q, want %q", k, q.Get(k), want)
		}
	}
	if !strings.Contains(q.Get("query"), "FROM md.trades FINAL") {
		t.Errorf("query must dedupe with FINAL: %s", q.Get("query"))
	}
	if got.Header.Get("X-ClickHouse-User") != "u" || got.Header.Get("X-ClickHouse-Key") != "p" {
		t.Error("credentials not sent as headers")
	}
}

func TestStatsQueryAndVWAP(t *testing.T) {
	var got *http.Request
	body := ""
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r
		w.Write([]byte(body))
	}))
	defer srv.Close()
	c := &ClickHouse{URL: srv.URL}
	from, to := time.Unix(60, 0), time.Unix(120, 0)

	// Fixture sums: px 10×1 + 12×2 + 9×3.
	body = `{"trades":3,"volume":6,"value":61}` + "\n"
	st, err := c.Stats(context.Background(), "A", from, to)
	if err != nil {
		t.Fatal(err)
	}
	if st.Trades != 3 || fmt.Sprint(st.Volume) != "6" || st.Value.String() != "61" || st.VWAP == nil || *st.VWAP != 61.0/6 {
		t.Fatalf("stats = %+v vwap %v", st, st.VWAP)
	}
	q := got.URL.Query()
	for k, want := range map[string]string{
		"param_sym": "A", "param_from": "60000000000", "param_to": "120000000000",
	} {
		if q.Get(k) != want {
			t.Errorf("%s = %q, want %q", k, q.Get(k), want)
		}
	}
	// [from, to): the real boundary and overflow checks are TestIntegrationStats.
	for _, part := range []string{
		"FROM md.trades FINAL",
		"ts >= fromUnixTimestamp64Nano({from:Int64}, 'UTC')",
		"ts < fromUnixTimestamp64Nano({to:Int64}, 'UTC')",
		"sum(toUInt128(qty))",
		"sum(toInt256(px) * qty)",
	} {
		if !strings.Contains(q.Get("query"), part) {
			t.Errorf("query lacks %q: %s", part, q.Get("query"))
		}
	}

	// Empty range: ClickHouse returns one row of zeros; VWAP is undefined.
	body = `{"trades":0,"volume":0,"value":0}` + "\n"
	if st, err = c.Stats(context.Background(), "A", from, to); err != nil || st.Trades != 0 || fmt.Sprint(st.Volume) != "0" || st.Value.Sign() != 0 || st.VWAP != nil {
		t.Fatalf("empty stats = %+v, %v", st, err)
	}

	// Value past 2^63 (Int128 in ClickHouse) is decoded exactly.
	body = `{"trades":2,"volume":20,"value":180000000000000000000}` + "\n"
	if st, err = c.Stats(context.Background(), "A", from, to); err != nil || st.Value.String() != "180000000000000000000" || *st.VWAP != 9e18 {
		t.Fatalf("large stats = %+v, %v", st, err)
	}

	// Volume past 2^64 (UInt128 in ClickHouse) is decoded exactly too.
	body = `{"trades":2,"volume":18446744073709551616,"value":18446744073709551616}` + "\n"
	if st, err = c.Stats(context.Background(), "A", from, to); err != nil || fmt.Sprint(st.Volume) != "18446744073709551616" || st.VWAP == nil || *st.VWAP != 1 {
		t.Fatalf("volume past 2^64 = %+v, %v", st, err)
	}
}

func TestTradesEmptyAndErrors(t *testing.T) {
	status, body := http.StatusOK, ""
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(status)
		if status != http.StatusOK {
			w.Write([]byte("Code: 60. DB::Exception: Unknown table"))
			return
		}
		w.Write([]byte(body))
	}))
	defer srv.Close()
	c := &ClickHouse{URL: srv.URL}
	trades, err := c.Trades(context.Background(), "A", time.Unix(0, 0), time.Unix(1, 0), 5)
	if err != nil || trades == nil || len(trades) != 0 {
		t.Fatalf("empty result: %v %v (want non-nil empty slice)", trades, err)
	}
	body = `{"epoch":"e","seq":4,"ts_ns":1700000000000000001,"px":10,"qty":2,"aggressor":"buy"}` + "\n"
	trades, err = c.Trades(context.Background(), "A", time.Unix(0, 0), time.Unix(1, 0), 5)
	if err != nil || len(trades) != 1 || trades[0] != (Trade{Epoch: "e", Seq: 4, TS: 1700000000000000001, Px: 10, Qty: 2, Aggressor: "buy"}) {
		t.Fatalf("trades = %+v, %v", trades, err)
	}
	body = ""
	status = http.StatusNotFound
	if _, err := c.Trades(context.Background(), "A", time.Unix(0, 0), time.Unix(1, 0), 5); err == nil || !strings.Contains(err.Error(), "Unknown table") {
		t.Fatalf("error = %v", err)
	}
}

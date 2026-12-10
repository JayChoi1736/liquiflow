package history

import (
	"context"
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

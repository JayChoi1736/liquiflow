package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/history"
	"github.com/JayChoi1736/liquiflow/internal/hub"
)

type fakeHistory struct {
	sym      string
	step     time.Duration
	from, to time.Time
	limit    int
	err      error
	stats    history.Stats
	calls    int
	book     history.BookRange
	at       time.Time
	rows     []history.BBO
	bbo      *history.BBO
}

func (f *fakeHistory) Candles(_ context.Context, sym string, step time.Duration, from, to time.Time, limit int) ([]history.Candle, error) {
	f.sym, f.step, f.from, f.to, f.limit = sym, step, from, to, limit
	return []history.Candle{{T: from.UnixNano(), Open: 1, High: 2, Low: 1, Close: 2, Volume: 5, Trades: 2}}, f.err
}

func (f *fakeHistory) Trades(_ context.Context, sym string, from, to time.Time, limit int) ([]history.Trade, error) {
	f.sym, f.from, f.to, f.limit = sym, from, to, limit
	return []history.Trade{}, f.err
}

func (f *fakeHistory) Stats(_ context.Context, sym string, from, to time.Time) (history.Stats, error) {
	f.sym, f.from, f.to = sym, from, to
	f.calls++
	return f.stats, f.err
}

func getJSON(t *testing.T, url string) (int, map[string]json.RawMessage) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var body map[string]json.RawMessage
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, body
}

func TestHistoryEndpoints(t *testing.T) {
	f := &fakeHistory{}
	ts := httptest.NewServer((&Server{Hub: hub.New(1), History: f}).Handler())
	defer ts.Close()

	code, body := getJSON(t, ts.URL+"/v1/candles/A?interval=5m&from=2026-01-01T00:00:00Z&to=2026-01-01T01:00:00Z")
	if code != http.StatusOK || f.sym != "A" || f.step != 5*time.Minute || f.limit != maxCandles ||
		!f.from.Equal(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)) || !f.to.Equal(time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)) {
		t.Fatalf("candles: %d %s, store saw %+v", code, body, f)
	}
	if string(body["interval"]) != `"5m"` || len(body["candles"]) < 10 {
		t.Fatalf("candles body: %s", body)
	}

	// Defaults: 1m candles over the last 300 minutes; trades over the last hour.
	if code, _ := getJSON(t, ts.URL+"/v1/candles/A"); code != http.StatusOK || f.step != time.Minute || f.to.Sub(f.from) != 300*time.Minute {
		t.Fatalf("candle defaults: %d %+v", code, f)
	}
	if code, body := getJSON(t, ts.URL+"/v1/trades/B?from=1000&to=2000&limit=7"); code != http.StatusOK || f.sym != "B" ||
		f.from.UnixNano() != 1000 || f.to.UnixNano() != 2000 || f.limit != 7 || string(body["trades"]) != "[]" {
		t.Fatalf("trades: %d %s %+v", code, body, f)
	}
	if code, _ := getJSON(t, ts.URL+"/v1/trades/B"); code != http.StatusOK || f.limit != defaultTrades || f.to.Sub(f.from) != time.Hour {
		t.Fatalf("trade defaults: %d %+v", code, f)
	}

	for _, path := range []string{
		"/v1/candles/A?interval=2m",
		"/v1/candles/A?from=yesterday",
		"/v1/candles/A?from=2000&to=1000",
		"/v1/candles/A?interval=1s&from=0&to=86400000000000", // 86,400 candles
		"/v1/trades/A?limit=0",
		"/v1/trades/A?limit=10001",
	} {
		if code, body := getJSON(t, ts.URL+path); code != http.StatusBadRequest {
			t.Errorf("%s: %d %s, want 400", path, code, body)
		}
	}

	f.err = errors.New("connection refused")
	if code, body := getJSON(t, ts.URL+"/v1/trades/A"); code != http.StatusBadGateway || string(body["error"]) != `"history store unavailable"` {
		t.Fatalf("store failure: %d %s", code, body)
	}
}

func TestStatsEndpoint(t *testing.T) {
	vwap := 61.0 / 6
	f := &fakeHistory{stats: history.Stats{Trades: 3, Volume: big.NewInt(6), Value: big.NewInt(61), VWAP: &vwap}}
	ts := httptest.NewServer((&Server{Hub: hub.New(1), History: f}).Handler())
	defer ts.Close()

	get := func(path string) (int, string) {
		t.Helper()
		resp, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, strings.TrimSpace(string(b))
	}

	code, body := get("/v1/stats/A?from=2026-01-01T00:00:00Z&to=2026-01-01T01:00:00Z")
	want := `{"sym":"A","from":1767225600000000000,"to":1767229200000000000,"trades":3,"volume":6,"value":61,"vwap":10.166666666666666}`
	if code != http.StatusOK || body != want {
		t.Fatalf("stats: %d %s\nwant     %s", code, body, want)
	}
	if f.sym != "A" || !f.from.Equal(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)) || !f.to.Equal(time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)) {
		t.Fatalf("store saw %+v", f)
	}

	// No trades in the range: 200 with zeros and a null VWAP.
	f.stats = history.Stats{Volume: big.NewInt(0), Value: big.NewInt(0)}
	code, body = get("/v1/stats/B?from=1000&to=2000")
	want = `{"sym":"B","from":1000,"to":2000,"trades":0,"volume":0,"value":0,"vwap":null}`
	if code != http.StatusOK || body != want {
		t.Fatalf("empty stats: %d %s\nwant     %s", code, body, want)
	}

	// Totals past 2^64 stay exact JSON integers.
	large, _ := new(big.Int).SetString("18446744073709551616", 10)
	vwap = 1
	f.stats = history.Stats{Trades: 2, Volume: large, Value: large, VWAP: &vwap}
	code, body = get("/v1/stats/C?from=1000&to=2000")
	want = `{"sym":"C","from":1000,"to":2000,"trades":2,"volume":18446744073709551616,"value":18446744073709551616,"vwap":1}`
	if code != http.StatusOK || body != want {
		t.Fatalf("large totals: %d %s\nwant     %s", code, body, want)
	}

	calls := f.calls
	for _, path := range []string{
		"/v1/stats/A",                                  // no default range
		"/v1/stats/A?from=1000",                        // to missing
		"/v1/stats/A?to=2000",                          // from missing
		"/v1/stats/A?from=&to=2000",                    // empty from
		"/v1/stats/A?from=2000&to=2000",                // empty range
		"/v1/stats/A?from=2000&to=1000",                // reversed
		"/v1/stats/A?from=yesterday&to=2000",           // bad time
		"/v1/stats/A?from=2026-01-01T00:00:00&to=2000", // no UTC offset
	} {
		if code, body := get(path); code != http.StatusBadRequest || !strings.Contains(body, `"error"`) {
			t.Errorf("%s: %d %s, want 400", path, code, body)
		}
	}
	if f.calls != calls {
		t.Errorf("rejected requests reached the store %d times", f.calls-calls)
	}

	f.err = errors.New("connection refused")
	if code, body := get("/v1/stats/A?from=1000&to=2000"); code != http.StatusBadGateway || body != `{"error":"history store unavailable"}` {
		t.Fatalf("store failure: %d %s", code, body)
	}
}

// from and to must fit the int64 Unix nanoseconds of md.trades ts. A later
// RFC 3339 time would otherwise wrap by 2^64 ns to another date and total
// that date's trades.
func TestStatsTimeOutsideUnixNanoseconds(t *testing.T) {
	f := &fakeHistory{}
	ts := httptest.NewServer((&Server{Hub: hub.New(1), History: f}).Handler())
	defer ts.Close()

	for _, q := range []string{
		"from=2611-07-11T23:34:33.709551616Z&to=2611-07-12T00:34:33.709551616Z", // wraps to 2026-12-21
		"from=2262-04-11T00:00:00Z&to=2262-04-11T23:47:16.854775808Z",           // to 1 ns past the last
		"from=1677-09-21T00:12:43.145224191Z&to=1677-09-22T00:00:00Z",           // from 1 ns before the first
		"from=0001-01-01T00:00:00Z&to=9999-12-31T23:59:59Z",
	} {
		code, body := getJSON(t, ts.URL+"/v1/stats/A?"+q)
		if code != http.StatusBadRequest || !strings.Contains(string(body["error"]), "1677-09-21T00:12:43.145224192Z") {
			t.Errorf("%s: %d %s, want 400 naming the range", q, code, body["error"])
		}
	}
	if f.calls != 0 {
		t.Fatalf("out-of-range requests reached the store %d times", f.calls)
	}

	// Both ends of the range are accepted, as RFC 3339 or Unix nanoseconds.
	for _, q := range []string{
		"from=1677-09-21T00:12:43.145224192Z&to=2262-04-11T23:47:16.854775807Z",
		"from=-9223372036854775808&to=9223372036854775807",
	} {
		code, body := getJSON(t, ts.URL+"/v1/stats/A?"+q)
		if code != http.StatusOK || string(body["from"]) != "-9223372036854775808" || string(body["to"]) != "9223372036854775807" {
			t.Errorf("%s: %d from %s to %s, want 200 echoing the int64 extremes", q, code, body["from"], body["to"])
		}
		if f.from.UnixNano() != math.MinInt64 || f.to.UnixNano() != math.MaxInt64 {
			t.Errorf("%s: store saw %v to %v", q, f.from, f.to)
		}
	}
}

func TestHistoryNotConfigured(t *testing.T) {
	ts := httptest.NewServer((&Server{Hub: hub.New(1)}).Handler())
	defer ts.Close()
	for _, path := range []string{"/v1/candles/A", "/v1/trades/A", "/v1/stats/A?from=1000&to=2000"} {
		if code, _ := getJSON(t, ts.URL+path); code != http.StatusServiceUnavailable {
			t.Errorf("%s: %d, want 503", path, code)
		}
	}
}

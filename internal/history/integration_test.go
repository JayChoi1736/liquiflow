package history

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

// Runs the real SQL against a ClickHouse with deploy/clickhouse/01-schema.sql
// loaded, e.g. the compose stack:
//
//	LIQUIFLOW_TEST_CLICKHOUSE=http://127.0.0.1:8123 LIQUIFLOW_TEST_CLICKHOUSE_USER=liquiflow \
//	LIQUIFLOW_TEST_CLICKHOUSE_PASSWORD=liquiflow-dev go test ./internal/history -run Integration
func TestIntegrationDedupAndCandles(t *testing.T) {
	url := os.Getenv("LIQUIFLOW_TEST_CLICKHOUSE")
	if url == "" {
		t.Skip("LIQUIFLOW_TEST_CLICKHOUSE not set")
	}
	c := &ClickHouse{URL: url, User: os.Getenv("LIQUIFLOW_TEST_CLICKHOUSE_USER"), Password: os.Getenv("LIQUIFLOW_TEST_CLICKHOUSE_PASSWORD")}
	sym := fmt.Sprintf("TEST-%d", time.Now().UnixNano())
	base := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	at := func(sec int) int64 { return base.Add(time.Duration(sec) * time.Second).UnixNano() }
	// Minute 0: 10, 12, 9 (seq 3 delivered twice); minute 1: 11.
	rows := []string{
		fmt.Sprintf(`('e',1,fromUnixTimestamp64Nano(%d,'UTC'),'%s',10,1,'buy',0,0)`, at(1), sym),
		fmt.Sprintf(`('e',2,fromUnixTimestamp64Nano(%d,'UTC'),'%s',12,2,'buy',0,0)`, at(20), sym),
		fmt.Sprintf(`('e',3,fromUnixTimestamp64Nano(%d,'UTC'),'%s',9,3,'sell',0,0)`, at(59), sym),
		fmt.Sprintf(`('e',3,fromUnixTimestamp64Nano(%d,'UTC'),'%s',9,3,'sell',0,0)`, at(59), sym),
		fmt.Sprintf(`('e',4,fromUnixTimestamp64Nano(%d,'UTC'),'%s',11,4,'buy',0,0)`, at(61), sym),
	}
	exec := func(sql string) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPost, url+"/", strings.NewReader(sql))
		req.Header.Set("X-ClickHouse-User", c.User)
		req.Header.Set("X-ClickHouse-Key", c.Password)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%.40s: %s", sql, resp.Status)
		}
	}
	exec("INSERT INTO md.trades (epoch, seq, ts, sym, px, qty, aggressor, taker, maker) VALUES " + strings.Join(rows, ","))
	t.Cleanup(func() { exec(fmt.Sprintf("DELETE FROM md.trades WHERE sym = '%s'", sym)) })

	ctx := context.Background()
	from, to := base, base.Add(2*time.Minute)
	candles, err := c.Candles(ctx, sym, time.Minute, from, to, 10)
	if err != nil {
		t.Fatal(err)
	}
	want := []Candle{
		{T: at(0), Open: 10, High: 12, Low: 9, Close: 9, Volume: 6, Trades: 3},
		{T: at(60), Open: 11, High: 11, Low: 11, Close: 11, Volume: 4, Trades: 1},
	}
	if fmt.Sprint(candles) != fmt.Sprint(want) {
		t.Fatalf("candles = %+v\nwant      %+v", candles, want)
	}
	trades, err := c.Trades(ctx, sym, from, to, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(trades) != 4 || trades[0].Seq != 1 || trades[0].TS != at(1) || trades[3].Px != 11 {
		t.Fatalf("trades = %+v", trades)
	}
}

// Stats over [from, to): a trade at exactly from counts, one at exactly to
// does not, and a redelivered trade counts once.
func TestIntegrationStats(t *testing.T) {
	url := os.Getenv("LIQUIFLOW_TEST_CLICKHOUSE")
	if url == "" {
		t.Skip("LIQUIFLOW_TEST_CLICKHOUSE not set")
	}
	c := &ClickHouse{URL: url, User: os.Getenv("LIQUIFLOW_TEST_CLICKHOUSE_USER"), Password: os.Getenv("LIQUIFLOW_TEST_CLICKHOUSE_PASSWORD")}
	sym := fmt.Sprintf("TEST-%d", time.Now().UnixNano())
	other := sym + "-OTHER"
	from := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	to := from.Add(time.Minute)
	row := func(s string, seq int, ts time.Time, px int64, qty uint64) string {
		return fmt.Sprintf(`('e',%d,fromUnixTimestamp64Nano(%d,'UTC'),'%s',%d,%d,'buy',0,0)`, seq, ts.UnixNano(), s, px, qty)
	}
	rows := []string{
		row(sym, 1, from.Add(-time.Nanosecond), 500, 7), // before from
		row(sym, 2, from, 10, 1),                        // at from: counted
		row(sym, 3, from.Add(30*time.Second), 12, 2),
		row(sym, 4, to.Add(-time.Nanosecond), 9, 3),                   // last ns before to
		row(sym, 5, to, 1000, 50),                                     // at to: left out
		row(other, 1, from.Add(10*time.Second), 300, 40),              // other symbol
		row(sym, 6, to.Add(time.Hour), 9_000_000_000_000_000_000, 10), // px×qty past 2^63
		row(sym, 7, to.Add(time.Hour+time.Second), 9_000_000_000_000_000_000, 10),
		row(sym, 8, to.Add(2*time.Hour), 1, math.MaxUint64), // Σqty past 2^64
		row(sym, 9, to.Add(2*time.Hour+time.Second), 1, 1),
		row(sym, 10, to.Add(3*time.Hour), math.MaxInt64, math.MaxUint64), // Σ(px×qty) past 2^127
		row(sym, 11, to.Add(3*time.Hour+time.Second), math.MaxInt64, math.MaxUint64),
	}
	exec := func(sql string) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPost, url+"/", strings.NewReader(sql))
		req.Header.Set("X-ClickHouse-User", c.User)
		req.Header.Set("X-ClickHouse-Key", c.Password)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%.40s: %s", sql, resp.Status)
		}
	}
	exec("INSERT INTO md.trades (epoch, seq, ts, sym, px, qty, aggressor, taker, maker) VALUES " + strings.Join(rows, ","))
	t.Cleanup(func() { exec(fmt.Sprintf("DELETE FROM md.trades WHERE sym IN ('%s', '%s')", sym, other)) })
	// Seq 4 delivered again. A separate INSERT makes a separate part, so only
	// FINAL (not dedup inside one insert block) removes it.
	exec("INSERT INTO md.trades (epoch, seq, ts, sym, px, qty, aggressor, taker, maker) VALUES " + row(sym, 4, to.Add(-time.Nanosecond), 9, 3))

	ctx := context.Background()
	check := func(name string, from, to time.Time, trades uint64, volume, value string, vwap *float64) {
		t.Helper()
		st, err := c.Stats(ctx, sym, from, to)
		if err != nil {
			t.Fatal(err)
		}
		if st.Trades != trades || fmt.Sprint(st.Volume) != volume || st.Value.String() != value ||
			(vwap == nil) != (st.VWAP == nil) || (vwap != nil && *st.VWAP != *vwap) {
			t.Errorf("%s: stats = {trades:%d volume:%v value:%s vwap:%v}, want {%d %s %s %v}",
				name, st.Trades, st.Volume, st.Value, deref(st.VWAP), trades, volume, value, deref(vwap))
		}
	}
	vwap := func(v float64) *float64 { return &v }

	// 10×1 + 12×2 + 9×3 = 61 over 6.
	check("[from, to)", from, to, 3, "6", "61", vwap(61.0/6))
	// One ns later the trade at the old to counts: 61 + 1000×50.
	check("[from, to+1ns)", from, to.Add(time.Nanosecond), 4, "56", "50061", vwap(50061.0/56))
	check("empty", to.Add(time.Second), to.Add(time.Minute), 0, "0", "0", nil)
	check("past 2^63", to.Add(time.Hour), to.Add(time.Hour+time.Minute), 2, "20", "180000000000000000000", vwap(9e18))
	// (2^64−1) + 1 = 2^64: a UInt64 sum would wrap to 0.
	check("Σqty past 2^64", to.Add(2*time.Hour), to.Add(2*time.Hour+time.Minute), 2,
		"18446744073709551616", "18446744073709551616", vwap(1))
	// 2 × (2^63−1) × (2^64−1) > 2^127−1: an Int128 sum would wrap negative.
	check("Σ(px×qty) past 2^127", to.Add(3*time.Hour), to.Add(3*time.Hour+time.Minute), 2,
		"36893488147419103230", "340282366920938463408034375210639556610", vwap(math.MaxInt64))
	// The widest range /v1/stats accepts: every Unix-nanosecond ts (all 11 trades).
	check("int64 ns extremes", time.Unix(0, math.MinInt64), time.Unix(0, math.MaxInt64), 11,
		"55340232221128654929", "340282366920938463606481119284349161787", vwap(6.148914691236517e+18))
}

func deref(p *float64) any {
	if p == nil {
		return nil
	}
	return *p
}

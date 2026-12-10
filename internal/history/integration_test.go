package history

import (
	"context"
	"fmt"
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
	exec("INSERT INTO md.trades VALUES " + strings.Join(rows, ","))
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

// Package history reads recorded market data from ClickHouse (see
// deploy/clickhouse/01-schema.sql).
package history

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// Candle is one OHLCV bucket. T is the bucket start in Unix nanoseconds,
// like an event's ts; prices are integer ticks.
type Candle struct {
	T      int64  `json:"t"`
	Open   int64  `json:"o"`
	High   int64  `json:"h"`
	Low    int64  `json:"l"`
	Close  int64  `json:"c"`
	Volume uint64 `json:"v"`
	Trades uint64 `json:"n"`
}

// Trade is one recorded trade. Seq restarts in each epoch.
type Trade struct {
	Epoch     string `json:"epoch"`
	Seq       uint64 `json:"seq"`
	TS        int64  `json:"ts"`
	Px        int64  `json:"px"`
	Qty       uint64 `json:"qty"`
	Aggressor string `json:"aggressor"`
}

// Stats aggregates the trades in a time range. Volume is Σqty and Value is
// Σ(px×qty) in ticks × qty units, both exact for any number of trades; VWAP
// is Value/Volume in ticks, nil when Volume is 0.
type Stats struct {
	Trades uint64   `json:"trades"`
	Volume *big.Int `json:"volume"`
	Value  *big.Int `json:"value"`
	VWAP   *float64 `json:"vwap"`
}

// ClickHouse queries the HTTP interface. Queries are sent as GET, which
// ClickHouse runs read-only.
type ClickHouse struct {
	URL      string // e.g. http://clickhouse:8123
	User     string
	Password string
	Client   *http.Client
}

// Duplicates from at-least-once Kafka delivery are removed by FINAL.
const candleSQL = `SELECT
    intDiv(toUnixTimestamp64Nano(ts), {step:Int64}) * {step:Int64} AS t,
    argMin(px, (ts, seq)) AS o,
    max(px) AS h,
    min(px) AS l,
    argMax(px, (ts, seq)) AS c,
    sum(qty) AS v,
    count() AS n
FROM md.trades FINAL
WHERE sym = {sym:String}
  AND ts >= fromUnixTimestamp64Nano({from:Int64}, 'UTC')
  AND ts < fromUnixTimestamp64Nano({to:Int64}, 'UTC')
GROUP BY t
ORDER BY t
LIMIT {limit:UInt32}
FORMAT JSONEachRow`

const tradeSQL = `SELECT
    epoch,
    seq,
    toUnixTimestamp64Nano(ts) AS ts_ns, -- not "ts": the alias would shadow the column in WHERE
    px,
    qty,
    aggressor
FROM md.trades FINAL
WHERE sym = {sym:String}
  AND ts >= fromUnixTimestamp64Nano({from:Int64}, 'UTC')
  AND ts < fromUnixTimestamp64Nano({to:Int64}, 'UTC')
ORDER BY ts, epoch, seq
LIMIT {limit:UInt32}
FORMAT JSONEachRow`

// sum() keeps its argument's type and wraps on overflow, so both sums are
// widened. count() is a UInt64, so at most 2^64−1 trades: Σqty < 2^128 fits
// UInt128 and |Σ(px×qty)| < 2^191 fits Int256. Without GROUP BY an empty
// range still yields one row of 0s.
const statsSQL = `SELECT
    count() AS trades,
    sum(toUInt128(qty)) AS volume,
    sum(toInt256(px) * qty) AS value
FROM md.trades FINAL
WHERE sym = {sym:String}
  AND ts >= fromUnixTimestamp64Nano({from:Int64}, 'UTC')
  AND ts < fromUnixTimestamp64Nano({to:Int64}, 'UTC')
FORMAT JSONEachRow`

// Candles aggregates trades in [from, to) into buckets of step, aligned to
// the Unix epoch (so 1d buckets are UTC days).
func (c *ClickHouse) Candles(ctx context.Context, sym string, step time.Duration, from, to time.Time, limit int) ([]Candle, error) {
	out := []Candle{}
	err := c.query(ctx, candleSQL, map[string]string{
		"sym": sym, "step": strconv.FormatInt(int64(step), 10),
		"from": ns(from), "to": ns(to), "limit": strconv.Itoa(limit),
	}, func(d *json.Decoder) error {
		var row Candle
		if err := d.Decode(&row); err != nil {
			return err
		}
		out = append(out, row)
		return nil
	})
	return out, err
}

// Trades returns trades in [from, to), oldest first.
func (c *ClickHouse) Trades(ctx context.Context, sym string, from, to time.Time, limit int) ([]Trade, error) {
	out := []Trade{}
	err := c.query(ctx, tradeSQL, map[string]string{
		"sym": sym, "from": ns(from), "to": ns(to), "limit": strconv.Itoa(limit),
	}, func(d *json.Decoder) error {
		var row struct {
			Trade
			TSNanos int64 `json:"ts_ns"`
		}
		if err := d.Decode(&row); err != nil {
			return err
		}
		row.Trade.TS = row.TSNanos
		out = append(out, row.Trade)
		return nil
	})
	return out, err
}

// Stats aggregates trades in [from, to): a trade at exactly to is left out.
func (c *ClickHouse) Stats(ctx context.Context, sym string, from, to time.Time) (Stats, error) {
	st := Stats{Volume: new(big.Int), Value: new(big.Int)}
	err := c.query(ctx, statsSQL, map[string]string{
		"sym": sym, "from": ns(from), "to": ns(to),
	}, func(d *json.Decoder) error { return d.Decode(&st) })
	if err != nil {
		return Stats{}, err
	}
	if st.Volume.Sign() > 0 {
		// Nearest float64 to the exact quotient.
		vwap, _ := new(big.Rat).SetFrac(st.Value, st.Volume).Float64()
		st.VWAP = &vwap
	}
	return st, nil
}

func ns(t time.Time) string { return strconv.FormatInt(t.UnixNano(), 10) }

func (c *ClickHouse) query(ctx context.Context, sql string, params map[string]string, row func(*json.Decoder) error) error {
	q := url.Values{}
	q.Set("query", sql)
	// Return 64-bit integers as JSON numbers, not strings.
	q.Set("output_format_json_quote_64bit_integers", "0")
	for k, v := range params {
		q.Set("param_"+k, v)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.URL+"/?"+q.Encode(), nil)
	if err != nil {
		return err
	}
	if c.User != "" {
		req.Header.Set("X-ClickHouse-User", c.User)
		req.Header.Set("X-ClickHouse-Key", c.Password)
	}
	client := c.Client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		if e, ok := errors.AsType[*url.Error](err); ok {
			err = e.Err // without the URL, which has the whole query
		}
		return fmt.Errorf("clickhouse: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("clickhouse: %s: %s", resp.Status, msg)
	}
	d := json.NewDecoder(bufio.NewReader(resp.Body))
	for {
		if err := row(d); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return fmt.Errorf("clickhouse: decode: %w", err)
		}
	}
}

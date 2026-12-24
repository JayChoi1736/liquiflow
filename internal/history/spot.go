package history

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/stats"
)

// Spot answers the queries of the spot API (docs/spot-api-architecture.md,
// section 4). It leaves out the trades of an engine that had no IDs.
type Spot struct{ *ClickHouse }

var _ stats.History = Spot{}

// The order by ts first follows the primary key, so ClickHouse stops at the
// limit. ts never goes down from one trade ID to the next. LIMIT BY removes
// what Kafka has delivered twice; FINAL would read the whole series first.
const spotTradeSQL = `SELECT
    tid,
    aid,
    px,
    qty,
    prev,
    toUnixTimestamp64Nano(ts) AS ts_ns,
    aggressor = 'sell' AS buyer_maker
FROM md.trades
WHERE sym = {sym:String}
  AND source = {source:String}
  AND tid >= greatest({min:Int64}, 1)
  AND tid <= {max:Int64}
  AND aid >= {min_agg:Int64}
  AND ts >= fromUnixTimestamp64Nano({from:Int64}, 'UTC')
  AND ts < fromUnixTimestamp64Nano({to:Int64}, 'UTC')
ORDER BY ts ASC, tid ASC
LIMIT 1 BY tid
LIMIT {limit:UInt32}
FORMAT JSONEachRow`

// Trades implements stats.History.
func (c Spot) Trades(ctx context.Context, q stats.TradeQuery) ([]market.Trade, error) {
	sql := spotTradeSQL
	if q.Newest {
		sql = strings.ReplaceAll(sql, " ASC", " DESC")
	}
	var out []market.Trade
	err := c.query(ctx, sql, map[string]string{
		"sym": q.Sym, "source": q.Source, "min": num(q.MinID), "max": num(q.MaxID), "min_agg": num(q.MinAggID),
		"from": num(q.From), "to": num(q.To), "limit": strconv.Itoa(q.Limit),
	}, func(d *json.Decoder) error {
		var row struct {
			TID, AID, Px, Qty, Prev int64
			Time                    int64 `json:"ts_ns"`
			BuyerMaker              uint8 `json:"buyer_maker"`
		}
		if err := d.Decode(&row); err != nil {
			return err
		}
		out = append(out, market.Trade{
			ID: row.TID, AggID: row.AID, Px: row.Px, Qty: row.Qty, Prev: row.Prev, Time: row.Time, BuyerMaker: row.BuyerMaker == 1,
		})
		return nil
	})
	return out, err
}

// runSQL adds up units, each of which is a trade or a bar of a minute. A new run
// begins where a unit does not name the one before it. The names in the units
// differ from the results, because ClickHouse would mix them up.
const runSQL = `SELECT
    START AS t,
    argMin(u_prev, u_first) AS prev,
    min(u_first) AS first,
    max(u_last) AS last,
    argMin(u_open, u_first) AS open,
    max(u_high) AS high,
    min(u_low) AS low,
    argMax(u_close, u_last) AS close,
    sum(u_volume) AS volume,
    sum(u_buy_volume) AS buy_volume,
    sum(u_quote) AS quote,
    sum(u_buy_quote) AS buy_quote,
    sum(u_count) AS count,
    max(u_start) AS newest
FROM
(
    SELECT *, sum(broken) OVER w AS run
    FROM
    (
        SELECT *, u_prev != lagInFrame(u_last, 1, u_prev) OVER w AS broken
        FROM
        (
            UNITS
        )
        WINDOW w AS (ORDER BY u_last ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
    )
    WINDOW w AS (ORDER BY u_last ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
)
GROUP BY t, run
ORDER BY first
FORMAT JSONEachRow`

const tradeUnits = `SELECT
    intDiv(toUnixTimestamp64Nano(ts), 1000000000 * {step:Int64}) * {step:Int64} AS u_start,
    prev AS u_prev, tid AS u_first, tid AS u_last,
    px AS u_open, px AS u_high, px AS u_low, px AS u_close,
    qty AS u_volume, if(aggressor = 'buy', qty, 0) AS u_buy_volume,
    toUInt128(px) * qty AS u_quote, if(aggressor = 'buy', toUInt128(px) * qty, 0) AS u_buy_quote,
    1 AS u_count
FROM md.trades FINAL
WHERE sym = {sym:String}
  AND source = {source:String}
  AND tid > 0
  AND tid <= {max:Int64}
  AND ts >= fromUnixTimestamp64Nano({from:Int64}, 'UTC')
  AND ts < fromUnixTimestamp64Nano({to:Int64}, 'UTC')`

const minuteUnits = `SELECT
    toInt64(toUnixTimestamp(t)) AS u_start,
    prev AS u_prev, first_tid AS u_first, last_tid AS u_last,
    open AS u_open, high AS u_high, low AS u_low, close AS u_close,
    volume AS u_volume, buy_volume AS u_buy_volume,
    quote AS u_quote, buy_quote AS u_buy_quote,
    trades AS u_count
FROM md.klines_1m FINAL
WHERE sym = {sym:String}
  AND source = {source:String}
  AND last_tid <= {max:Int64}
  AND toInt64(toUnixTimestamp(t)) >= intDiv({from:Int64}, 1000000000)`

// Runs implements stats.History.
func (c Spot) Runs(ctx context.Context, q stats.RunQuery) ([]stats.Run, error) {
	start, units := "u_start", tradeUnits
	if q.Stored {
		units = minuteUnits
	}
	opens := make([]string, len(q.Opens))
	for i, t := range q.Opens {
		start = "roundDown(u_start, {opens:Array(Int64)})"
		opens[i] = num(t / int64(time.Second))
	}
	var out []stats.Run
	err := c.query(ctx, strings.NewReplacer("START", start, "UNITS", units).Replace(runSQL), map[string]string{
		"sym": q.Sym, "source": q.Source, "max": num(q.MaxID), "from": num(q.From), "to": num(q.To),
		"step": num(int64(q.Step / time.Second)), "opens": "[" + strings.Join(opens, ",") + "]",
	}, func(d *json.Decoder) error {
		var row struct {
			T, Prev, First, Last   int64
			Open, High, Low, Close int64
			Volume                 int64
			BuyVolume              int64 `json:"buy_volume"`
			Quote                  stats.Sum
			BuyQuote               stats.Sum `json:"buy_quote"`
			Count, Newest          int64
		}
		if err := d.Decode(&row); err != nil {
			return err
		}
		out = append(out, stats.Run{
			Bar: stats.Bar{
				T: row.T * int64(time.Second), First: row.First, Last: row.Last,
				Open: row.Open, High: row.High, Low: row.Low, Close: row.Close,
				Volume: row.Volume, BuyVolume: row.BuyVolume, Count: row.Count, Quote: row.Quote, BuyQuote: row.BuyQuote,
			},
			Prev: row.Prev, End: row.Newest*int64(time.Second) + int64(q.Step),
		})
		return nil
	})
	return out, err
}

func num(v int64) string { return strconv.FormatInt(v, 10) }

package history

import (
	"context"
	"encoding/json"
	"strconv"
	"time"
)

// QuoteLevel is the aggregate at one price, in integer ticks and quantity units.
type QuoteLevel struct {
	Px  int64  `json:"px"`
	Qty uint64 `json:"qty"`
	N   uint32 `json:"n"`
}

// BBO is one recorded top-of-book quote. An empty side is nil.
type BBO struct {
	Epoch string      `json:"epoch"`
	Seq   uint64      `json:"seq"`
	TS    int64       `json:"ts"`
	Bid   *QuoteLevel `json:"bid"`
	Ask   *QuoteLevel `json:"ask"`
}

// Depth is one recorded book update with up to ten levels per side, best first.
type Depth struct {
	Epoch string       `json:"epoch"`
	Seq   uint64       `json:"seq"`
	TS    int64        `json:"ts"`
	Bids  []QuoteLevel `json:"bids"`
	Asks  []QuoteLevel `json:"asks"`
}

// BookKey is a continuation in (ts, seq, epoch) order. TS is Unix nanoseconds.
type BookKey struct {
	TS    int64
	Seq   uint64
	Epoch string
}

// BookRange selects recorded changes in [From, To), excluding After itself.
type BookRange struct {
	From, To time.Time
	Limit    int
	After    *BookKey
}

const bboSQL = `SELECT epoch, seq, toUnixTimestamp64Nano(ts) AS ts_ns,
    bid_px, bid_qty, bid_n, ask_px, ask_qty, ask_n
FROM md.bbo FINAL`

const depthSQL = `SELECT epoch, seq, toUnixTimestamp64Nano(ts) AS ts_ns,
    arraySlice(bids, 1, 10) AS bids, arraySlice(asks, 1, 10) AS asks
FROM md.depth FINAL`

const bookJSON = "\nFORMAT JSONEachRow"
const depthJSON = "\nSETTINGS output_format_json_named_tuples_as_objects = 1" + bookJSON

const bookRangeSQL = `
WHERE sym = {sym:String}
  AND ts >= fromUnixTimestamp64Nano({from:Int64}, 'UTC')
  AND ts < fromUnixTimestamp64Nano({to:Int64}, 'UTC')
  AND snapshot = 0`

const bookAfterSQL = `
  AND (ts, seq, epoch) > (fromUnixTimestamp64Nano({after_ts:Int64}, 'UTC'), {after_seq:UInt64}, {after_epoch:String})`

const bookRangeOrderSQL = `
ORDER BY ts, seq, epoch
LIMIT {limit:UInt32}`

// An epoch is known active only between its recorded hello and last non-disconnect event.
const bookPointSQL = `
WHERE sym = {sym:String}
  AND ts <= fromUnixTimestamp64Nano({at:Int64}, 'UTC')
  AND epoch IN (
    SELECT epoch FROM md.recorded_epochs
    GROUP BY epoch
    HAVING min(started) <= fromUnixTimestamp64Nano({at:Int64}, 'UTC')
       AND max(last_seen) >= fromUnixTimestamp64Nano({at:Int64}, 'UTC')
    ORDER BY min(started) DESC, epoch DESC
    LIMIT 1
  )
ORDER BY ts DESC, seq DESC, epoch DESC
LIMIT 1`

func (r BookRange) query(sym string) (string, map[string]string) {
	params := map[string]string{"sym": sym, "from": ns(r.From), "to": ns(r.To), "limit": strconv.Itoa(r.Limit)}
	sql := bookRangeSQL
	if k := r.After; k != nil {
		params["after_ts"] = strconv.FormatInt(k.TS, 10)
		params["after_seq"] = strconv.FormatUint(k.Seq, 10)
		params["after_epoch"] = k.Epoch
		sql += bookAfterSQL
	}
	return sql + bookRangeOrderSQL, params
}

// BBO returns recorded quote changes, oldest first, without snapshot rows.
func (c *ClickHouse) BBO(ctx context.Context, sym string, r BookRange) ([]BBO, error) {
	sql, params := r.query(sym)
	out := []BBO{}
	err := c.query(ctx, bboSQL+sql+bookJSON, params, func(d *json.Decoder) error {
		bbo, err := decodeBBO(d)
		if err == nil {
			out = append(out, bbo)
		}
		return err
	})
	return out, err
}

// BBOAt returns the last quote at or before at in the active recorded epoch.
// It returns nil when that epoch or its quote for sym is missing.
func (c *ClickHouse) BBOAt(ctx context.Context, sym string, at time.Time) (*BBO, error) {
	var out *BBO
	err := c.query(ctx, bboSQL+bookPointSQL+bookJSON, map[string]string{"sym": sym, "at": ns(at)}, func(d *json.Decoder) error {
		bbo, err := decodeBBO(d)
		if err == nil {
			out = &bbo
		}
		return err
	})
	return out, err
}

func decodeBBO(d *json.Decoder) (BBO, error) {
	var row struct {
		Epoch  string  `json:"epoch"`
		Seq    uint64  `json:"seq"`
		TS     int64   `json:"ts_ns"`
		BidPx  *int64  `json:"bid_px"`
		BidQty *uint64 `json:"bid_qty"`
		BidN   *uint32 `json:"bid_n"`
		AskPx  *int64  `json:"ask_px"`
		AskQty *uint64 `json:"ask_qty"`
		AskN   *uint32 `json:"ask_n"`
	}
	if err := d.Decode(&row); err != nil {
		return BBO{}, err
	}
	bbo := BBO{Epoch: row.Epoch, Seq: row.Seq, TS: row.TS}
	if row.BidPx != nil && row.BidQty != nil && row.BidN != nil {
		bbo.Bid = &QuoteLevel{Px: *row.BidPx, Qty: *row.BidQty, N: *row.BidN}
	}
	if row.AskPx != nil && row.AskQty != nil && row.AskN != nil {
		bbo.Ask = &QuoteLevel{Px: *row.AskPx, Qty: *row.AskQty, N: *row.AskN}
	}
	return bbo, nil
}

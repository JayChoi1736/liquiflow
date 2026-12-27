package history

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

// TimeBounds holds the inclusive first and last recorded Unix nanoseconds.
type TimeBounds struct {
	First int64 `json:"first"`
	Last  int64 `json:"last"`
}

// SymbolHistory describes recorded bounds by kind. A nil bound means no rows
// of that kind. The bounds do not imply continuous coverage.
type SymbolHistory struct {
	Sym    string      `json:"sym"`
	Trades *TimeBounds `json:"trades"`
	BBO    *TimeBounds `json:"bbo"`
	Depth  *TimeBounds `json:"depth"`
}

// The inner aggregates match the symbol_bounds projections. Replayed rows
// cannot change min/max, so there is no need for FINAL. Limit fallback reads
// if old parts have not been materialized or a projection is not selected.
const symbolsSQL = `SELECT kind, sym,
    toUnixTimestamp64Nano(first_ts) AS first,
    toUnixTimestamp64Nano(last_ts) AS last
FROM (
    SELECT 'trades' AS kind, sym, min(ts) AS first_ts, max(ts) AS last_ts FROM md.trades GROUP BY sym
    UNION ALL
    SELECT 'bbo' AS kind, sym, min(ts) AS first_ts, max(ts) AS last_ts FROM md.bbo GROUP BY sym
    UNION ALL
    SELECT 'depth' AS kind, sym, min(ts) AS first_ts, max(ts) AS last_ts FROM md.depth GROUP BY sym
)
SETTINGS max_rows_to_read = 1000000, read_overflow_mode = 'throw'
FORMAT JSONEachRow`

// Symbols returns recorded symbols in symbol order, including book snapshots.
func (c *ClickHouse) Symbols(ctx context.Context) ([]SymbolHistory, error) {
	bySymbol := make(map[string]SymbolHistory)
	err := c.query(ctx, symbolsSQL, nil, func(d *json.Decoder) error {
		var row struct {
			Kind string `json:"kind"`
			Sym  string `json:"sym"`
			TimeBounds
		}
		if err := d.Decode(&row); err != nil {
			return err
		}
		sym := bySymbol[row.Sym]
		sym.Sym = row.Sym
		switch row.Kind {
		case "trades":
			sym.Trades = &row.TimeBounds
		case "bbo":
			sym.BBO = &row.TimeBounds
		case "depth":
			sym.Depth = &row.TimeBounds
		default:
			return fmt.Errorf("unknown history kind %q", row.Kind)
		}
		bySymbol[row.Sym] = sym
		return nil
	})
	if err != nil {
		return nil, err
	}
	out := make([]SymbolHistory, 0, len(bySymbol))
	for _, sym := range bySymbol {
		out = append(out, sym)
	}
	slices.SortFunc(out, func(a, b SymbolHistory) int { return strings.Compare(a.Sym, b.Sym) })
	return out, nil
}

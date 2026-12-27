package history

import (
	"context"
	"encoding/json"
	"time"
)

// Depth returns recorded depth changes, oldest first, without snapshot rows.
func (c *ClickHouse) Depth(ctx context.Context, sym string, r BookRange) ([]Depth, error) {
	sql, params := r.query(sym)
	out := []Depth{}
	err := c.query(ctx, depthSQL+sql+depthJSON, params, func(d *json.Decoder) error {
		depth, err := decodeDepth(d)
		if err == nil {
			out = append(out, depth)
		}
		return err
	})
	return out, err
}

// DepthAt returns the last depth update at or before at in the active recorded epoch.
// It returns nil when that epoch or its depth for sym is missing.
func (c *ClickHouse) DepthAt(ctx context.Context, sym string, at time.Time) (*Depth, error) {
	var out *Depth
	err := c.query(ctx, depthSQL+bookPointSQL+depthJSON, map[string]string{"sym": sym, "at": ns(at)}, func(d *json.Decoder) error {
		depth, err := decodeDepth(d)
		if err == nil {
			out = &depth
		}
		return err
	})
	return out, err
}

func decodeDepth(d *json.Decoder) (Depth, error) {
	var row struct {
		Depth
		TSNanos int64 `json:"ts_ns"`
	}
	if err := d.Decode(&row); err != nil {
		return Depth{}, err
	}
	row.TS = row.TSNanos
	if row.Bids == nil {
		row.Bids = []QuoteLevel{}
	}
	if row.Asks == nil {
		row.Asks = []QuoteLevel{}
	}
	return row.Depth, nil
}

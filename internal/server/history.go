package server

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/history"
)

// History is the recorded-data store for the /v1 history endpoints
// (history.ClickHouse in production).
type History interface {
	Symbols(ctx context.Context) ([]history.SymbolHistory, error)
	Candles(ctx context.Context, sym string, step time.Duration, from, to time.Time, limit int) ([]history.Candle, error)
	Trades(ctx context.Context, sym string, from, to time.Time, limit int) ([]history.Trade, error)
	Stats(ctx context.Context, sym string, from, to time.Time) (history.Stats, error)
	BBO(ctx context.Context, sym string, r history.BookRange) ([]history.BBO, error)
	BBOAt(ctx context.Context, sym string, at time.Time) (*history.BBO, error)
	Depth(ctx context.Context, sym string, r history.BookRange) ([]history.Depth, error)
	DepthAt(ctx context.Context, sym string, at time.Time) (*history.Depth, error)
}

// candleIntervals are the accepted ?interval= values.
var candleIntervals = map[string]time.Duration{
	"1s": time.Second, "5s": 5 * time.Second, "15s": 15 * time.Second, "30s": 30 * time.Second,
	"1m": time.Minute, "5m": 5 * time.Minute, "15m": 15 * time.Minute, "30m": 30 * time.Minute,
	"1h": time.Hour, "4h": 4 * time.Hour, "1d": 24 * time.Hour,
}

const (
	maxCandles     = 5000
	defaultCandles = 300
	defaultTrades  = 1000
	maxTrades      = 10000
)

// parseTime accepts RFC 3339 or Unix nanoseconds (the unit of event ts).
func parseTime(v string, def time.Time) (time.Time, error) {
	if v == "" {
		return def, nil
	}
	if n, err := strconv.ParseInt(v, 10, 64); err == nil {
		return time.Unix(0, n).UTC(), nil
	}
	t, err := time.Parse(time.RFC3339Nano, v)
	if err != nil {
		return time.Time{}, fmt.Errorf("time %q: use RFC 3339 or Unix nanoseconds", v)
	}
	return t, nil
}

// timeRange reads ?from=&to=; to defaults to now, from to `to - span`.
func timeRange(r *http.Request, span time.Duration) (from, to time.Time, err error) {
	q := r.URL.Query()
	if to, err = parseTime(q.Get("to"), time.Now().UTC()); err != nil {
		return
	}
	if from, err = parseTime(q.Get("from"), to.Add(-span)); err != nil {
		return
	}
	if !from.Before(to) {
		err = fmt.Errorf("from must be before to")
	}
	return
}

func (s *Server) historyReady(w http.ResponseWriter) bool {
	if s.History == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "history store not configured"})
		return false
	}
	return true
}

func historyFailed(w http.ResponseWriter, err error) {
	slog.Warn("history query failed", "err", err)
	writeJSON(w, http.StatusBadGateway, map[string]string{"error": "history store unavailable"})
}

func (s *Server) handleHistorySymbols(w http.ResponseWriter, r *http.Request) {
	if !s.historyReady(w) {
		return
	}
	symbols, err := s.History.Symbols(r.Context())
	if err != nil {
		historyFailed(w, err)
		return
	}
	if symbols == nil {
		symbols = []history.SymbolHistory{}
	}
	writeJSON(w, http.StatusOK, struct {
		Symbols []history.SymbolHistory `json:"symbols"`
	}{Symbols: symbols})
}

func (s *Server) handleCandles(w http.ResponseWriter, r *http.Request) {
	if !s.historyReady(w) {
		return
	}
	sym := r.PathValue("symbol")
	name := r.URL.Query().Get("interval")
	if name == "" {
		name = "1m"
	}
	step, ok := candleIntervals[name]
	if !ok {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "unsupported interval; use 1s, 5s, 15s, 30s, 1m, 5m, 15m, 30m, 1h, 4h or 1d"})
		return
	}
	from, to, err := timeRange(r, defaultCandles*step)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	// +1: a range not aligned to step touches one extra bucket.
	if (to.Sub(from)+step-1)/step+1 > maxCandles {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("range covers more than %d %s candles; narrow from/to", maxCandles, name)})
		return
	}
	candles, err := s.History.Candles(r.Context(), sym, step, from, to, maxCandles)
	if err != nil {
		historyFailed(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"sym": sym, "interval": name, "from": from.UnixNano(), "to": to.UnixNano(), "candles": candles,
	})
}

func (s *Server) handleTrades(w http.ResponseWriter, r *http.Request) {
	if !s.historyReady(w) {
		return
	}
	sym := r.PathValue("symbol")
	limit := defaultTrades
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > maxTrades {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("limit must be 1..%d", maxTrades)})
			return
		}
		limit = n
	}
	from, to, err := timeRange(r, time.Hour)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	trades, err := s.History.Trades(r.Context(), sym, from, to, limit)
	if err != nil {
		historyFailed(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"sym": sym, "from": from.UnixNano(), "to": to.UnixNano(), "trades": trades,
	})
}

// The instants an int64 of Unix nanoseconds (the unit of ts) can hold.
// time.Time.UnixNano wraps outside them, to a date about 584 years away.
var (
	minUnixNano = time.Unix(0, math.MinInt64).UTC()
	maxUnixNano = time.Unix(0, math.MaxInt64).UTC()
)

// handleStats has no default range: a total is meaningless without one.
func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	if !s.historyReady(w) {
		return
	}
	sym := r.PathValue("symbol")
	q := r.URL.Query()
	if q.Get("from") == "" || q.Get("to") == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "from and to are required"})
		return
	}
	from, to, err := timeRange(r, 0)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	// from < to already holds, so these two cover both times.
	if from.Before(minUnixNano) || to.After(maxUnixNano) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf(
			"from and to must be within %s and %s (int64 Unix nanoseconds)",
			minUnixNano.Format(time.RFC3339Nano), maxUnixNano.Format(time.RFC3339Nano))})
		return
	}
	st, err := s.History.Stats(r.Context(), sym, from, to)
	if err != nil {
		historyFailed(w, err)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		Sym  string `json:"sym"`
		From int64  `json:"from"`
		To   int64  `json:"to"`
		history.Stats
	}{sym, from.UnixNano(), to.UnixNano(), st})
}

package server

import (
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/history"
)

func (s *Server) handleBBO(w http.ResponseWriter, r *http.Request) {
	if !s.historyReady(w) {
		return
	}
	bad := func(err error) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
	}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		bad(fmt.Errorf("invalid query string"))
		return
	}
	sym := r.PathValue("symbol")
	if q.Has("at") {
		at, err := parseBookAt(q)
		if err != nil {
			bad(err)
			return
		}
		bbo, err := s.History.BBOAt(r.Context(), sym, at)
		if err != nil {
			historyFailed(w, err)
			return
		}
		writeJSON(w, http.StatusOK, struct {
			Sym string       `json:"sym"`
			At  int64        `json:"at"`
			BBO *history.BBO `json:"bbo"`
		}{sym, at.UnixNano(), bbo})
		return
	}

	book, err := parseBookRange(r, q, defaultTrades, maxTrades)
	if err != nil {
		bad(err)
		return
	}
	limit := book.Limit
	book.Limit++
	rows, err := s.History.BBO(r.Context(), sym, book)
	if err != nil {
		historyFailed(w, err)
		return
	}
	rows, next := bookPage(rows, limit, func(b history.BBO) history.BookKey {
		return history.BookKey{TS: b.TS, Seq: b.Seq, Epoch: b.Epoch}
	})
	writeJSON(w, http.StatusOK, struct {
		Sym  string        `json:"sym"`
		From int64         `json:"from"`
		To   int64         `json:"to"`
		BBO  []history.BBO `json:"bbo"`
		Next *string       `json:"next"`
	}{sym, book.From.UnixNano(), book.To.UnixNano(), rows, next})
}

func bookPage[T any](rows []T, limit int, key func(T) history.BookKey) ([]T, *string) {
	if rows == nil {
		return []T{}, nil
	}
	if len(rows) <= limit {
		return rows, nil
	}
	last := key(rows[limit-1])
	token := fmt.Sprintf("%d:%d:%s", last.TS, last.Seq, last.Epoch)
	return rows[:limit], &token
}

func parseBookAt(q url.Values) (time.Time, error) {
	if q.Has("from") || q.Has("to") || q.Has("limit") || q.Has("after") {
		return time.Time{}, fmt.Errorf("at cannot be combined with from, to, limit or after")
	}
	if len(q["at"]) != 1 || q.Get("at") == "" {
		return time.Time{}, fmt.Errorf("pass one nonempty at time")
	}
	at, err := parseTime(q.Get("at"), time.Time{})
	if err != nil {
		return time.Time{}, err
	}
	if at.Before(minUnixNano) || at.After(maxUnixNano) {
		return time.Time{}, fmt.Errorf("at must fit int64 Unix nanoseconds")
	}
	return at, nil
}

func parseBookRange(r *http.Request, q url.Values, defaultLimit, maxLimit int) (history.BookRange, error) {
	from, to, err := timeRange(r, time.Hour)
	if err != nil {
		return history.BookRange{}, err
	}
	if from.Before(minUnixNano) || to.After(maxUnixNano) {
		return history.BookRange{}, fmt.Errorf("from and to must fit int64 Unix nanoseconds")
	}
	book := history.BookRange{From: from, To: to, Limit: defaultLimit}
	if v := q.Get("limit"); v != "" {
		limit, err := strconv.Atoi(v)
		if err != nil || limit < 1 || limit > maxLimit {
			return history.BookRange{}, fmt.Errorf("limit must be 1..%d", maxLimit)
		}
		book.Limit = limit
	}
	if q.Has("after") {
		parts := strings.Split(q.Get("after"), ":")
		if len(q["after"]) != 1 || len(parts) != 3 || parts[2] == "" {
			return history.BookRange{}, fmt.Errorf("after must have format ts:seq:epoch")
		}
		ts, tsErr := strconv.ParseInt(parts[0], 10, 64)
		seq, seqErr := strconv.ParseUint(parts[1], 10, 64)
		if tsErr != nil || seqErr != nil {
			return history.BookRange{}, fmt.Errorf("after must have format ts:seq:epoch")
		}
		if ts < from.UnixNano() || ts >= to.UnixNano() {
			return history.BookRange{}, fmt.Errorf("after must be within [from, to)")
		}
		book.After = &history.BookKey{TS: ts, Seq: seq, Epoch: parts[2]}
	}
	return book, nil
}

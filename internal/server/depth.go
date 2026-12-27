package server

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"

	"github.com/JayChoi1736/liquiflow/internal/history"
)

const (
	defaultDepth        = 100
	maxDepth            = 500
	maxDepthJSON        = 1 << 20
	maxDepthErrorDetail = 1024
)

func (s *Server) handleDepth(w http.ResponseWriter, r *http.Request) {
	if !s.historyReady(w) {
		return
	}
	bad := func(err error) {
		msg := err.Error()
		if len(msg) > maxDepthErrorDetail {
			msg = "invalid depth query"
		}
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": msg})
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
		depth, err := s.History.DepthAt(r.Context(), sym, at)
		if err != nil {
			historyFailed(w, err)
			return
		}
		writeDepthJSON(w, struct {
			Sym   string         `json:"sym"`
			At    int64          `json:"at"`
			Depth *history.Depth `json:"depth"`
		}{sym, at.UnixNano(), depth})
		return
	}

	book, err := parseBookRange(r, q, defaultDepth, maxDepth)
	if err != nil {
		bad(err)
		return
	}
	limit := book.Limit
	book.Limit++
	rows, err := s.History.Depth(r.Context(), sym, book)
	if err != nil {
		historyFailed(w, err)
		return
	}
	rows, next := bookPage(rows, limit, func(d history.Depth) history.BookKey {
		return history.BookKey{TS: d.TS, Seq: d.Seq, Epoch: d.Epoch}
	})
	writeDepthJSON(w, struct {
		Sym   string          `json:"sym"`
		From  int64           `json:"from"`
		To    int64           `json:"to"`
		Depth []history.Depth `json:"depth"`
		Next  *string         `json:"next"`
	}{sym, book.From.UnixNano(), book.To.UnixNano(), rows, next})
}

func writeDepthJSON(w http.ResponseWriter, v any) {
	var body bytes.Buffer
	if err := json.NewEncoder(&body).Encode(v); err != nil {
		historyFailed(w, err)
		return
	}
	if body.Len() > maxDepthJSON {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "depth response exceeds 1 MiB"})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body.Bytes())
}

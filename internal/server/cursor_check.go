package server

import (
	"context"
	"net/http"
	"net/url"
	"path"
	"strings"
)

func (s *Server) cursorCheckCORS(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Add("Vary", "Origin")
		if origin := r.Header.Get("Origin"); origin != "" {
			if !s.cursorOriginAllowed(r.Host, origin) {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.Header().Set("Access-Control-Allow-Origin", origin)
		}
		next(w, r)
	}
}

// Match browser origins as coder/websocket's authenticateOrigin does.
func (s *Server) cursorOriginAllowed(host, origin string) bool {
	u, err := url.Parse(origin)
	if err != nil {
		return false
	}
	if strings.EqualFold(host, u.Host) {
		return true
	}
	for _, pattern := range s.OriginPatterns {
		target := u.Host
		if strings.Contains(pattern, "://") {
			target = u.Scheme + "://" + target
		}
		matched, err := path.Match(strings.ToLower(pattern), strings.ToLower(target))
		if err != nil || matched {
			return matched
		}
	}
	return false
}

func (s *Server) handleCursorCheck(w http.ResponseWriter, r *http.Request, ctx context.Context) {
	if queryFieldCount(r.URL.RawQuery, "delay") != 0 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if !cursorTierMatches(r.URL.RawQuery, 0) {
		w.WriteHeader(http.StatusConflict)
		return
	}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(q["epoch"]) != 1 || len(q["after"]) != 1 || q.Has("interval") {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	f, err := s.streamFilter(r, true)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	_, code := s.resolveReplay(ctx, f, q.Get("epoch"), q.Get("after"), true)
	if code == 0 {
		code = http.StatusOK
	}
	w.WriteHeader(code)
}

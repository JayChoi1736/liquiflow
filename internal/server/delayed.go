package server

import (
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/delaywire"
	"github.com/JayChoi1736/liquiflow/internal/hub"
)

// DelayedFeed serves a hub populated only with due events in the delay namespace.
type DelayedFeed struct {
	Duration time.Duration
	Hub      *hub.Hub
	Lag      func() (milliseconds int64, ok bool)
}

type delayedHealth struct {
	Delay string `json:"delay"`
	Ready bool   `json:"ready"`
	LagMS *int64 `json:"lag_ms,omitempty"`
}

func (d *DelayedFeed) health() delayedHealth {
	st := delayedHealth{Delay: d.Duration.String(), Ready: d.Hub != nil && d.Hub.Stats().EngineReady}
	if st.Ready && d.Lag != nil {
		if lag, ok := d.Lag(); ok {
			st.LagMS = &lag
		}
	}
	return st
}

// The delayed view reuses the feed handlers, but all stream admissions and
// archive slots still belong to the parent. Do not copy the parent's locks.
func (s *Server) delayedView() *Server {
	view := &Server{
		parent: s, OriginPatterns: s.OriginPatterns, Heartbeat: s.Heartbeat,
		Archive: s.Archive, WaitReady: true,
	}
	if d := s.Delayed; d != nil {
		view.delay, view.Hub = d.Duration, d.Hub
	}
	return view
}

func (s *Server) drain() *streamDrain {
	if s.parent != nil {
		return &s.parent.v1
	}
	return &s.v1
}

func (s *Server) selectFeed(live, delayed http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		raw := r.URL.RawQuery
		if count := queryFieldCount(raw, "delay"); count != 0 {
			q, err := url.ParseQuery(raw)
			d, parseErr := time.ParseDuration(q.Get("delay"))
			if err != nil || count != 1 || len(q["delay"]) != 1 || parseErr != nil || d <= 0 || d != s.delay || s.Hub == nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "delay must be one positive duration matching the configured feed"})
				return
			}
			if !cursorTierMatches(raw, d) {
				s.replayError(w, http.StatusConflict)
				return
			}
			delayed(w, r)
			return
		}
		if !cursorTierMatches(raw, 0) {
			s.parent.replayError(w, http.StatusConflict)
			return
		}
		live(w, r)
	}
}

// Check all explicit epochs, including ones URL.Query drops with a malformed
// semicolon, without changing legacy parsing of unrelated query fields.
func cursorTierMatches(raw string, delay time.Duration) bool {
	for field := range strings.FieldsFuncSeq(raw, func(r rune) bool { return r == '&' || r == ';' }) {
		key, value, _ := strings.Cut(field, "=")
		if key, err := url.QueryUnescape(key); err == nil && key == "epoch" {
			if epoch, err := url.QueryUnescape(value); err == nil && epoch != "" {
				if _, ok := archiveEpoch(delay, epoch); !ok {
					return false
				}
			}
		}
	}
	return true
}

func archiveEpoch(delay time.Duration, epoch string) (string, bool) {
	tier, original, delayed := delaywire.Parse(epoch)
	if delay == 0 {
		return epoch, !delayed
	}
	return original, delayed && tier == delay
}

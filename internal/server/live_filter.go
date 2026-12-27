package server

import (
	"errors"
	"net/http"
	"net/url"
	"strings"

	"github.com/JayChoi1736/liquiflow/internal/hub"
)

func (s *Server) liveFilter(r *http.Request) (hub.LiveFilter, error) {
	var f hub.LiveFilter
	raw := r.URL.RawQuery
	if count := queryFieldCount(raw, "interval"); count != 0 {
		values := r.URL.Query()["interval"]
		if count != 1 || len(values) != 1 {
			return f, errors.New("interval must be specified once: 100ms, 250ms, or 1s")
		}
		switch values[0] {
		case "100ms":
			f.Interval = hub.Interval100ms
		case "250ms":
			f.Interval = hub.Interval250ms
		case "1s":
			f.Interval = hub.Interval1s
		default:
			return f, errors.New("invalid interval; supported: 100ms, 250ms, 1s")
		}
		if queryFieldCount(raw, "epoch") != 0 || queryFieldCount(raw, "after") != 0 {
			return f, errors.New("interval cannot be combined with epoch or after")
		}
	}
	filter, err := s.streamFilter(r, true)
	f.Filter = filter
	return f, err
}

// Count named fields even when URL.Query would drop them for malformed values
// or raw semicolons. Leave parsing of unrelated, legacy fields unchanged.
func queryFieldCount(raw, name string) int {
	count := 0
	for field := range strings.FieldsFuncSeq(raw, func(r rune) bool { return r == '&' || r == ';' }) {
		key, _, _ := strings.Cut(field, "=")
		if key, err := url.QueryUnescape(key); err == nil && key == name {
			count++
		}
	}
	return count
}

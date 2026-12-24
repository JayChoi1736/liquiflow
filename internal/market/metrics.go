package market

import (
	"math"
	"strconv"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/metrics"
)

// Metrics returns the state for /metrics.
func (s *State) Metrics() []metrics.Metric {
	ready := int64(0)
	if s.Err() == nil {
		ready = 1
	}
	out := []metrics.Metric{{
		Name: "liquiflow_market_ready", Type: "gauge",
		Help:  "1 while the state for the spot API is proven, complete and fresh, else 0; the same as /readyz.",
		Value: ready,
	}}
	if age := s.Age(); age != math.MaxInt64 {
		out = append(out, metrics.Metric{
			Name: "liquiflow_market_data_age_milliseconds", Type: "gauge",
			Help:  "How old the state for the spot API can be. Absent until it has been current once.",
			Value: int64(age / time.Millisecond),
		})
	}
	v := s.view.Load()
	for _, sym := range v.symbols {
		sy := v.states[sym]
		sy.mu.Lock()
		u := sy.book.u
		sy.mu.Unlock()
		out = append(out, metrics.Metric{
			Name: "liquiflow_market_last_update_id", Type: "gauge",
			Help:   "Update ID of the full book, 0 without a book.",
			Labels: "symbol=" + strconv.Quote(sym.Name), Value: u,
		})
	}
	return out
}

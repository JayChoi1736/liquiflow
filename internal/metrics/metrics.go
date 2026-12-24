// Package metrics serves a few values in the Prometheus text exposition
// format (version 0.0.4), without a client library.
package metrics

import (
	"bytes"
	"fmt"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"
)

// Metric is one sample. Type is "gauge", "counter" or "histogram". Samples
// that share a Name and differ in Labels must follow each other.
type Metric struct {
	Name, Type, Help string
	Labels           string // `reason="queue_full"`, or empty
	Value            int64
	Histogram        *Histogram // instead of Labels and Value
}

// Histogram counts durations in fixed buckets.
type Histogram struct {
	bounds []time.Duration
	counts []atomic.Uint64 // for each bound, then for everything above
	sum    atomic.Int64
}

// NewHistogram returns a histogram with these upper bounds, in rising order.
func NewHistogram(bounds ...time.Duration) *Histogram {
	return &Histogram{bounds: bounds, counts: make([]atomic.Uint64, len(bounds)+1)}
}

// Observe counts n events that took d each.
func (h *Histogram) Observe(d time.Duration, n int) {
	i := 0
	for i < len(h.bounds) && d > h.bounds[i] {
		i++
	}
	h.counts[i].Add(uint64(n))
	h.sum.Add(int64(d) * int64(n))
}

func (h *Histogram) write(buf *bytes.Buffer, name string) {
	seconds := func(d time.Duration) string { return strconv.FormatFloat(d.Seconds(), 'g', -1, 64) }
	var total uint64
	for i := range h.counts {
		total += h.counts[i].Load()
		bound := "+Inf"
		if i < len(h.bounds) {
			bound = seconds(h.bounds[i])
		}
		fmt.Fprintf(buf, "%s_bucket{le=%q} %d\n", name, bound, total)
	}
	fmt.Fprintf(buf, "%s_sum %s\n%s_count %d\n", name, seconds(time.Duration(h.sum.Load())), name, total)
}

// ContentType is the Prometheus text format media type.
const ContentType = "text/plain; version=0.0.4; charset=utf-8"

// Handler serves the samples collect returns at request time.
func Handler(collect func() []Metric) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		var buf bytes.Buffer
		described := ""
		for _, m := range collect() {
			if m.Name != described {
				fmt.Fprintf(&buf, "# HELP %s %s\n# TYPE %s %s\n", m.Name, m.Help, m.Name, m.Type)
				described = m.Name
			}
			switch {
			case m.Histogram != nil:
				m.Histogram.write(&buf, m.Name)
			case m.Labels != "":
				fmt.Fprintf(&buf, "%s{%s} %d\n", m.Name, m.Labels, m.Value)
			default:
				fmt.Fprintf(&buf, "%s %d\n", m.Name, m.Value)
			}
		}
		w.Header().Set("Content-Type", ContentType)
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(buf.Bytes())
	})
}

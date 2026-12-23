// Package metrics serves a few values in the Prometheus text exposition
// format (version 0.0.4), without a client library.
package metrics

import (
	"bytes"
	"fmt"
	"net/http"
	"strconv"
)

// Metric is one unlabelled sample. Type is "gauge" or "counter".
type Metric struct {
	Name, Type, Help string
	Value            int64
}

// ContentType is the Prometheus text format media type.
const ContentType = "text/plain; version=0.0.4; charset=utf-8"

// Handler serves the samples collect returns at request time.
func Handler(collect func() []Metric) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		var buf bytes.Buffer
		for _, m := range collect() {
			fmt.Fprintf(&buf, "# HELP %s %s\n# TYPE %s %s\n%s %s\n", m.Name, m.Help, m.Name, m.Type, m.Name, strconv.FormatInt(m.Value, 10))
		}
		w.Header().Set("Content-Type", ContentType)
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(buf.Bytes())
	})
}

package metrics

import (
	"io"
	"net/http/httptest"
	"testing"
	"time"
)

func TestHandlerWritesTextFormat(t *testing.T) {
	h := Handler(func() []Metric {
		return []Metric{
			{Name: "a_slots", Type: "gauge", Help: "Slots.", Value: 3},
			{Name: "a_rejections_total", Type: "counter", Help: "Rejections.", Value: 0},
		}
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	body, _ := io.ReadAll(rec.Body)
	want := "# HELP a_slots Slots.\n# TYPE a_slots gauge\na_slots 3\n" +
		"# HELP a_rejections_total Rejections.\n# TYPE a_rejections_total counter\na_rejections_total 0\n"
	if string(body) != want {
		t.Fatalf("body:\n%s\nwant:\n%s", body, want)
	}
	if ct := rec.Header().Get("Content-Type"); ct != ContentType {
		t.Fatalf("Content-Type %q", ct)
	}
}

func TestHandlerWritesLabelsAndHistogram(t *testing.T) {
	delay := NewHistogram(5*time.Millisecond, time.Second)
	delay.Observe(5*time.Millisecond, 2) // a bound belongs to its bucket
	delay.Observe(100*time.Millisecond, 1)
	delay.Observe(2*time.Second, 1)
	h := Handler(func() []Metric {
		return []Metric{
			{Name: "a_total", Type: "counter", Help: "A.", Labels: `reason="x"`, Value: 1},
			{Name: "a_total", Type: "counter", Help: "A.", Labels: `reason="y"`, Value: 2},
			{Name: "d_seconds", Type: "histogram", Help: "D.", Histogram: delay},
		}
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	want := "# HELP a_total A.\n# TYPE a_total counter\n" +
		"a_total{reason=\"x\"} 1\na_total{reason=\"y\"} 2\n" +
		"# HELP d_seconds D.\n# TYPE d_seconds histogram\n" +
		"d_seconds_bucket{le=\"0.005\"} 2\nd_seconds_bucket{le=\"1\"} 3\nd_seconds_bucket{le=\"+Inf\"} 4\n" +
		"d_seconds_sum 2.11\nd_seconds_count 4\n"
	if got := rec.Body.String(); got != want {
		t.Fatalf("body:\n%s\nwant:\n%s", got, want)
	}
}

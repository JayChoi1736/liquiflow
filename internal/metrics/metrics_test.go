package metrics

import (
	"io"
	"net/http/httptest"
	"testing"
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

package server

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestViewerDisclosesSimulatedFeed(t *testing.T) {
	ts := httptest.NewServer((&Server{}).Handler())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("viewer status: %d", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	viewer := string(body)
	if !strings.Contains(viewer, `시뮬레이션 데이터`) || !strings.Contains(viewer, `실제 거래소 피드가 아닙니다`) {
		t.Fatal("viewer must disclose simulated data and distinguish it from a real exchange feed")
	}
}

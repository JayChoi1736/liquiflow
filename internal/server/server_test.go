package server

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/JayChoi1736/liquiflow/internal/hub"
)

func TestViewerDisclosesSimulatedFeed(t *testing.T) {
	ts := httptest.NewServer((&Server{Hub: hub.New(1)}).Handler())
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
	if !strings.Contains(viewer, `Simulated data`) || !strings.Contains(viewer, `not a real exchange feed`) {
		t.Fatal("viewer must disclose simulated data and distinguish it from a real exchange feed")
	}
}

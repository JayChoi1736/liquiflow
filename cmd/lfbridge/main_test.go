package main

import (
	"context"
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/bridge"
	"github.com/JayChoi1736/liquiflow/internal/feed"
)

type silentProducer struct{}

func (silentProducer) Produce(context.Context, *kgo.Record, func(*kgo.Record, error)) {}

func TestMetricsHandlerServesPending(t *testing.T) {
	b := &bridge.Bridge{Producer: silentProducer{}}
	b.Emit(feed.Event{Seq: 1, Type: feed.TypeHello, Raw: []byte(`{"seq":1,"type":"hello"}`)})
	b.Emit(feed.Event{Seq: 2, Type: feed.TypeTrade, Raw: []byte(`{"seq":2,"type":"trade"}`)})
	srv := httptest.NewServer(metricsHandler(b))
	defer srv.Close()
	resp, err := srv.Client().Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), "# TYPE lfbridge_kafka_produce_pending_records gauge\nlfbridge_kafka_produce_pending_records 2\n") {
		t.Fatalf("body:\n%s", body)
	}
	if resp, err := srv.Client().Get(srv.URL + "/healthz"); err != nil || resp.StatusCode != 404 {
		t.Fatalf("only /metrics is served; /healthz: %v %v", resp.StatusCode, err)
	}
}

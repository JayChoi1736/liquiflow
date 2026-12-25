package main

import (
	"context"
	"io"
	"net"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/bridge"
	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/feed/feedtest"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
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

// Recording on /metrics is 0 without an engine, 1 while the bridge records
// one, and 0 again when the engine is gone.
func TestMetricsHandlerServesRecording(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	engine, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()

	b := &bridge.Bridge{}
	run := &bridge.Runner{
		Bridge: b, Kafka: []kgo.Opt{kgo.SeedBrokers(cluster.ListenAddrs()...)},
		Topic: kafkalog.DefaultTopic, CheckpointTopic: kafkalog.DefaultCheckpointTopic,
		Engine: feed.Remote{Addr: engine.Addr().String()}, CheckpointInterval: time.Hour,
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = run.Run(ctx) }()
	defer func() { cancel(); <-done }()

	waitFor := func(value string) {
		t.Helper()
		want := "# TYPE lfbridge_recording gauge\nlfbridge_recording " + value + "\n"
		for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(5 * time.Millisecond) {
			rec := httptest.NewRecorder()
			metricsHandler(b).ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
			if strings.Contains(rec.Body.String(), want) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("want %q in:\n%s", want, rec.Body)
			}
		}
	}
	waitFor("0")
	conn, err := engine.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := io.WriteString(conn, strings.Join(feedtest.New(1, 1, "BTC-USD").Snapshot(), "\n")+"\n"); err != nil {
		t.Fatal(err)
	}
	waitFor("1")
	conn.Close()
	waitFor("0")
}

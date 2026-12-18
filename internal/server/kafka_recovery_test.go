package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/bridge"
	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
)

// The whole engine -> lfbridge -> Kafka -> gateway path across an engine
// disconnect: the bridge writes a disconnect marker, the gateway reading
// the log drops its state (/healthz 503, no snapshot or cursor), and after
// the engine comes back it serves only the new epoch.
func TestKafkaFeedRecoversAfterBridgeDisconnect(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cluster, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	opts := []kgo.Opt{kgo.SeedBrokers(cluster.ListenAddrs()...)}
	producer, err := kgo.NewClient(append(opts, kgo.DefaultProduceTopic(kafkalog.DefaultTopic))...)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	setupCtx, setupCancel := context.WithTimeout(ctx, 10*time.Second)
	defer setupCancel()
	if err := kafkalog.EnsureTopics(setupCtx, producer, kafkalog.DefaultTopic, kafkalog.DefaultCheckpointTopic); err != nil {
		t.Fatal(err)
	}

	// Engine stand-in; lfbridge's wiring (cmd/lfbridge) connects to it.
	engine, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	b := &bridge.Bridge{Producer: producer}
	remote := &feed.Remote{Addr: engine.Addr().String(), OnConnect: func() { b.NewEpoch("") }, OnDisconnect: b.Disconnect}
	bridgeDone := make(chan error, 1)
	go func() { bridgeDone <- remote.Run(ctx, b.Emit) }()

	// Gateway in -kafka mode (cmd/liquiflow): reads only the event log.
	h := hub.New(16)
	srv := httptest.NewServer((&Server{Hub: h, WaitReady: true}).Handler())
	defer srv.Close()
	src := &kafkalog.Source{
		Opts: opts, Topic: kafkalog.DefaultTopic, CheckpointTopic: kafkalog.DefaultCheckpointTopic,
		OnRestore: h.Restore, OnDisconnect: h.Reset, RetryInterval: 20 * time.Millisecond,
	}
	gatewayDone := make(chan error, 1)
	go func() { gatewayDone <- src.Run(ctx, h.Publish) }()
	defer func() {
		cancel()
		<-bridgeDone
		<-gatewayDone
		// Deliver the bridge's final marker before the producer closes.
		flushCtx, flushCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer flushCancel()
		_ = producer.Flush(flushCtx)
	}()

	get := func(path string, body any) int {
		t.Helper()
		resp, err := srv.Client().Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if err := json.NewDecoder(resp.Body).Decode(body); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		return resp.StatusCode
	}
	type state struct {
		health, cursor, snapshot int
		ready                    bool
		disconnects, reconnects  uint64
		epoch                    string
		seq                      uint64
		bboEpoch                 string
	}
	read := func() state {
		t.Helper()
		var health struct {
			Ready       bool   `json:"engine_ready"`
			Disconnects uint64 `json:"feed_disconnects"`
			Reconnects  uint64 `json:"feed_reconnects"`
		}
		var cursor struct {
			Epoch string `json:"epoch"`
			Seq   uint64 `json:"seq"`
		}
		var snap struct {
			BBO *struct {
				Epoch string `json:"epoch"`
			} `json:"bbo"`
		}
		s := state{
			health:   get("/healthz", &health),
			cursor:   get("/v1/cursor", &cursor),
			snapshot: get("/v1/snapshot/A", &snap),
		}
		s.ready, s.disconnects, s.reconnects = health.Ready, health.Disconnects, health.Reconnects
		s.epoch, s.seq = cursor.Epoch, cursor.Seq
		if snap.BBO != nil {
			s.bboEpoch = snap.BBO.Epoch
		}
		return s
	}
	wait := func(step string, want state) {
		t.Helper()
		got := read()
		for deadline := time.Now().Add(5 * time.Second); got != want && time.Now().Before(deadline); {
			time.Sleep(10 * time.Millisecond)
			got = read()
		}
		if got != want {
			t.Fatalf("%s:\n got %+v\nwant %+v", step, got, want)
		}
	}
	// newEpoch waits for the bridge's OnConnect, which runs once the engine's
	// first line arrives and so lags the engine's Accept.
	newEpoch := func(prev string) string {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); b.Epoch() == prev; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("bridge stayed on epoch %q", prev)
			}
		}
		return b.Epoch()
	}
	serve := func(lines ...string) net.Conn {
		t.Helper()
		conn, err := engine.Accept()
		if err != nil {
			t.Fatal(err)
		}
		for _, l := range lines {
			if _, err := io.WriteString(conn, l+"\n"); err != nil {
				t.Fatal(err)
			}
		}
		return conn
	}

	conn := serve(
		`{"seq":1,"type":"hello","symbols":["A"]}`,
		`{"seq":1,"type":"bbo","sym":"A","bid":null,"ask":null,"snapshot":true}`,
		`{"seq":2,"ts":5,"type":"trade","sym":"A","px":100,"qty":3}`,
	)
	epoch1 := newEpoch("")
	wait("ready on the first epoch", state{
		health: http.StatusOK, cursor: http.StatusOK, snapshot: http.StatusOK, ready: true,
		epoch: epoch1, seq: 2, bboEpoch: epoch1,
	})

	// The engine drops the bridge. Remote redials at once, but the engine
	// does not answer until we accept, so only the marker reaches the log.
	conn.Close()
	disconnected := state{
		health: http.StatusServiceUnavailable, cursor: http.StatusServiceUnavailable,
		snapshot: http.StatusServiceUnavailable, disconnects: 1,
	}
	wait("unready after the disconnect marker", disconnected)
	time.Sleep(300 * time.Millisecond) // past Remote's redial backoff
	wait("still unready while the engine is silent", disconnected)

	conn = serve(
		`{"seq":1,"type":"hello","symbols":["A"]}`, // the engine restarted
		`{"seq":1,"type":"bbo","sym":"A","bid":null,"ask":null,"snapshot":true}`,
		`{"seq":2,"ts":9,"type":"trade","sym":"A","px":101,"qty":1}`,
		`{"seq":3,"ts":10,"type":"trade","sym":"A","px":102,"qty":1}`,
	)
	defer conn.Close()
	epoch2 := newEpoch(epoch1)
	if !(epoch1 < epoch2) {
		t.Fatalf("reconnect epoch %q must sort after %q", epoch2, epoch1)
	}
	wait("ready on the new epoch", state{
		health: http.StatusOK, cursor: http.StatusOK, snapshot: http.StatusOK, ready: true,
		disconnects: 1, reconnects: 1, epoch: epoch2, seq: 3, bboEpoch: epoch2,
	})

	// The log holds the marker between the epochs, at the old epoch's last seq.
	want := []string{
		epoch1 + "/hello/1", epoch1 + "/bbo/1", epoch1 + "/trade/2", epoch1 + "/disconnect/2",
		epoch2 + "/hello/1", epoch2 + "/bbo/1", epoch2 + "/trade/2", epoch2 + "/trade/3",
	}
	consumer, err := kgo.NewClient(append(opts, kgo.ConsumeTopics(kafkalog.DefaultTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))...)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	pollCtx, pollCancel := context.WithTimeout(ctx, 5*time.Second)
	defer pollCancel()
	var got []string
	for len(got) < len(want) && pollCtx.Err() == nil {
		consumer.PollFetches(pollCtx).EachRecord(func(r *kgo.Record) {
			ev, err := feed.Parse(r.Value)
			if err != nil {
				t.Fatalf("offset %d: %v", r.Offset, err)
			}
			got = append(got, fmt.Sprintf("%s/%s/%d", ev.Epoch, ev.Type, ev.Seq))
		})
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("event log:\n got %v\nwant %v", got, want)
	}
}

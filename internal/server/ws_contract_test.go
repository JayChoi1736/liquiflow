package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"net/http/httptrace"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
)

const wsDirectHello = `{"seq":1,"type":"hello","symbols":["A"]}`

type wsEventHeader struct {
	Type  string  `json:"type"`
	Seq   *int    `json:"seq"`
	Epoch *string `json:"epoch"`
}

func readWSContractEvent(t *testing.T, ctx context.Context, conn *websocket.Conn, kind string, seq int, epoch string) {
	t.Helper()
	mt, msg, err := conn.Read(ctx)
	if err != nil || mt != websocket.MessageText {
		t.Fatalf("%s seq %d: read message type %v (%v), want text", kind, seq, mt, err)
	}
	var got wsEventHeader
	if err := json.Unmarshal(msg, &got); err != nil {
		t.Fatalf("%s seq %d: want one JSON object, got %q: %v", kind, seq, msg[:min(len(msg), 160)], err)
	}
	if got.Type != kind || got.Seq == nil || *got.Seq != seq ||
		(epoch != "" && (got.Epoch == nil || *got.Epoch != epoch)) {
		t.Fatalf("want %s seq %d epoch %q, got %q", kind, seq, epoch, msg[:min(len(msg), 160)])
	}
}

func TestWSSlowConsumerDoesNotDropHealthySubscribers(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	h := hub.New(2)
	publishReplay(t, h, wsDirectHello)
	s := &Server{Hub: h}
	srv := httptest.NewUnstartedServer(s.Handler())
	l := &pausedWriterListener{Listener: srv.Listener, pause: make(chan struct{}), writing: make(chan struct{}, 1), resume: make(chan struct{})}
	srv.Listener = l
	srv.Start()
	t.Cleanup(srv.Close)
	resume := sync.OnceFunc(func() { close(l.resume) })
	defer resume()
	url := srv.URL + "/v1/ws"

	slowCtx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
		l.peer = info.Conn.LocalAddr().String()
	}})
	slow := dialHeartbeatPeer(t, slowCtx, url, nil)
	readWSContractEvent(t, ctx, slow, "hello", 1, "")
	healthy := []*websocket.Conn{dialHeartbeatPeer(t, ctx, url, nil), dialHeartbeatPeer(t, ctx, url, nil)}
	for _, conn := range healthy {
		readWSContractEvent(t, ctx, conn, "hello", 1, "")
	}
	waitSubscribers(t, s, 3)

	publish := func(seq int) {
		t.Helper()
		publishReplay(t, h, fmt.Sprintf(`{"seq":%d,"type":"trade","sym":"A"}`, seq))
		for _, conn := range healthy {
			readWSContractEvent(t, ctx, conn, "trade", seq, "")
		}
	}
	// Model a full TCP send buffer without relying on OS buffer sizes.
	close(l.pause)
	publish(2)
	awaitShutdown(t, ctx, l.writing, "a blocked write to the slow peer")
	for seq := 3; seq <= 6; seq++ {
		publish(seq)
	}
	waitSubscribers(t, s, 2)
	if got := healthCount(t, s, "dropped_subscribers"); got != 1 {
		t.Fatalf("dropped subscribers = %d, want one queue overflow", got)
	}

	// Resume reads only after eviction so the peer can receive the close frame.
	resume()
	for {
		_, _, err := slow.Read(ctx)
		if err == nil {
			continue // data already queued when the hub evicted the slow peer
		}
		var closeErr websocket.CloseError
		if !errors.As(err, &closeErr) || closeErr.Code != 1013 || closeErr.Reason != "slow consumer" {
			t.Fatalf("slow peer: %v, want close 1013 slow consumer", err)
		}
		break
	}
	publish(7)
	waitSubscribers(t, s, 2)
	for _, conn := range healthy {
		_ = conn.CloseNow()
	}
	waitSubscribers(t, s, 0)
}

func TestWSKafkaSnapshotReplayAndLiveMessageContract(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	const topic, checkpoints, epoch = "ws-contract-events", "ws-contract-checkpoints", "e1"
	broker := kfake.MustCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic, checkpoints))
	t.Cleanup(broker.Close)
	opts := []kgo.Opt{kgo.SeedBrokers(broker.ListenAddrs()...)}
	producer, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)
	produce := func(lines ...string) {
		t.Helper()
		var records []*kgo.Record
		for _, line := range lines {
			records = append(records, &kgo.Record{Topic: topic, Value: []byte(line)})
		}
		if err := producer.ProduceSync(ctx, records...).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	produce(heartbeatHello,
		`{"epoch":"e1","seq":1,"type":"depth","sym":"A","snapshot":true,"bids":[],"asks":[]}`,
		`{"epoch":"e1","seq":1,"type":"bbo","sym":"A","snapshot":true,"bid":null,"ask":null}`,
		heartbeatTrade(2), heartbeatTrade(3), heartbeatTrade(4))

	// Keep seq 4 in the journal; resuming after seq 1 must read Kafka.
	h := hub.NewWithJournal(8, 1, 1<<20)
	s := &Server{Hub: h, WaitReady: true, Archive: KafkaArchive{&kafkalog.Archive{Opts: opts, Topic: topic}}}
	source := &kafkalog.Source{Opts: opts, Topic: topic, CheckpointTopic: checkpoints, OnRestore: h.Restore, OnDisconnect: h.Reset}
	caughtUp := make(chan struct{})
	markCaughtUp := sync.OnceFunc(func() { close(caughtUp) })
	sourceDone := make(chan error, 1)
	go func() {
		sourceDone <- source.Run(ctx, func(ev feed.Event) {
			h.Publish(ev)
			if ev.Seq == 4 {
				markCaughtUp()
			}
		})
	}()
	defer func() {
		cancel()
		if err := <-sourceDone; err != nil && !errors.Is(err, ctx.Err()) {
			t.Errorf("Kafka source stopped: %v", err)
		}
	}()
	awaitShutdown(t, ctx, caughtUp, "the gateway to read seq 4 from Kafka")

	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)
	url := srv.URL + "/v1/ws"
	snapshot := dialHeartbeatPeer(t, ctx, url, nil)
	for _, kind := range []string{"hello", "depth", "bbo"} {
		readWSContractEvent(t, ctx, snapshot, kind, 1, epoch)
	}
	archive := dialHeartbeatPeer(t, ctx, url+"?epoch=e1&after=1", nil)
	for seq := 2; seq <= 4; seq++ {
		readWSContractEvent(t, ctx, archive, "trade", seq, epoch)
	}
	journal := dialHeartbeatPeer(t, ctx, url+"?epoch=e1&after=3", nil)
	readWSContractEvent(t, ctx, journal, "trade", 4, epoch)
	waitSubscribers(t, s, 3)

	produce(heartbeatTrade(5))
	for _, conn := range []*websocket.Conn{snapshot, archive, journal} {
		readWSContractEvent(t, ctx, conn, "trade", 5, epoch)
	}
}

func TestWSClientDataClosesConnection(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  websocket.MessageType
	}{
		{"text", websocket.MessageText},
		{"binary", websocket.MessageBinary},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			h := hub.New(2)
			publishReplay(t, h, wsDirectHello)
			s := &Server{Hub: h}
			url, ended := startHeartbeatServer(t, s)
			conn := dialHeartbeatPeer(t, ctx, url, nil)
			readWSContractEvent(t, ctx, conn, "hello", 1, "")
			if err := conn.Write(ctx, tc.typ, []byte(`{"op":"subscribe"}`)); err != nil {
				t.Fatal(err)
			}
			wantReplayClose(t, ctx, conn, 1008, "unexpected data message")
			waitHeartbeatHandler(t, ctx, ended, "")
			waitSubscribers(t, s, 0)
		})
	}
}

package server

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/bridge"
	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
)

// A seq gap inside one epoch of the Kafka log (consecutive offsets, a
// missing seq) on the engine -> lfbridge -> Kafka -> gateway path: the
// gateway stops serving at the gap (/healthz, /v1/cursor and the snapshot
// answer 503), no event after the gap reaches a stream opened before it,
// and a cursor from before the gap cannot resume replay, neither while
// unready nor after the gateway recovers on the next epoch.
func TestKafkaFeedUnreadyAfterSeqGap(t *testing.T) {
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

	// Engine stand-in behind the bridge, wired as cmd/lfbridge does. The
	// bridge copies seqs as given, so a seq the engine skips is a seq gap
	// in the log, the same as a record the bridge failed to write.
	engine, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	b := &bridge.Bridge{Producer: producer}
	remote := &feed.Remote{Addr: engine.Addr().String(), OnConnect: func() { b.NewEpoch("") }, OnDisconnect: b.Disconnect}
	bridgeDone := make(chan error, 1)
	go func() { bridgeDone <- remote.Run(ctx, b.Emit) }()

	// Gateway in -kafka mode, wired as cmd/liquiflow does, including the
	// archive that serves replay cursors from the log.
	h := hub.New(16)
	srv := httptest.NewServer((&Server{
		Hub: h, WaitReady: true,
		Archive: KafkaArchive{Archive: &kafkalog.Archive{Opts: opts, Topic: kafkalog.DefaultTopic}},
	}).Handler())
	defer srv.Close()
	src := &kafkalog.Source{
		Opts: opts, Topic: kafkalog.DefaultTopic, CheckpointTopic: kafkalog.DefaultCheckpointTopic,
		OnRestore: h.Restore, OnDisconnect: h.Reset, RetryInterval: 20 * time.Millisecond,
	}
	gatewayDone := make(chan error, 1)
	go func() { gatewayDone <- src.Run(ctx, h.Publish) }()
	defer func() {
		srv.CloseClientConnections()
		cancel()
		<-bridgeDone
		<-gatewayDone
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
		var snap map[string]any
		s := state{
			health:   get("/healthz", &health),
			cursor:   get("/v1/cursor", &cursor),
			snapshot: get("/v1/snapshot/A", &snap),
		}
		s.ready, s.disconnects, s.reconnects = health.Ready, health.Disconnects, health.Reconnects
		s.epoch, s.seq = cursor.Epoch, cursor.Seq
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
	newEpoch := func(prev string) string {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); b.Epoch() == prev; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("bridge stayed on epoch %q", prev)
			}
		}
		return b.Epoch()
	}
	send := func(conn net.Conn, lines ...string) {
		t.Helper()
		for _, l := range lines {
			if _, err := io.WriteString(conn, l+"\n"); err != nil {
				t.Fatal(err)
			}
		}
	}
	accept := func() net.Conn {
		t.Helper()
		conn, err := engine.Accept()
		if err != nil {
			t.Fatal(err)
		}
		return conn
	}
	// replayStatus asks to resume from a cursor and returns the status
	// with the events served before the response ends or 500ms pass.
	replayStatus := func(epoch string, after uint64) (int, []string) {
		t.Helper()
		rctx, rcancel := context.WithTimeout(ctx, 5*time.Second)
		defer rcancel()
		req, _ := http.NewRequestWithContext(rctx, "GET", fmt.Sprintf("%s/v1/replay?epoch=%s&after=%d", srv.URL, epoch, after), nil)
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return resp.StatusCode, nil
		}
		events := make(chan string, 64)
		go readSSE(resp.Body, events)
		var got []string
		for timeout := time.After(500 * time.Millisecond); ; {
			select {
			case ev, ok := <-events:
				if !ok {
					return resp.StatusCode, got
				}
				got = append(got, ev)
			case <-timeout:
				return resp.StatusCode, got
			}
		}
	}

	conn := accept()
	send(conn,
		`{"seq":1,"type":"hello","symbols":["A"]}`,
		`{"seq":1,"type":"bbo","sym":"A","bid":null,"ask":null,"snapshot":true}`,
		`{"seq":2,"ts":5,"type":"trade","sym":"A","px":100,"qty":3}`,
		`{"seq":3,"ts":6,"type":"trade","sym":"A","px":101,"qty":1}`,
	)
	epoch1 := newEpoch("")
	wait("ready before the gap", state{
		health: http.StatusOK, cursor: http.StatusOK, snapshot: http.StatusOK, ready: true,
		epoch: epoch1, seq: 3,
	})

	// A client resumes from an early cursor and keeps the stream open
	// across the gap.
	sctx, scancel := context.WithCancel(ctx)
	defer scancel()
	req, _ := http.NewRequestWithContext(sctx, "GET", fmt.Sprintf("%s/v1/replay?epoch=%s&after=1", srv.URL, epoch1), nil)
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("replay before the gap: status %d", resp.StatusCode)
	}
	stream := make(chan string, 64)
	go readSSE(resp.Body, stream)
	expectStream := func(step string, want ...string) {
		t.Helper()
		var got []string
		for timeout := time.After(5 * time.Second); len(got) < len(want); {
			select {
			case ev, ok := <-stream:
				if !ok {
					t.Fatalf("%s: stream ended after %v, want %v", step, got, want)
				}
				got = append(got, ev)
			case <-timeout:
				t.Fatalf("%s: stream got %v, want %v", step, got, want)
			}
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("%s: stream got %v, want %v", step, got, want)
		}
	}
	expectStream("replay before the gap", epoch1+"/trade/2", epoch1+"/trade/3")

	// seq 4 never reaches the log; seq 5 and 6 do.
	send(conn,
		`{"seq":5,"ts":8,"type":"trade","sym":"A","px":103,"qty":1}`,
		`{"seq":6,"ts":9,"type":"trade","sym":"A","px":104,"qty":1}`,
	)
	unready := state{
		health: http.StatusServiceUnavailable, cursor: http.StatusServiceUnavailable,
		snapshot: http.StatusServiceUnavailable, disconnects: 1,
	}
	wait("unready after the seq gap", unready)

	// The engine keeps sending on the same epoch; no hello or checkpoint
	// vouches for the state, so the gateway stays unready.
	send(conn, `{"seq":7,"ts":10,"type":"trade","sym":"A","px":105,"qty":1}`)
	time.Sleep(300 * time.Millisecond)
	wait("still unready while the epoch continues past the gap", unready)

	// The pre-gap cursor cannot continue: the gateway asks the client to
	// retry rather than serving events across the gap.
	for _, after := range []uint64{1, 3} {
		if code, events := replayStatus(epoch1, after); code != http.StatusServiceUnavailable {
			t.Fatalf("replay %s/%d while unready: status %d with %v, want 503", epoch1, after, code, events)
		}
	}

	// Recovery: the engine connection ends (the bridge writes its marker)
	// and the engine comes back with a new epoch.
	conn.Close()
	conn = accept()
	defer conn.Close()
	send(conn,
		`{"seq":1,"type":"hello","symbols":["A"]}`,
		`{"seq":1,"type":"bbo","sym":"A","bid":null,"ask":null,"snapshot":true}`,
		`{"seq":2,"ts":20,"type":"trade","sym":"A","px":110,"qty":2}`,
	)
	// The bridge starts the epoch once the engine's first line shows it
	// accepted the connection (OnConnect runs after Dial).
	epoch2 := newEpoch(epoch1)
	wait("ready on the new epoch", state{
		health: http.StatusOK, cursor: http.StatusOK, snapshot: http.StatusOK, ready: true,
		disconnects: 1, reconnects: 1, epoch: epoch2, seq: 2,
	})

	// The open stream skipped everything after the gap and picked up at
	// the new epoch's hello.
	expectStream("stream across the gap and recovery",
		epoch2+"/hello/1", epoch2+"/bbo/1", epoch2+"/trade/2")

	// Pre-gap cursors stay ended after recovery.
	for _, after := range []uint64{1, 3} {
		if code, events := replayStatus(epoch1, after); code != http.StatusConflict {
			t.Fatalf("replay %s/%d after recovery: status %d with %v, want 409", epoch1, after, code, events)
		}
	}
	// The new epoch's cursor resumes.
	if code, events := replayStatus(epoch2, 1); code != http.StatusOK || fmt.Sprint(events) != fmt.Sprint([]string{epoch2 + "/trade/2"}) {
		t.Fatalf("replay %s/1 after recovery: status %d with %v, want 200 with trade/2", epoch2, code, events)
	}

	// The gap is really in the log: consecutive offsets, seq 3 then 5.
	want := []string{
		epoch1 + "/hello/1", epoch1 + "/bbo/1", epoch1 + "/trade/2", epoch1 + "/trade/3",
		epoch1 + "/trade/5", epoch1 + "/trade/6", epoch1 + "/trade/7", epoch1 + "/disconnect/7",
		epoch2 + "/hello/1", epoch2 + "/bbo/1", epoch2 + "/trade/2",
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
	var next int64
	for len(got) < len(want) && pollCtx.Err() == nil {
		consumer.PollFetches(pollCtx).EachRecord(func(r *kgo.Record) {
			if r.Offset != next {
				t.Fatalf("log offset %d, want %d", r.Offset, next)
			}
			next++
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

// readSSE sends epoch/type/seq for each SSE data line until body ends.
func readSSE(body io.Reader, out chan<- string) {
	defer close(out)
	sc := bufio.NewScanner(body)
	for sc.Scan() {
		data, ok := strings.CutPrefix(sc.Text(), "data: ")
		if !ok {
			continue
		}
		var ev struct {
			Epoch string `json:"epoch"`
			Type  string `json:"type"`
			Seq   uint64 `json:"seq"`
		}
		if json.Unmarshal([]byte(data), &ev) != nil {
			out <- "unparsed:" + data
			continue
		}
		out <- fmt.Sprintf("%s/%s/%d", ev.Epoch, ev.Type, ev.Seq)
	}
}

package server

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
)

type archiveAfterOpen struct {
	Archive
	then func() error
}

func (a archiveAfterOpen) Open(ctx context.Context, epoch string, after uint64) (ArchiveReader, error) {
	r, err := a.Archive.Open(ctx, epoch, after)
	if err != nil {
		return nil, err
	}
	if err := a.then(); err != nil {
		r.Close()
		return nil, err
	}
	return r, nil
}

func TestKafkaArchiveReplaySignals(t *testing.T) {
	const topic = "replay-events"
	const query = "epoch=e1&after=1&types=trade"
	for _, tc := range []struct {
		name   string
		broker *kerr.Error
		code   websocket.StatusCode
		reason string
	}{
		{"broker unavailable", kerr.BrokerNotAvailable, 1013, "replay interrupted"},
		{"request timed out", kerr.RequestTimedOut, 1013, "replay interrupted"},
		{"retention advanced", nil, 4409, "snapshot required"},
		{"empty fetch", nil, 0, ""},
	} {
		for _, protocol := range []string{"WS", "SSE"} {
			t.Run(protocol+"/"+tc.name, func(t *testing.T) {
				cluster := kfake.MustCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic))
				t.Cleanup(cluster.Close)
				// Wait for a poll before fetching, so the fault can start after cursor lookup.
				opts := []kgo.Opt{kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.MaxConcurrentFetches(0), kgo.FetchMaxWait(150 * time.Millisecond)}
				producer, err := kgo.NewClient(opts...)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(producer.Close)
				ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
				defer cancel()
				produce := func(events ...string) {
					t.Helper()
					records := make([]*kgo.Record, 0, len(events))
					for _, event := range events {
						records = append(records, &kgo.Record{Topic: topic, Value: []byte(event)})
					}
					if err := producer.ProduceSync(ctx, records...).FirstErr(); err != nil {
						t.Fatal(err)
					}
				}
				produce(heartbeatHello)
				if tc.code != 0 {
					produce(heartbeatTrade(2), heartbeatTrade(3), heartbeatTrade(4))
				}
				h := hub.NewWithJournal(1, 1, 1<<20)
				h.Publish(logEvent(t, heartbeatHello))
				for seq := 2; seq <= 4; seq++ {
					h.Publish(logEvent(t, heartbeatTrade(seq)))
				}
				fault := make(chan *kfake.FaultHandle, 1)
				archive := archiveAfterOpen{
					Archive: KafkaArchive{&kafkalog.Archive{Opts: opts, Topic: topic}},
					then: sync.OnceValue(func() error {
						if tc.code == 4409 {
							return cluster.DeleteRecords(topic, 0, 2)
						}
						fault <- cluster.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Fetch}, Topic: topic, Err: tc.broker, Observe: tc.code == 0, Count: -1})
						return nil
					}),
				}
				s := &Server{Hub: h, Archive: archive}
				url, ended := startHeartbeatServer(t, s)
				open := func() (readTrade func(int), readFailure func(), closeStream func()) {
					t.Helper()
					if protocol == "WS" {
						conn := dialHeartbeatPeer(t, ctx, url+"?"+query, nil)
						return func(seq int) { readHeartbeatText(t, ctx, conn, heartbeatTrade(seq)) },
							func() { wantReplayClose(t, ctx, conn, tc.code, tc.reason) }, func() { _ = conn.CloseNow() }
					}
					req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(url, "/v1/ws")+"/v1/replay?"+query, nil)
					if err != nil {
						t.Fatal(err)
					}
					resp, err := http.DefaultClient.Do(req)
					if err != nil {
						t.Fatal(err)
					}
					closeBody := func() { _ = resp.Body.Close() }
					t.Cleanup(closeBody)
					if resp.StatusCode != http.StatusOK {
						t.Fatalf("SSE status = %d, want 200", resp.StatusCode)
					}
					r := bufio.NewReader(resp.Body)
					return func(seq int) {
							want := fmt.Sprintf("event: trade\nid: %d\ndata: %s\n\n", seq, heartbeatTrade(seq))
							got := make([]byte, len(want))
							if _, err := io.ReadFull(r, got); err != nil || string(got) != want {
								t.Fatalf("SSE event = %q (%v), want %q", got, err, want)
							}
						}, func() {
							want := fmt.Sprintf("event: error\ndata: {\"code\":%d,\"error\":%q}\n\n", tc.code, tc.reason)
							if got, err := io.ReadAll(r); err != nil || string(got) != want {
								t.Fatalf("SSE terminal event = %q (%v), want %q", got, err, want)
							}
						}, closeBody
				}

				readTrade, readFailure, closeStream := open()
				if tc.code != 0 {
					readFailure()
					closeStream()
					waitHeartbeatHandler(t, ctx, ended, query)
					assertReplayResourcesFree(t, s)
				}
				if tc.code == 4409 {
					return
				}
				f := <-fault
				if tc.code == 0 {
					// The second empty Fetch starts after the first 150 ms wait, past one replay poll.
					if err := f.Wait(ctx, 2); err != nil {
						t.Fatalf("waiting for empty fetches: %v", err)
					}
					produce(heartbeatTrade(2), heartbeatTrade(3), heartbeatTrade(4))
				} else {
					if f.Hits() == 0 {
						t.Fatal("no Kafka Fetch received the injected error")
					}
					f.Remove()
					readTrade, _, closeStream = open()
				}
				for seq := 2; seq <= 4; seq++ {
					readTrade(seq)
				}
				waitForReplayHandover(t, ctx, s)
				h.Publish(logEvent(t, heartbeatTrade(5)))
				readTrade(5)
				closeStream()
				waitHeartbeatHandler(t, ctx, ended, query)
				assertReplayResourcesFree(t, s)
			})
		}
	}
}

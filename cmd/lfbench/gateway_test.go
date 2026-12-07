package main

import (
	"context"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/JayChoi1736/liquiflow/internal/server"
)

// Exercises the real gateway fan-out with a fixed-rate synthetic in-process feed.
func TestGatewaySubscriberScenarios(t *testing.T) {
	for _, count := range []int{1, 10} {
		t.Run(fmt.Sprintf("subscribers_%d", count), func(t *testing.T) {
			h := hub.New(8192)
			gateway := httptest.NewServer((&server.Server{Hub: h}).Handler())
			defer gateway.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan struct{})
			go func() {
				defer close(done)
				ticker := time.NewTicker(5 * time.Millisecond) // fixed 200 publish attempts/s
				defer ticker.Stop()
				var seq uint64
				for {
					select {
					case <-ctx.Done():
						return
					case <-ticker.C:
						seq++
						raw := []byte(fmt.Sprintf(`{"seq":%d,"ts":%d,"type":"trade","sym":"BTC-USD"}`, seq, time.Now().UnixNano()))
						h.Publish(feed.Event{Seq: seq, Type: feed.TypeTrade, Sym: "BTC-USD", Raw: raw})
					}
				}
			}()
			url := "ws" + strings.TrimPrefix(gateway.URL, "http") + "/v1/ws"
			results, err := runSubscribers(ctx, url, count, 50*time.Millisecond, 250*time.Millisecond)
			cancel()
			<-done
			if err != nil {
				t.Fatal(err)
			}
			for i, r := range results {
				if r.events == 0 || len(r.lat) == 0 || r.closed {
					t.Errorf("subscriber %d: %+v", i+1, r)
				}
			}
			deadline := time.Now().Add(time.Second)
			for h.Stats().Subscribers != 0 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if h.Stats().Subscribers != 0 {
				t.Errorf("gateway retained %d subscribers", h.Stats().Subscribers)
			}
			var text strings.Builder
			reportSubscribers(&text, results, 250*time.Millisecond)
			t.Logf("fixed synthetic 200 publish attempts/s, gateway queue 8192, warmup 50ms, duration 250ms:\n%s", text.String())
		})
	}
}

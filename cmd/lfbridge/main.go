// Command lfbridge copies a liquiflow-engine event stream into a Kafka topic,
// the durable event log that ClickHouse and other consumers read from.
//
//	lfbridge -connect unix:/run/liquiflow/engine.sock -brokers kafka:9092
//
// It connects to the engine like a gateway does (the engine serves several
// consumers at once), so it adds no work to the gateways' delivery path.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/bridge"
	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
	"github.com/JayChoi1736/liquiflow/internal/metrics"
)

func main() {
	var (
		connect   = flag.String("connect", "", "engine address (host:port or unix:/path)")
		tokenFile = flag.String("engine-token-file", "", "file with the token for a TCP -connect (the engine's --auth-token-file format; first token is used, re-read on every reconnect)")
		brokers   = flag.String("brokers", "127.0.0.1:9092", "comma-separated Kafka seed brokers")
		topic     = flag.String("topic", kafkalog.DefaultTopic, "Kafka topic for engine events (one partition)")
		cpTopic   = flag.String("checkpoint-topic", kafkalog.DefaultCheckpointTopic, "compacted Kafka topic for gateway checkpoints")
		cpEvery   = flag.Duration("checkpoint-interval", 10*time.Second, "how often to write a checkpoint")
		logLevel  = flag.String("log-level", "info", "debug, info, warn or error")
		metricsAt = flag.String("metrics-addr", "", "HTTP listen address for GET /metrics (Prometheus text format), e.g. :9464; empty disables it")
	)
	flag.Parse()
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(*logLevel)); err != nil || *connect == "" {
		slog.Error("usage: lfbridge -connect ADDR [-engine-token-file PATH] [-brokers LIST] [-topic NAME]")
		os.Exit(2)
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: lvl})))

	seeds := kgo.SeedBrokers(strings.Split(*brokers, ",")...)
	client, err := kgo.NewClient(
		seeds,
		kgo.DefaultProduceTopic(*topic),
		kgo.ProducerBatchCompression(kgo.ZstdCompression()),
	)
	if err != nil {
		slog.Error("kafka client", "err", err)
		os.Exit(1)
	}
	defer client.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Topics, and the latest epoch so new epochs sort after it.
	var prevEpoch string
	for backoff := 250 * time.Millisecond; ; backoff = min(backoff*2, 5*time.Second) {
		err := kafkalog.EnsureTopics(ctx, client, *topic, *cpTopic)
		if err == nil {
			var cp kafkalog.Checkpoint
			cp, _, err = kafkalog.LatestCheckpoint(ctx, []kgo.Opt{seeds}, *cpTopic, *topic)
			prevEpoch = cp.Epoch
			// The log may hold a later epoch than the last checkpoint.
			var last string
			if err == nil {
				last, err = kafkalog.LastEpoch(ctx, []kgo.Opt{seeds}, *topic)
			}
			prevEpoch = max(prevEpoch, last)
		}
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			os.Exit(1)
		}
		slog.Warn("kafka not ready; retrying", "err", err, "in", backoff)
		time.Sleep(backoff)
	}

	b := &bridge.Bridge{Producer: client}
	if *metricsAt != "" {
		serveMetrics(ctx, stop, *metricsAt, b)
	}
	go func() {
		stats := time.NewTicker(30 * time.Second)
		defer stats.Stop()
		cps := time.NewTicker(*cpEvery)
		defer cps.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-stats.C:
				produced, failed := b.Stats()
				slog.Info("stats", "epoch", b.Epoch(), "produced", produced, "failed", failed)
			case <-cps.C:
				writeCheckpoint(client, b, *cpTopic, *topic)
			}
		}
	}()

	slog.Info("bridging", "engine", *connect, "brokers", *brokers, "topic", *topic, "after_epoch", prevEpoch)
	r := &feed.Remote{
		Addr:         *connect,
		TokenFile:    *tokenFile,
		OnConnect:    func() { b.NewEpoch(prevEpoch) },
		OnDisconnect: b.Disconnect,
	}
	// A record Kafka finally rejected ends the connection: the reconnect
	// starts a new epoch with a fresh engine snapshot.
	for ctx.Err() == nil {
		connCtx, cancel := context.WithCancel(ctx)
		b.OnFailure(cancel)
		_ = r.Run(connCtx, b.Emit)
		cancel()
	}

	flushCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := client.Flush(flushCtx); err != nil {
		slog.Warn("flush on shutdown incomplete", "err", err)
	}
	writeCheckpoint(client, b, *cpTopic, *topic)
	if err := client.Flush(flushCtx); err != nil {
		slog.Warn("checkpoint flush on shutdown incomplete", "err", err)
	}
	produced, failed := b.Stats()
	slog.Info("stopped", "produced", produced, "failed", failed)
}

func metricsHandler(b *bridge.Bridge) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", metrics.Handler(func() []metrics.Metric {
		return []metrics.Metric{{
			Name: "lfbridge_kafka_produce_pending_records", Type: "gauge",
			Help:  "Engine events handed to the Kafka producer and not yet acknowledged or failed (checkpoints excluded).",
			Value: int64(b.Pending()),
		}}
	}))
	return mux
}

// serveMetrics serves /metrics on addr until ctx ends. If the listener
// fails, it logs and calls stop, so lfbridge exits instead of running
// unobserved.
func serveMetrics(ctx context.Context, stop func(), addr string, b *bridge.Bridge) {
	srv := &http.Server{Addr: addr, Handler: metricsHandler(b), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		slog.Info("metrics listening", "addr", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("metrics server", "err", err)
			stop()
		}
	}()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
}

func writeCheckpoint(client *kgo.Client, b *bridge.Bridge, cpTopic, topic string) {
	cp, ok := b.Checkpoint()
	if !ok {
		return
	}
	value, err := json.Marshal(cp)
	if err != nil {
		slog.Error("encode checkpoint", "err", err)
		return
	}
	client.Produce(context.Background(), &kgo.Record{Topic: cpTopic, Key: kafkalog.Key(topic), Value: value},
		func(_ *kgo.Record, err error) {
			if err != nil {
				slog.Warn("checkpoint write failed; retrying next interval", "err", err)
				return
			}
			b.CheckpointWritten(cp.Offset)
		})
}

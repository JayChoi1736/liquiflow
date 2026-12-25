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

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	b := &bridge.Bridge{}
	if *metricsAt != "" {
		serveMetrics(ctx, stop, *metricsAt, b)
	}
	go func() {
		stats := time.NewTicker(30 * time.Second)
		defer stats.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-stats.C:
				produced, failed := b.Stats()
				slog.Info("stats", "epoch", b.Epoch(), "produced", produced, "failed", failed)
			}
		}
	}()

	slog.Info("bridging", "engine", *connect, "brokers", *brokers, "topic", *topic)
	r := &bridge.Runner{
		Bridge:             b,
		Kafka:              []kgo.Opt{kgo.SeedBrokers(strings.Split(*brokers, ",")...)},
		Topic:              *topic,
		CheckpointTopic:    *cpTopic,
		Engine:             feed.Remote{Addr: *connect, TokenFile: *tokenFile},
		CheckpointInterval: *cpEvery,
	}
	if err := r.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		slog.Error("bridge", "err", err)
		os.Exit(1)
	}
	produced, failed := b.Stats()
	slog.Info("stopped", "produced", produced, "failed", failed)
}

func metricsHandler(b *bridge.Bridge) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", metrics.Handler(func() []metrics.Metric {
		recording := int64(0)
		if b.Recording() {
			recording = 1
		}
		return []metrics.Metric{{
			Name: "lfbridge_kafka_produce_pending_records", Type: "gauge",
			Help:  "Engine events handed to the Kafka producer and not yet acknowledged or failed (checkpoints excluded).",
			Value: int64(b.Pending()),
		}, {
			Name: "lfbridge_recording", Type: "gauge",
			Help:  "1 once Kafka has acknowledged the first event of the engine connection, 0 while the engine is gone or refused, after a failed write, or while Kafka does not answer.",
			Value: recording,
		}, {
			Name: "lfbridge_checkpoints_too_large_total", Type: "counter",
			Help:  "Checkpoints that Kafka did not store because they exceed max.message.bytes of their topic.",
			Value: int64(b.CheckpointsTooLarge()),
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

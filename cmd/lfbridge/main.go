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
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/bridge"
	"github.com/JayChoi1736/liquiflow/internal/feed"
)

func main() {
	var (
		connect  = flag.String("connect", "", "engine address (host:port or unix:/path)")
		brokers  = flag.String("brokers", "127.0.0.1:9092", "comma-separated Kafka seed brokers")
		topic    = flag.String("topic", "md.events", "Kafka topic for engine events")
		logLevel = flag.String("log-level", "info", "debug, info, warn or error")
	)
	flag.Parse()
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(*logLevel)); err != nil || *connect == "" {
		slog.Error("usage: lfbridge -connect ADDR [-brokers LIST] [-topic NAME]")
		os.Exit(2)
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: lvl})))

	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.DefaultProduceTopic(*topic),
		kgo.AllowAutoTopicCreation(),
		kgo.ProducerBatchCompression(kgo.ZstdCompression()),
	)
	if err != nil {
		slog.Error("kafka client", "err", err)
		os.Exit(1)
	}
	defer client.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	b := &bridge.Bridge{Producer: client}
	go func() {
		tick := time.NewTicker(30 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				produced, failed := b.Stats()
				slog.Info("stats", "epoch", b.Epoch(), "produced", produced, "failed", failed)
			}
		}
	}()

	slog.Info("bridging", "engine", *connect, "brokers", *brokers, "topic", *topic)
	r := &feed.Remote{Addr: *connect, OnConnect: b.NewEpoch}
	_ = r.Run(ctx, b.Emit)

	flushCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := client.Flush(flushCtx); err != nil {
		slog.Warn("flush on shutdown incomplete", "err", err)
	}
	produced, failed := b.Stats()
	slog.Info("stopped", "produced", produced, "failed", failed)
}

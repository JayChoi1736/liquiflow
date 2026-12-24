// Command liquiflow runs the liquibook-based matching engine and serves its
// market-data events over SSE and WebSocket.
//
// The engine's events can be consumed three ways:
//
//	liquiflow -connect 127.0.0.1:9100 -engine-token-file engine.token   # engine runs separately (--listen)
//	liquiflow -connect unix:/tmp/lf.sock
//	liquiflow -engine ./engine/build/liquiflow-engine -- --rate 500   # spawn it
//	liquiflow-engine ... | liquiflow -stdin
//	liquiflow -kafka kafka:9092                 # read the lfbridge event log
//
// Arguments after "--" are passed to a spawned engine.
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

	"github.com/JayChoi1736/liquiflow/internal/fanout"
	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/history"
	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
	"github.com/JayChoi1736/liquiflow/internal/server"
)

func main() {
	var (
		addr          = flag.String("addr", ":8080", "HTTP listen address")
		engine        = flag.String("engine", "./engine/build/liquiflow-engine", "path to the liquiflow-engine binary")
		connect       = flag.String("connect", "", "connect to an engine started with --listen (host:port or unix:/path) instead of spawning one")
		tokenFile     = flag.String("engine-token-file", "", "file with the token for a TCP -connect (the engine's --auth-token-file format; first token is used, re-read on every reconnect)")
		stdin         = flag.Bool("stdin", false, "read engine events from stdin instead of spawning the engine")
		kafka         = flag.String("kafka", "", "comma-separated Kafka brokers: read the lfbridge event log instead of an engine, and serve old replay cursors from it")
		kafkaTopic    = flag.String("kafka-topic", kafkalog.DefaultTopic, "event log topic")
		kafkaCPTopic  = flag.String("kafka-checkpoint-topic", kafkalog.DefaultCheckpointTopic, "checkpoint topic")
		queue         = flag.Int("queue", 8192, "per-subscriber queue length before it is dropped as slow")
		journalEvents = flag.Int("journal-events", hub.DefaultJournalEvents, "maximum retained live events for replay")
		journalMB     = flag.Int("journal-mb", hub.DefaultJournalBytes>>20, "maximum retained raw event MiB for replay")
		origins       = flag.String("ws-origins", "", "comma-separated extra WebSocket origin patterns (\"*\" for any)")
		logLevel      = flag.String("log-level", "info", "debug, info, warn or error")
		clickhouse    = flag.String("clickhouse", "", "ClickHouse HTTP URL for /v1/candles, /v1/trades and /v1/stats, e.g. http://clickhouse:8123 (password from $LIQUIFLOW_CLICKHOUSE_PASSWORD)")
		chUser        = flag.String("clickhouse-user", "default", "ClickHouse user")
	)
	flag.Parse()

	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(*logLevel)); err != nil {
		slog.Error("bad -log-level", "err", err)
		os.Exit(2)
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: lvl})))

	sources := 0
	for _, set := range []bool{*connect != "", *stdin, *kafka != ""} {
		if set {
			sources++
		}
	}
	if sources > 1 {
		slog.Error("-connect, -stdin and -kafka are mutually exclusive")
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *journalEvents < 0 || *journalMB < 0 || *journalMB > int(^uint(0)>>1)/(1<<20) {
		slog.Error("invalid journal limits")
		os.Exit(2)
	}
	h := hub.NewWithJournal(*queue, *journalEvents, *journalMB<<20)

	srv := &server.Server{Hub: h, Fanout: fanout.New(fanout.DefaultOptions())}
	if *clickhouse != "" {
		srv.History = &history.ClickHouse{
			URL:      strings.TrimRight(*clickhouse, "/"),
			User:     *chUser,
			Password: os.Getenv("LIQUIFLOW_CLICKHOUSE_PASSWORD"),
			Client:   &http.Client{Timeout: 10 * time.Second},
		}
	}
	if *origins != "" {
		srv.OriginPatterns = strings.Split(*origins, ",")
	}
	var kafkaOpts []kgo.Opt
	var src *kafkalog.Source
	if *kafka != "" {
		kafkaOpts = []kgo.Opt{kgo.SeedBrokers(strings.Split(*kafka, ",")...)}
		srv.Archive = server.KafkaArchive{Archive: &kafkalog.Archive{Opts: kafkaOpts, Topic: *kafkaTopic}}
		srv.WaitReady = true // state arrives as a restored checkpoint
		src = &kafkalog.Source{
			Opts: kafkaOpts, Topic: *kafkaTopic, CheckpointTopic: *kafkaCPTopic,
			OnRestore: h.Restore, OnDisconnect: h.Reset,
		}
		srv.KafkaLag = src.Lag
	}
	httpSrv := &http.Server{
		Addr:              *addr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	feedDone := make(chan error, 1)
	go func() {
		if src != nil {
			feedDone <- src.Run(ctx, h.Publish)
			return
		}
		if *connect != "" {
			r := &feed.Remote{Addr: *connect, TokenFile: *tokenFile, OnConnect: h.Reset, OnDisconnect: h.Reset}
			feedDone <- r.Run(ctx, h.Publish)
			return
		}
		if *stdin {
			err := feed.Read(ctx, os.Stdin, h.Publish)
			if err == nil {
				slog.Info("stdin closed; feed ended (still serving cached state)")
			}
			feedDone <- err
			return
		}
		p := &feed.Process{Path: *engine, Args: flag.Args(), OnStart: h.Reset, OnDisconnect: h.Reset}
		feedDone <- p.Run(ctx, h.Publish)
	}()

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutdownCtx)
	}()

	slog.Info("listening", "addr", *addr)
	if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("http server", "err", err)
		os.Exit(1)
	}
	if err := <-feedDone; err != nil && !errors.Is(err, context.Canceled) {
		slog.Error("feed", "err", err)
	}
}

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

	"github.com/JayChoi1736/liquiflow/internal/budget"
	"github.com/JayChoi1736/liquiflow/internal/delaywire"
	"github.com/JayChoi1736/liquiflow/internal/fanout"
	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/history"
	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/server"
	"github.com/JayChoi1736/liquiflow/internal/spot"
	"github.com/JayChoi1736/liquiflow/internal/stats"
)

func main() {
	var (
		addr          = flag.String("addr", ":8080", "HTTP listen address")
		sbeAddr       = flag.String("sbe-addr", "", "listen address of the SBE streams of the spot API, e.g. :8090; needs -source (empty turns them off)")
		engine        = flag.String("engine", "./engine/build/liquiflow-engine", "path to the liquiflow-engine binary")
		connect       = flag.String("connect", "", "connect to an engine started with --listen (host:port or unix:/path) instead of spawning one")
		tokenFile     = flag.String("engine-token-file", "", "file with the token for a TCP -connect (the engine's --auth-token-file format; first token is used, re-read on every reconnect)")
		stdin         = flag.Bool("stdin", false, "read engine events from stdin instead of spawning the engine")
		kafka         = flag.String("kafka", "", "comma-separated Kafka brokers: read the lfbridge event log instead of an engine, and serve old replay cursors from it")
		kafkaTopic    = flag.String("kafka-topic", kafkalog.DefaultTopic, "event log topic")
		kafkaCPTopic  = flag.String("kafka-checkpoint-topic", kafkalog.DefaultCheckpointTopic, "checkpoint topic")
		delay         = flag.Duration("delay", 0, "offer a second /v1 feed at this delay, e.g. 15m; requires -kafka")
		queue         = flag.Int("queue", 8192, "per-subscriber queue length before it is dropped as slow")
		journalEvents = flag.Int("journal-events", hub.DefaultJournalEvents, "maximum retained live events for replay")
		journalMB     = flag.Int("journal-mb", hub.DefaultJournalBytes>>20, "maximum retained raw event MiB for replay")
		origins       = flag.String("ws-origins", "", "comma-separated extra WebSocket origin patterns (\"*\" for any)")
		logLevel      = flag.String("log-level", "info", "debug, info, warn or error")
		clickhouse    = flag.String("clickhouse", "", "ClickHouse HTTP URL for /v1/candles, /v1/trades, /v1/stats and /v1/bbo, and with -kafka for the older trades of the spot API, e.g. http://clickhouse:8123 (password from $LIQUIFLOW_CLICKHOUSE_PASSWORD)")
		chUser        = flag.String("clickhouse-user", "default", "ClickHouse user")
		source        = flag.String("source", "", "serve the spot API for this source only: the one that liquiflow-engine --id-file-create has printed, or \"any\" for local trials (empty turns the spot API off)")
		maxDataAge    = flag.Duration("max-data-age", 5*time.Second, "answer the spot API with 503 when its data is older than this; 0 for no limit")
		restWeight    = flag.Int("rest-weight-limit", spot.DefaultWeightLimit, "request weight that a client IP may use per minute in the REST and WebSocket API of the spot API together; 0 for no limit")
		proxies       = flag.String("trusted-proxies", "", "comma-separated networks of the load balancers whose X-Forwarded-For header is believed, e.g. 10.0.0.0/8")
		limits        wsConfig
	)
	limits.flags(flag.CommandLine)
	flag.Parse()
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "delay" && (*delay <= 0 || *kafka == "") {
			slog.Error("-delay requires a positive duration and -kafka")
			os.Exit(2)
		}
	})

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
	if err := checkSource(*source, *kafka != "", *stdin); err != nil {
		slog.Error("bad -source", "err", err)
		os.Exit(2)
	}
	if *sbeAddr != "" && *source == "" {
		slog.Error("-sbe-addr needs -source")
		os.Exit(2)
	}
	if *maxDataAge < 0 {
		slog.Error("-max-data-age must not be negative")
		os.Exit(2)
	}
	if err := limits.check(); err != nil {
		slog.Error("bad limits", "err", err)
		os.Exit(2)
	}
	if *restWeight < 0 {
		slog.Error("-rest-weight-limit must not be negative")
		os.Exit(2)
	}
	trusted, err := parseNetworks(*proxies)
	if err != nil {
		slog.Error("bad -trusted-proxies", "err", err)
		os.Exit(2)
	}
	limits.TrustedProxies = trusted

	// ctx ends the feed. After a signal, the streams still get data until
	// their connections are closed.
	ctx, end := context.WithCancel(context.Background())
	defer end()
	stopping, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *journalEvents < 0 || *journalMB < 0 || *journalMB > int(^uint(0)>>1)/(1<<20) {
		slog.Error("invalid journal limits")
		os.Exit(2)
	}
	h := hub.NewWithJournal(*queue, *journalEvents, *journalMB<<20)

	srv := &server.Server{Hub: h, Fanout: fanout.New(limits.Options)}
	var past stats.History
	if *clickhouse != "" {
		ch := &history.ClickHouse{
			URL:      strings.TrimRight(*clickhouse, "/"),
			User:     *chUser,
			Password: os.Getenv("LIQUIFLOW_CLICKHOUSE_PASSWORD"),
			Client:   &http.Client{Timeout: 10 * time.Second},
		}
		srv.History, past = ch, history.Spot{ClickHouse: ch}
	}
	if *origins != "" {
		srv.OriginPatterns = strings.Split(*origins, ",")
	}
	var kafkaOpts []kgo.Opt
	var src *kafkalog.Source
	var delayedDone chan struct{}
	if *kafka != "" {
		kafkaOpts = []kgo.Opt{kgo.SeedBrokers(strings.Split(*kafka, ",")...)}
		srv.Archive = server.KafkaArchive{Archive: &kafkalog.Archive{Opts: kafkaOpts, Topic: *kafkaTopic}}
		srv.WaitReady = true // state arrives as a restored checkpoint
		src = &kafkalog.Source{
			Opts: kafkaOpts, Topic: *kafkaTopic, CheckpointTopic: *kafkaCPTopic,
			OnRestore: h.Restore, OnDisconnect: h.Reset,
		}
		srv.KafkaLag = src.Lag
		if *delay > 0 {
			delayedDone = make(chan struct{})
			srv.Delayed = startDelayedFeed(ctx, kafkaOpts, *kafkaTopic, *kafkaCPTopic, *delay,
				hub.NewWithJournal(*queue, *journalEvents, *journalMB<<20), delayedDone)
		}
	}
	// The state of the spot API follows the same events as the hub. With
	// -kafka it reads the log itself, because it applies nothing before Kafka
	// has proven it.
	publish, disconnected := h.Publish, h.Reset
	if *source != "" {
		budget.LimitGo()
		srv.Streams = &spot.Streams{Registry: srv.Fanout, MaxMessages: limits.maxMessages}
		values, state := stats.New(srv.Streams, market.Config{Source: *source, Kafka: src != nil, MaxAge: *maxDataAge}, past)
		srv.Streams.State, srv.Streams.Stats = state, values
		srv.Market, srv.Stats = state, values
		srv.Spot = spot.New(state, values, spot.Options{WeightLimit: *restWeight, TrustedProxies: trusted, Memory: limits.RequestMemory, Registry: srv.Fanout})
		go state.Watch(ctx)
		go values.Run(ctx)
		if src != nil {
			events := market.NewLog(state, kafkaOpts, *kafkaTopic, *kafkaCPTopic)
			go func() {
				if err := events.Run(ctx); ctx.Err() == nil {
					slog.Error("the spot API is off until this gateway is restarted", "err", err)
				}
			}()
		} else {
			publish = func(ev feed.Event) { h.Publish(ev); state.Apply(ev) }
			disconnected = func() { state.Disconnected(); h.Reset() }
		}
	}
	newServer := func(addr string, h http.Handler) *http.Server {
		return &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: 5 * time.Second}
	}
	httpSrv := newServer(*addr, srv.Handler())
	var sbeSrv *http.Server
	if *sbeAddr != "" {
		sbeSrv = newServer(*sbeAddr, srv.Streams.SBEHandler())
	}

	feedDone := make(chan error, 1)
	go func() {
		if src != nil {
			feedDone <- src.Run(ctx, h.Publish)
			return
		}
		if *connect != "" {
			r := &feed.Remote{Addr: *connect, TokenFile: *tokenFile, OnConnect: h.Reset, OnDisconnect: disconnected}
			feedDone <- r.Run(ctx, publish)
			return
		}
		if *stdin {
			err := feed.Read(ctx, os.Stdin, publish)
			if err == nil {
				slog.Info("stdin closed; feed ended (still serving cached state)")
			}
			feedDone <- err
			return
		}
		p := &feed.Process{Path: *engine, Args: flag.Args(), OnStart: h.Reset, OnDisconnect: disconnected}
		feedDone <- p.Run(ctx, publish)
	}()

	listen := func(s *http.Server) {
		slog.Info("listening", "addr", s.Addr)
		if err := s.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("http server", "err", err)
			os.Exit(1)
		}
	}
	if sbeSrv != nil {
		go listen(sbeSrv)
	}
	go listen(httpSrv)

	<-stopping.Done()
	stop() // another signal ends the program at once
	srv.StopAcceptingStreams()
	if srv.Streams != nil {
		delay := drainDelay
		if limits.drain == 0 {
			delay = 0
		}
		slog.Info("shutting down; another signal ends the gateway at once", "wait", delay, "drain", limits.drain)
		srv.Streams.Drain(ctx, delay, limits.drain)
	}
	const (
		shutdownTimeout = 5 * time.Second
		streamGrace     = 4 * time.Second
	)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	streamCutoff, cancelCutoff := context.WithTimeout(shutdownCtx, streamGrace)
	defer cancelCutoff()
	streamsDone := srv.CloseStreams(streamCutoff)
	end()
	if sbeSrv != nil {
		_ = sbeSrv.Shutdown(shutdownCtx)
	}
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		_ = httpSrv.Close()
	}
	select {
	case <-streamsDone:
	case <-shutdownCtx.Done():
	}
	feedDeadline := shutdownCtx.Done()
	if *stdin {
		feedDeadline = ctx.Done() // an open stdin may be blocked in Read
	}
	select {
	case err := <-feedDone:
		if err != nil && !errors.Is(err, context.Canceled) {
			slog.Error("feed", "err", err)
		}
	case <-feedDeadline:
	}
	if delayedDone != nil {
		select {
		case <-delayedDone:
		case <-shutdownCtx.Done():
		}
	}
}

func startDelayedFeed(ctx context.Context, opts []kgo.Opt, topic, checkpoints string, delay time.Duration, h *hub.Hub, done chan<- struct{}) *server.DelayedFeed {
	src := &kafkalog.DelayedSource{
		Opts: opts, Topic: topic, CheckpointTopic: checkpoints, Delay: delay,
		OnRestore: func(epoch string, seq uint64, events []feed.Event) {
			for i := range events {
				events[i] = delaywire.Event(delay, events[i])
			}
			h.Restore(delaywire.Epoch(delay, epoch), seq, events)
		},
		OnDisconnect: h.Reset,
	}
	go func() {
		defer close(done)
		if err := src.Run(ctx, func(ev feed.Event) { h.Publish(delaywire.Event(delay, ev)) }); ctx.Err() == nil {
			h.Reset()
			slog.Error("delayed feed stopped", "err", err)
		}
	}()
	return &server.DelayedFeed{Duration: delay, Hub: h, Lag: src.Lag}
}

package bridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
)

// Runner copies the events of an engine into Kafka. It follows "Rules for the
// bridge" in docs/spot-api-architecture.md: IDs and times in the log only
// rise, and the log names its source only while the bridge knows every record
// since the source began.
//
// The work is cut into sessions. A session has one connection to Kafka for
// writing and one for questions. It begins with a check of the broker and a
// new state from the log, and ends when a write fails, a connection is lost
// or the log loses its source.
type Runner struct {
	Bridge                 *Bridge
	Kafka                  []kgo.Opt // at least kgo.SeedBrokers
	Topic, CheckpointTopic string
	Engine                 feed.Remote // Run sets its hooks
	CheckpointInterval     time.Duration

	// Tests make these shorter, or change the answers of Kafka.
	settle, askEvery, retryRefused, idle time.Duration
	ask                                  func(kmsg.Requestor) kmsg.Requestor

	check   *kafkalog.Check
	lost    string // why the log must lose its source, until that is stored
	setBack string // run that was set back; refused until it restarts
}

const (
	maxSilence      = 10 // questions without an answer until a new session begins
	shutdownTimeout = 10 * time.Second
	// Kafka closes idle connections after 10 minutes. The bridge does it
	// first, so that it does not find out when it needs one.
	idleTimeout      = 5 * time.Minute
	storeLossTimeout = 5 * time.Second
	// Kafka's own limit for the topic decides about larger checkpoints.
	maxCheckpointBytes = 64 << 20
)

// Run blocks until ctx is cancelled. It then writes the disconnect marker and
// a last checkpoint.
func (r *Runner) Run(ctx context.Context) error {
	for _, d := range []*time.Duration{&r.settle, &r.askEvery, &r.retryRefused} {
		if *d == 0 {
			*d = time.Second
		}
	}
	if r.idle == 0 {
		r.idle = idleTimeout
	}
	if r.ask == nil {
		r.ask = func(k kmsg.Requestor) kmsg.Requestor { return k }
	}
	r.check = &kafkalog.Check{Topic: r.Topic, CheckpointTopic: r.CheckpointTopic}
	for backoff := 250 * time.Millisecond; ; backoff = min(backoff*2, 5*time.Second) {
		started := time.Now()
		err := r.session(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if time.Since(started) > 10*time.Second {
			backoff = 250 * time.Millisecond
		}
		slog.Warn("kafka session ended; starting again", "err", err, "in", backoff)
		sleep(ctx, backoff)
	}
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

var errConnection = errors.New("connection to Kafka lost")

// session is one period in which the bridge knows what the log contains.
type session struct {
	*Runner
	ctx    context.Context // ends with the session or with Run
	end    context.CancelCauseFunc
	client *kgo.Client
	close  func() // the client, once
	broken atomic.Bool

	checkpoints *kgo.Client
	resumed     atomic.Bool // the state of the bridge is that of the log

	mu     sync.Mutex
	proven chan struct{} // closed while Kafka gives complete answers
}

// fail ends the session. Records that Kafka has not acknowledged fail.
func (s *session) fail(err error) {
	if s.broken.Swap(true) {
		return
	}
	s.end(err)
	go s.close() // also ends a wait for room in the client's buffer
}

// loseSource ends the session and then the source of the log.
func (s *session) loseSource(why error) {
	s.mu.Lock()
	s.lost = why.Error()
	s.mu.Unlock()
	s.fail(why)
}

// OnBrokerDisconnect is a hook of kgo. After a new connection the log must be
// read again before anything is written, so the first lost connection ends the
// session. Seed brokers have negative IDs and are only used at the start.
func (s *session) OnBrokerDisconnect(b kgo.BrokerMetadata, _ net.Conn) {
	if b.NodeID >= 0 {
		s.fail(errConnection)
	}
}

func (s *session) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	if s.broken.Load() {
		return nil, errConnection
	}
	d := net.Dialer{Timeout: 10 * time.Second}
	return d.DialContext(ctx, network, addr)
}

func (r *Runner) session(parent context.Context) error {
	s := &session{Runner: r, proven: make(chan struct{})}
	s.ctx, s.end = context.WithCancelCause(parent)
	defer s.end(nil)
	if err := s.openCheckpoints(); err != nil {
		return err
	}
	defer func() { s.checkpoints.Close() }()
	var err error
	s.client, err = kgo.NewClient(append(slices.Clone(r.Kafka),
		kgo.DefaultProduceTopic(r.Topic),
		kgo.ProducerBatchCompression(kgo.ZstdCompression()),
		kgo.ConnIdleTimeout(r.idle),
		kgo.WithHooks(s),
		kgo.Dialer(s.dial),
	)...)
	if err != nil {
		return err
	}
	s.close = sync.OnceFunc(s.client.Close)
	var tasks sync.WaitGroup
	defer func() {
		s.fail(errors.New("session ended"))
		s.close()
		tasks.Wait()
		// Every record is acknowledged or failed before the log is read again.
		for r.Bridge.Pending() > 0 {
			time.Sleep(time.Millisecond)
		}
		r.Bridge.recording.Store(false)
		r.Bridge.proven.Store(false)
		s.endSource()
	}()
	defer context.AfterFunc(parent, func() {
		time.AfterFunc(shutdownTimeout, func() { s.fail(parent.Err()) })
	})()

	b := r.Bridge
	b.Producer = s.client
	b.OnFailure(func() { s.fail(errors.New("a record is not in the log")) })
	s.check.Use(s.ask(s.client))
	if _, _, _, err := s.check.Bounds(s.ctx); errors.Is(err, kafkalog.ErrNoAnswer) {
		return err
	}
	// From here on, the connection for questions stays in use. While it lasts,
	// Kafka has not restarted, so the connection for writing may open later.
	tasks.Go(s.watch)
	if err := s.start(); err != nil {
		return err
	}
	tasks.Go(s.writeCheckpoints)
	for s.ctx.Err() == nil {
		if err := s.record(); err != nil {
			slog.Error("engine refused; nothing of it is recorded", "err", err, "retry_in", r.retryRefused)
			sleep(s.ctx, r.retryRefused)
		}
	}
	tasks.Wait()
	if !s.broken.Load() { // Run was cancelled
		ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := s.client.Flush(ctx); err != nil {
			slog.Warn("flush on shutdown incomplete", "err", err)
		} else if cp, ok := b.Checkpoint(); ok && b.recorded() {
			if err := s.store(ctx, cp); err != nil {
				slog.Warn("no checkpoint on shutdown", "err", err)
			}
		}
	}
	return context.Cause(s.ctx)
}

// openCheckpoints creates missing topics and connects a new client for the
// checkpoints. A client never writes to a topic again that was created anew.
func (s *session) openCheckpoints() error {
	cl, err := kgo.NewClient(append(slices.Clone(s.Kafka),
		kgo.DefaultProduceTopic(s.CheckpointTopic),
		kgo.ProducerBatchCompression(kgo.ZstdCompression()),
		kgo.ProducerBatchMaxBytes(maxCheckpointBytes),
	)...)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(s.ctx, 30*time.Second)
	defer cancel()
	if err := kafkalog.EnsureTopics(ctx, cl, s.Topic, s.CheckpointTopic); err != nil {
		cl.Close()
		return err
	}
	if s.checkpoints != nil {
		s.checkpoints.Close()
	}
	s.checkpoints = cl
	return nil
}

// start rebuilds the state from the log.
func (s *session) start() error {
	// Kafka may still store the last request of an earlier bridge or session.
	sleep(s.ctx, s.settle)
	b := s.Bridge
	acked, _ := b.ackedEnd()
	state, lost, stale, err := kafkalog.Rebuild(s.ctx, s.Kafka, s.check, acked)
	if err != nil {
		return err
	}
	if s.lost == "" { // else the last session could not store a loss
		s.lost = lost
	}
	if s.lost != "" || stale {
		state.LoseSource()
		cp := state.Checkpoint()
		if s.lost != "" {
			err = s.storeLoss(s.ctx, cp)
		} else {
			slog.Warn("the latest checkpoint is not from this log; replacing it", "offset", cp.Offset)
			err = s.store(s.ctx, cp)
		}
		if err != nil {
			return err
		}
	}
	b.resume(state)
	s.resumed.Store(true)
	source, place := state.Source()
	slog.Info("event log read", "offset", state.Offset(), "marks", state.Marks(), "source", source, "place", place)
	return nil
}

// endSource stores a loss that this session has noticed, before a crash or a
// stop of the bridge can make it forget. If Kafka does not answer, the next
// session does it.
func (s *session) endSource() {
	if !s.resumed.Load() {
		return
	}
	if _, missing := s.Bridge.ackedEnd(); s.lost == "" {
		s.lost = missing
	}
	if s.Bridge.logSource() == "" {
		s.lost = ""
	}
	if s.lost == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), storeLossTimeout)
	defer cancel()
	if err := s.storeLoss(ctx, s.Bridge.withoutSource()); err != nil {
		slog.Warn("trying again after the log has been read", "err", err)
	}
}

func (s *session) storeLoss(ctx context.Context, cp kafkalog.Checkpoint) error {
	if err := s.store(ctx, cp); err != nil {
		return fmt.Errorf("store that the log has no source (%s): %w", s.lost, err)
	}
	slog.Error("the log loses its source: the bridge cannot prove that it knows every record; the spot API needs a new deployment", "why", s.lost)
	s.lost = ""
	return nil
}

// watch asks Kafka for the end of the log once per second.
func (s *session) watch() {
	silent := 0
	for {
		_, _, _, err := s.check.Bounds(s.ctx)
		switch noAnswer := errors.Is(err, kafkalog.ErrNoAnswer); {
		case err != nil && !noAnswer && s.resumed.Load() && s.Bridge.logSource() != "":
			s.loseSource(err)
			return
		case s.ctx.Err() != nil:
			return
		case noAnswer:
			if silent++; silent == 1 {
				slog.Warn("no complete answer from Kafka; recording waits", "err", err)
			}
			s.setProven(false)
			if silent == maxSilence {
				s.fail(err)
				return
			}
		default:
			silent = 0
			s.setProven(true)
		}
		sleep(s.ctx, s.askEvery)
	}
}

func (s *session) setProven(proven bool) {
	s.Bridge.proven.Store(proven)
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-s.proven:
		if !proven {
			s.proven = make(chan struct{})
		}
	default:
		if proven {
			close(s.proven)
		}
	}
}

// waitProven waits until the last answer of Kafka was a complete one. It
// returns false if ctx ends first.
func (s *session) waitProven(ctx context.Context) bool {
	s.mu.Lock()
	proven := s.proven
	s.mu.Unlock()
	select {
	case <-proven:
		return true
	default:
	}
	select {
	case <-proven:
		return true
	case <-ctx.Done():
		return false
	}
}

// record connects to the engine and records its events, over reconnects,
// until the session ends or the engine is refused (the returned error).
func (s *session) record() error {
	b := s.Bridge
	ctx, stop := context.WithCancelCause(s.ctx)
	defer stop(nil)
	engine := s.Engine
	engine.OnConnect = func() { b.NewEpoch(b.logEpoch()) }
	engine.OnDisconnect = func() {
		if b.recording.Swap(false) && s.waitProven(s.ctx) && !s.broken.Load() {
			b.Disconnect()
		}
	}
	_ = engine.Run(ctx, func(ev feed.Event) {
		if !s.waitProven(ctx) || ctx.Err() != nil {
			return
		}
		var err error
		switch {
		case ev.Type == feed.TypeHello:
			b.recording.Store(false)
			err = s.begin(ctx, ev)
			b.recording.Store(err == nil)
		case !b.recording.Load():
			err = refusedError{errors.New("the engine does not begin with a hello")}
		case max(ev.UpdateID, ev.TradeID, ev.AggID) > feed.MaxID:
			b.recording.Store(false)
			err = refusedError{fmt.Errorf("%s event with an ID above %d", ev.Type, int64(feed.MaxID))}
		default:
			b.Emit(ev)
		}
		if err != nil {
			if !errors.As(err, new(refusedError)) && s.ctx.Err() == nil {
				s.fail(err)
			}
			stop(err)
		}
	})
	if err := context.Cause(ctx); errors.As(err, new(refusedError)) {
		return err
	}
	return nil
}

// begin checks the hello of a new engine connection and records it.
func (s *session) begin(ctx context.Context, ev feed.Event) error {
	b := s.Bridge
	for b.Pending() > 0 { // the state must include the connection before
		if sleep(ctx, time.Millisecond); ctx.Err() != nil {
			return context.Cause(ctx)
		}
	}
	_, _, _, err := s.check.Bounds(ctx)
	for errors.Is(err, kafkalog.ErrNoAnswer) {
		if sleep(ctx, 10*time.Millisecond); ctx.Err() != nil {
			return context.Cause(ctx)
		}
		_, _, _, err = s.check.Bounds(ctx)
	}
	source := b.logSource()
	if err != nil && source != "" {
		s.loseSource(err)
		return err
	}
	provable := err == nil
	if now := s.check.Place().Topic; now != b.logTopic() {
		return fmt.Errorf("the log must be read again: the state is from topic %s, but the log is now topic %s", b.logTopic(), now)
	}

	h, err := feed.ParseHello(ev.Raw)
	if err != nil {
		return refusedError{err}
	}
	if h.Run != "" && h.Run == s.setBack {
		return refusedError{kafkalog.ErrSetBack}
	}
	if err := b.check(h); err != nil {
		return s.refuse(h, err)
	}
	if source == "" && h.Unused && provable && strings.HasPrefix(h.Source, "k") {
		source = h.Source // nobody has received an ID of it, so nothing is missing
	}
	err = b.begin(ev, source, s.check.Place(), func(state *kafkalog.State, end int64) error {
		bad, err := kafkalog.ReadTo(ctx, s.Kafka, s.Topic, state, end)
		if err == nil && bad != "" {
			err = errors.New(bad)
		}
		return err
	})
	if err != nil {
		return s.refuse(h, err)
	}
	slog.Info("recording the engine", "epoch", b.Epoch(), "run", h.Run, "id_base", h.IDBase, "last_id", h.LastID, "source", source)
	if source == "" {
		slog.Warn("the log has no source; only /v1 can use it", "engine_source", h.Source, "unused", h.Unused, "kafka_check_passed", provable)
	}
	return nil
}

// refuse remembers a run that was set back.
func (s *session) refuse(h feed.Hello, err error) error {
	if errors.Is(err, kafkalog.ErrSetBack) {
		s.setBack = h.Run
	}
	return err
}

// writeCheckpoints stores the state in intervals once a hello of this session
// is in the log. Before that, the state may contain records that Kafka has
// not on its disk.
func (s *session) writeCheckpoints() {
	for {
		sleep(s.ctx, s.CheckpointInterval)
		if s.ctx.Err() != nil {
			return
		}
		cp, ok := s.Bridge.Checkpoint()
		if !ok || !s.Bridge.recorded() {
			continue
		}
		err := s.store(s.ctx, cp)
		if err == nil || s.ctx.Err() != nil {
			continue
		}
		slog.Warn("checkpoint write failed; retrying next interval", "err", err)
		if !errors.Is(err, kerr.MessageTooLarge) {
			if err := s.openCheckpoints(); err != nil {
				slog.Warn("no new connection for checkpoints", "err", err)
			}
		}
	}
}

// store writes a checkpoint and waits until Kafka has it or ctx ends. In the
// second case Kafka may still get it, before any later checkpoint.
func (s *session) store(ctx context.Context, cp kafkalog.Checkpoint) error {
	value, err := json.Marshal(cp)
	if err != nil {
		return err
	}
	stored := make(chan error, 1)
	s.checkpoints.Produce(context.Background(), &kgo.Record{Key: kafkalog.Key(s.Topic), Value: value},
		func(_ *kgo.Record, err error) { stored <- err })
	select {
	case err = <-stored:
	case <-ctx.Done():
		return context.Cause(ctx)
	}
	if errors.Is(err, kerr.MessageTooLarge) {
		s.Bridge.tooLarge.Add(1)
		slog.Error("checkpoint is larger than Kafka accepts; raise max.message.bytes of its topic before Kafka deletes the records after the last checkpoint",
			"topic", s.CheckpointTopic, "bytes", len(value))
	}
	if err == nil {
		s.Bridge.CheckpointWritten(cp.Offset)
	}
	return err
}

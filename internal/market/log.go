package market

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
)

const (
	askEvery = time.Second           // questions about the end of the log, without a request
	askAgain = 50 * time.Millisecond // while the end is not proven
	askGap   = 5 * time.Millisecond  // between any two questions
	// checkpointTimeout is for one try to read the topic of the checkpoints,
	// which can have those of several days before Kafka compacts it.
	checkpointTimeout = 2 * time.Minute
	// maxHeld is how many records wait in memory for the check of a new
	// connection. A gateway that is further behind starts again, from a
	// checkpoint that is not further from the end.
	maxHeld = 100_000
)

var (
	errNotProven  = errors.New("the end of the log is not proven yet")
	errOldRecord  = errors.New("the newest record is older than the last restart of Kafka")
	errNoRecord   = errors.New("no record proves the end of the log")
	errLost       = errors.New("Kafka has lost records that this gateway has read")
	errConnection = errors.New("connection to Kafka lost")
	errBehind     = errors.New("this gateway has missed records")
	errCheckpoint = errors.New("no checkpoint fits the log")
)

// Log reads the event log for a State and proves that the State has read it to
// its end: "One Kafka broker" and the gateway rules 4, 6 and 7 in
// docs/spot-api-architecture.md. It does not share a connection with the
// reader of /v1, which goes on when nothing is proven.
//
// The work is cut into sessions. A session is the life of one client of Kafka
// and ends with the first connection that is lost. While its connections
// last, Kafka is the process that the check at its beginning has seen.
type Log struct {
	state *State
	opts  []kgo.Opt
	check kafkalog.Check

	// Tests change the answers, wait longer and hold fewer records.
	ask      func(kmsg.Requestor) kmsg.Requestor
	patience time.Duration // of a request
	maxHeld  int64

	mu       sync.Mutex
	requests []chan error // wait for a question that has not been sent yet
	wake     chan struct{}

	// Only for Run.
	passed bool        // the check has passed since the start from a checkpoint
	next   int64       // offset of the next record to apply
	last   *kgo.Record // the one before it, nil if it is not known
	end    int64       // the highest end that has passed the check
	maxID  int64       // the highest ID that the state had then
	before question    // the newest question that has passed it
}

// question asks Kafka for the end of the log.
type question struct {
	next     int64 // Log.next when it was sent
	sent     time.Time
	opened   int64 // connections until then
	requests []chan error

	end   int64
	epoch int32
	err   error
}

// NewLog returns a reader of the log for s. Run starts it.
func NewLog(s *State, opts []kgo.Opt, topic, checkpoints string) *Log {
	l := &Log{
		state: s, opts: opts, check: kafkalog.Check{Topic: topic, CheckpointTopic: checkpoints},
		ask: func(k kmsg.Requestor) kmsg.Requestor { return k }, patience: time.Second,
		maxHeld: maxHeld, wake: make(chan struct{}, 1),
	}
	s.log = l
	s.prove(errNotProven, time.Time{})
	return l
}

// Run reads the log until ctx ends, or until Kafka shows that this gateway can
// prove nothing any more before a restart.
func (l *Log) Run(ctx context.Context) error {
	reported := ""
	for {
		err := l.session(ctx)
		pause := askGap
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case errors.Is(err, kafkalog.ErrPlace), errors.Is(err, errLost):
			l.state.fail(err)
			l.answer(l.take(), err)
			return err
		case errors.Is(err, errConnection), errors.Is(err, errBehind):
			slog.Info("reading the event log again for the spot API", "why", err, "offset", l.next)
		default:
			l.refuse(err)
			pause = askAgain
			if errors.Is(err, errCheckpoint) {
				pause = askEvery // only the bridge can help, with another one
			}
			if why := err.Error(); why != reported {
				slog.Warn("the spot API waits for the event log", "err", err)
				reported = why
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pause):
		}
	}
}

// sync waits until a question that is sent after this call has been answered
// and every record below its answer is applied.
func (l *Log) sync(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, l.patience)
	defer cancel()
	done := make(chan error, 1)
	l.mu.Lock()
	l.requests = append(l.requests, done)
	l.mu.Unlock()
	select {
	case l.wake <- struct{}{}:
	default:
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return fmt.Errorf("the newest records have not arrived: %w", ctx.Err())
	}
}

func (l *Log) take() []chan error {
	l.mu.Lock()
	defer l.mu.Unlock()
	r := l.requests
	l.requests = nil
	return r
}

func (l *Log) waiting() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.requests) > 0
}

// again makes requests wait for the next question.
func (l *Log) again(requests []chan error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.requests = append(l.requests, requests...)
}

func (l *Log) answer(requests []chan error, err error) {
	for _, r := range requests {
		r <- err
	}
}

// refuse says that the end of the log is not proven until the next complete
// answer. Nobody waits for that one.
func (l *Log) refuse(err error) {
	l.state.prove(err, time.Time{})
	l.answer(l.take(), err)
}

// connections counts the connections of a session.
type connections struct {
	opened  atomic.Int64
	lost    atomic.Bool
	changed chan struct{}
}

// OnBrokerConnect is a hook of kgo. It runs before the connection is used, so
// whatever arrives over it arrives after the count.
func (c *connections) OnBrokerConnect(_ kgo.BrokerMetadata, _ time.Duration, _ net.Conn, err error) {
	if err == nil {
		c.opened.Add(1)
		c.notify()
	}
}

// OnBrokerDisconnect is a hook of kgo.
func (c *connections) OnBrokerDisconnect(kgo.BrokerMetadata, net.Conn) {
	c.lost.Store(true)
	c.notify()
}

func (c *connections) notify() {
	select {
	case c.changed <- struct{}{}:
	default:
	}
}

// session is one client of Kafka and what it has read.
type session struct {
	*Log
	conns *connections

	read   int64         // offset of the next record to read
	epochs []epochStart  // leader epochs of the records read
	held   []*kgo.Record // read, but not applied before the check has passed
	open   bool          // the check has passed on these connections
	opened int64         // how many they were

	sent    time.Time  // of the newest question
	asking  bool       // it has not been answered
	proven  bool       // the newest answer has passed the check
	pending []question // answered; the records below the end have not been read
}

type epochStart struct {
	offset int64
	epoch  int32
}

func (l *Log) session(parent context.Context) error {
	ctx, cancel := context.WithCancel(parent)
	conns := &connections{changed: make(chan struct{}, 1)}
	cl, err := kgo.NewClient(append(slices.Clone(l.opts), kgo.WithHooks(conns), kgo.ConsumeResetOffset(kgo.NoResetOffset()),
		kgo.DisableClientMetrics(), // Close would first try to send them over a lost connection
	)...)
	if err != nil {
		cancel()
		return err
	}
	var tasks sync.WaitGroup
	defer func() {
		cancel()
		tasks.Wait()
		cl.Close()
	}()
	l.check.Use(l.ask(cl))
	from, err := l.begin(ctx)
	if err != nil {
		return err
	}
	s := &session{Log: l, conns: conns, read: from}
	if l.last != nil {
		s.epochs = []epochStart{{l.last.Offset, l.last.LeaderEpoch}}
	}
	cl.AddConsumePartitions(map[string]map[int32]kgo.Offset{l.check.Topic: {kafkalog.Partition: kgo.NewOffset().At(from)}})

	fetched := make(chan kgo.Fetches)
	tasks.Go(func() {
		for ctx.Err() == nil {
			f := cl.PollFetches(ctx)
			select {
			case fetched <- f:
			case <-ctx.Done():
			}
		}
	})
	questions, answers := make(chan question, 1), make(chan question, 1)
	tasks.Go(func() {
		for {
			select {
			case <-ctx.Done():
				return
			case q := <-questions:
				_, q.end, q.epoch, q.err = l.check.Bounds(ctx)
				answers <- q
			}
		}
	})
	defer func() { // a request whose question has no result waits for the next one
		cancel()
		tasks.Wait()
		for _, q := range s.pending {
			l.again(q.requests)
		}
		for _, c := range []chan question{questions, answers} {
			select {
			case q := <-c:
				l.again(q.requests)
			default:
			}
		}
	}()

	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		if wait := time.Until(s.due()); !s.asking && wait <= 0 {
			s.asking, s.sent = true, time.Now()
			questions <- question{next: l.next, sent: s.sent, opened: conns.opened.Load(), requests: l.take()}
		} else if !s.asking {
			timer.Reset(wait)
		}
		var f kgo.Fetches
		var q *question
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		case <-l.wake:
		case <-conns.changed:
		case f = <-fetched:
		case a := <-answers:
			s.asking, q = false, &a
		}
		// Look at the connections before anything that has come over them.
		if conns.lost.Load() || s.open && conns.opened.Load() != s.opened {
			if q != nil {
				l.again(q.requests)
			}
			return errConnection
		}
		if q != nil {
			err = s.answered(*q)
		} else {
			err = s.fetched(f)
		}
		if err == nil {
			err = s.settle()
		}
		if err != nil {
			return err
		}
	}
}

// begin decides where the session reads, from what Kafka has now. The first
// record is the one before Log.next if Kafka still has it.
func (l *Log) begin(ctx context.Context) (from int64, err error) {
	if !l.passed || l.last == nil {
		return l.beginAnew(ctx)
	}
	start, end, _, err := l.check.Bounds(ctx)
	switch {
	case err != nil:
		return 0, err
	case end < max(l.next, l.end):
		return 0, fmt.Errorf("%w: the log ends at %d, but has ended at %d", errLost, end, max(l.next, l.end))
	case start > l.next || end-l.next > l.maxHeld:
		l.passed = false
		l.state.reset()
		return 0, fmt.Errorf("%w: it is at %d, the log has %d to %d", errBehind, l.next, start, end)
	case start == l.next:
		return l.next, nil // Kafka has deleted the records before it, which is no loss
	}
	return l.next - 1, nil
}

// beginAnew starts the state from the latest checkpoint, or from the beginning
// of the log if there is none.
func (l *Log) beginAnew(ctx context.Context) (from int64, err error) {
	l.passed, l.next, l.last, l.before = false, 0, nil, question{}
	l.state.reset()
	cctx, cancel := context.WithTimeout(ctx, checkpointTimeout)
	defer cancel()
	// The checkpoint first: what it covers is then below the end.
	cp, found, err := kafkalog.LatestCheckpoint(cctx, l.opts, l.check.CheckpointTopic, l.check.Topic)
	if err != nil {
		return 0, fmt.Errorf("read the latest checkpoint: %w", err)
	}
	start, end, _, err := l.check.Bounds(ctx)
	if err != nil {
		return 0, err
	}
	if end < l.end {
		return 0, fmt.Errorf("%w: the log ends at %d, but has ended at %d", errLost, end, l.end)
	}
	place := l.check.Place()
	l.state.setPlace(place)
	next := start
	if found {
		// Without a source nothing is promised, but an offset means nothing in
		// another topic. The bridge replaces a checkpoint that does not fit.
		usable := cp.Place == place || l.state.cfg.Source == SourceAny && cp.Place.Topic == place.Topic
		if !usable || cp.Offset >= end || cp.Offset+1 < start {
			return 0, fmt.Errorf("%w: the latest is at %d of %+v, the log has %d to %d of %+v", errCheckpoint, cp.Offset, cp.Place, start, end, place)
		}
		next = cp.Offset + 1
	}
	if end-next > l.maxHeld {
		return 0, fmt.Errorf("%w: more than %d records follow from offset %d", errCheckpoint, l.maxHeld, next)
	}
	l.next = next
	if !found {
		return start, nil
	}
	if err := l.state.Restore(cp); err != nil {
		return 0, fmt.Errorf("checkpoint at offset %d: %w", cp.Offset, err)
	}
	return max(start, cp.Offset), nil
}

// due returns when the next question must be sent.
func (s *session) due() time.Time {
	switch {
	case s.Log.waiting():
		return s.sent.Add(askGap)
	case !s.proven && len(s.pending) == 0:
		return s.sent.Add(askAgain)
	}
	return s.sent.Add(askEvery)
}

func (s *session) fetched(f kgo.Fetches) error {
	var err error
	f.EachError(func(_ string, _ int32, e error) { err = errors.Join(err, e) })
	if err != nil {
		return fmt.Errorf("read the log at offset %d: %w", s.read, err)
	}
	f.EachRecord(func(r *kgo.Record) {
		if err == nil {
			err = s.take(r)
		}
	})
	return err
}

// take takes the next record of the log.
func (s *session) take(r *kgo.Record) error {
	if r.Offset != s.read {
		s.passed = false
		return fmt.Errorf("%w: got offset %d, want %d", errBehind, r.Offset, s.read)
	}
	s.read++
	if n := len(s.epochs); n == 0 || s.epochs[n-1].epoch != r.LeaderEpoch {
		s.epochs = append(s.epochs, epochStart{r.Offset, r.LeaderEpoch})
	}
	switch {
	case r.Offset < s.next: // the last one before this session
		if s.last != nil && !sameRecord(s.last, r) {
			return fmt.Errorf("%w: another record is at offset %d now", errLost, r.Offset)
		}
		s.last = r
	case s.open:
		s.apply(r)
	case int64(len(s.held)) == s.maxHeld:
		s.passed = false
		return fmt.Errorf("%w: too many wait for the check", errBehind)
	default:
		s.held = append(s.held, r)
	}
	return nil
}

func sameRecord(a, b *kgo.Record) bool {
	return bytes.Equal(a.Value, b.Value) && a.Timestamp.Equal(b.Timestamp) && a.LeaderEpoch == b.LeaderEpoch
}

func (s *session) apply(r *kgo.Record) {
	ev, err := kafkalog.ParseRecord(r)
	if err != nil {
		slog.Error("malformed record in the event log", "offset", r.Offset, "err", err)
		s.state.skip()
	} else {
		s.state.Apply(ev)
	}
	s.next, s.last = r.Offset+1, r
}

func (s *session) answered(q question) error {
	switch {
	case errors.Is(q.err, kafkalog.ErrPlace):
		s.again(q.requests) // Run answers them when the state has been refused
		return q.err
	case q.err != nil:
		s.fail(q, q.err)
		return nil
	case q.end < max(q.next, s.end):
		// The position now proves nothing: newer records can arrive before
		// the answer.
		s.again(q.requests)
		return fmt.Errorf("%w: the log ends at %d, but has ended at %d", errLost, q.end, max(q.next, s.end))
	}
	s.pending = append(s.pending, q)
	return nil
}

func (s *session) fail(q question, err error) {
	s.proven = false
	for _, q := range append(s.pending, q) { // earlier answers do not count any more
		s.again(q.requests)
	}
	s.pending = nil
	s.refuse(err)
}

// settle completes the check for each answer whose records have been read.
func (s *session) settle() error {
	for len(s.pending) > 0 && s.pending[0].end <= s.read {
		q := s.pending[0]
		s.pending = s.pending[1:]
		if !s.open && q.opened != s.conns.opened.Load() {
			s.again(q.requests) // a connection is newer than the answer
			s.sent = time.Time{}
			continue
		}
		if epoch, ok := s.epochOf(q.end - 1); !ok || epoch != q.epoch {
			err := errOldRecord
			if !ok {
				err = errNoRecord
			}
			s.fail(q, err)
			continue
		}
		if !s.open {
			s.open, s.opened, s.passed = true, q.opened, true
			for _, r := range s.held {
				s.apply(r)
			}
			s.held = nil
		}
		id := s.state.maxID()
		if id < s.maxID {
			s.again(q.requests)
			return fmt.Errorf("%w: its highest ID is %d, but was %d", errLost, id, s.maxID)
		}
		s.maxID = id
		// If the log has grown since the question before, the state is not
		// older than that question.
		var fresh time.Time
		if !s.before.sent.IsZero() && q.end > s.before.end {
			fresh = s.before.sent
		}
		s.end, s.before, s.proven = max(s.end, q.end), q, true
		s.state.prove(nil, fresh)
		s.answer(q.requests, nil)
	}
	return nil
}

// epochOf returns the leader epoch of a record that this session has read.
func (s *session) epochOf(offset int64) (epoch int32, ok bool) {
	for _, e := range slices.Backward(s.epochs) {
		if offset >= e.offset {
			return e.epoch, true
		}
	}
	return 0, false
}

// The following methods change a State for its Log.

// prove says whether the end of the log is proven (nil), and when the state is
// known to have been current, zero if there is no news about that.
func (s *State) prove(err error, fresh time.Time) {
	s.feed.Lock()
	defer s.feed.Unlock()
	s.unproven = err
	if !fresh.IsZero() {
		s.touch(fresh)
	}
	s.settle()
}

// fail refuses everything until the process is restarted.
func (s *State) fail(err error) {
	s.feed.Lock()
	defer s.feed.Unlock()
	s.broken = err
	s.settle()
}

// reset drops the state, its proof and the highest ID, because the log is read
// again from an earlier record. Log checks later that the ID comes back.
func (s *State) reset() {
	s.feed.Lock()
	defer s.feed.Unlock()
	s.unproven, s.refused, s.marks = errNotProven, nil, kafkalog.Marks{}
	s.restart()
}

func (s *State) maxID() int64 {
	s.feed.RLock()
	defer s.feed.RUnlock()
	return s.marks.MaxID
}

func (s *State) setPlace(p feed.Place) {
	s.feed.Lock()
	defer s.feed.Unlock()
	s.place = p
}

// skip says that a record cannot be read.
func (s *State) skip() {
	s.feed.Lock()
	defer s.feed.Unlock()
	s.hole()
	s.settle()
}

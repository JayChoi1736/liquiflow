// Package bridge copies the engine's event stream into Kafka, the durable
// event log that storage, gateways and other consumers read from.
//
// Every record is the engine's JSON line with an "epoch" field prepended.
// The engine restarts seq at 1 when it restarts, and a reconnect replays a
// snapshot that reuses the current seq, so (epoch, seq) is what identifies
// an event: a new epoch starts on every engine connection. Epochs are
// fixed-width hex of a strictly increasing start time, so the log is ordered
// by (epoch, seq) (see internal/kafkalog).
//
// Bridge writes the records and follows what Kafka has acknowledged. Runner
// decides which engine it may record and what the log can prove.
package bridge

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
)

// Producer is the part of *kgo.Client the bridge uses.
type Producer interface {
	Produce(ctx context.Context, r *kgo.Record, promise func(*kgo.Record, error))
}

// Bridge produces engine events to Kafka. NewEpoch, Emit and Disconnect must
// be called from one goroutine (feed.Remote calls its hooks and emit that
// way); Epoch, Stats and Checkpoint may be called from any.
type Bridge struct {
	Producer Producer
	// Topic overrides the producer's default topic when set.
	Topic string

	epoch            atomic.Pointer[string]
	lastSeq          uint64
	source           string           // of the records
	place            feed.Place       // of the log
	prev             map[string]int64 // newest trade per symbol handed to Kafka
	emitted          atomic.Uint64
	produced, failed atomic.Uint64
	tooLarge         atomic.Uint64
	recording        atomic.Bool // an accepted engine is connected
	proven           atomic.Bool // the last answer of Kafka was a complete one

	mu          sync.Mutex
	state       *kafkalog.State      // acknowledged events, for checkpoints
	written     int64                // events offset of the last checkpoint Kafka acknowledged
	failedEpoch string               // epoch in which a record was lost
	complete    *kafkalog.Checkpoint // the state before that record, until failedEpoch ends
	onFailure   func()
	next        int64          // offset that the next record must get, 0 if any
	acked       int64          // offset after the highest one acknowledged
	unsure      kafkalog.Marks // of failed records, which Kafka may have stored
	lost        string         // how Kafka has lost acknowledged records, "" if it has not
}

// OnFailure sets f to be called (once per epoch, from a Kafka client
// goroutine) when a record could not be written, or got an offset that shows
// that the log is not what the bridge has written. The caller must then
// reconnect to the engine: the new epoch and its snapshot replace the
// state that the lost record leaves incomplete.
func (b *Bridge) OnFailure(f func()) {
	b.mu.Lock()
	b.onFailure = f
	b.mu.Unlock()
}

type eventKey struct{}

// NewEpoch starts a new epoch; call it on every engine (re)connection. The
// epoch is later than any earlier one, including prev (e.g. the epoch of
// the latest checkpoint, from a previous bridge process).
func (b *Bridge) NewEpoch(prev string) {
	n := time.Now().UnixNano()
	for _, p := range []string{prev, b.Epoch()} {
		if v, err := strconv.ParseInt(p, 16, 64); err == nil && n <= v {
			n = v + 1
		}
	}
	e := fmt.Sprintf("%016x", n)
	b.epoch.Store(&e)
	b.lastSeq = 0
	slog.Info("new epoch", "epoch", e)
}

// Epoch returns the current epoch ("" before the first connection).
func (b *Bridge) Epoch() string {
	if e := b.epoch.Load(); e != nil {
		return *e
	}
	return ""
}

// Emit queues one event. It blocks while the producer's buffer is full, which
// backs up the engine socket until the engine drops this consumer as slow;
// the reconnect then starts a new epoch, so a loss is never silent.
func (b *Bridge) Emit(ev feed.Event) { b.produce(ev, b.done) }

func (b *Bridge) produce(ev feed.Event, promise func(*kgo.Record, error)) {
	if b.Epoch() == "" {
		b.NewEpoch("")
	}
	if !ev.Snapshot || ev.Type == feed.TypeHello {
		b.lastSeq = ev.Seq
	}
	ev.Epoch = b.Epoch()
	ev.Raw = Stamp(ev.Raw, ev.Epoch)
	ev.LogSource = b.source
	switch {
	case ev.Type == feed.TypeHello:
		ev.LogPlace = b.place
	case ev.Type == feed.TypeTrade && ev.TradeID != 0:
		if b.prev == nil {
			b.prev = map[string]int64{}
		}
		ev.Prev = b.prev[ev.Sym]
		b.prev[ev.Sym] = ev.TradeID
	}
	rec := kafkalog.NewRecord(b.Topic, ev)
	rec.Context = context.WithValue(context.Background(), eventKey{}, ev)
	// Background context: records already handed over are still delivered
	// during shutdown, when the caller flushes.
	b.emitted.Add(1)
	b.Producer.Produce(context.Background(), rec, promise)
}

// Disconnect records that the engine connection ended, so gateways reading
// the log stop serving the old state. The marker reuses the last seq,
// keeping the log ordered by (epoch, seq).
func (b *Bridge) Disconnect() {
	if b.Epoch() == "" {
		return
	}
	raw, _ := json.Marshal(map[string]any{"seq": b.lastSeq, "type": feed.TypeDisconnect})
	b.Emit(feed.Event{Seq: b.lastSeq, Type: feed.TypeDisconnect, Snapshot: true, Raw: raw})
}

func (b *Bridge) done(r *kgo.Record, err error) {
	ev, _ := r.Context.Value(eventKey{}).(feed.Event)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == nil {
		b.state, b.written = kafkalog.NewState(), -1
	}
	if err := b.settleLocked(ev, r, err); err != nil {
		if ev.Epoch != "" && ev.Epoch != b.failedEpoch {
			b.failedEpoch = ev.Epoch
			if b.complete == nil {
				cp := b.state.Checkpoint()
				b.complete = &cp
			}
			slog.Error("event lost from the log; reconnecting to the engine for a new epoch", "epoch", ev.Epoch, "seq", ev.Seq, "err", err)
			if b.onFailure != nil {
				b.onFailure()
			}
		}
		b.state.Miss()
		return
	}
	if ev.Type == "" {
		return
	}
	// Promises for one partition run in produce order, so the state
	// follows the log. After a loss it lacks the engine's books: checkpoints
	// stay at the last complete point until the epoch ends.
	b.state.Apply(ev, r.Offset)
	if ev.Epoch != b.failedEpoch || ev.Type == feed.TypeDisconnect {
		b.complete = nil
	}
}

// settleLocked counts the outcome of a record. It returns an error if the
// record is not in the log, or not where it must be.
func (b *Bridge) settleLocked(ev feed.Event, r *kgo.Record, err error) error {
	if err != nil {
		if n := b.failed.Add(1); n == 1 || n%1000 == 0 {
			slog.Error("kafka produce failed", "err", err, "failed_total", n)
		}
		marks := kafkalog.MarksOf(ev)
		if ev.Type != feed.TypeHello { // it follows the hello of the newest run
			marks.Run = b.state.Marks().Run
		}
		b.unsure.Raise(marks)
		return err
	}
	b.produced.Add(1)
	switch {
	case r.Offset < b.acked:
		b.lost = fmt.Sprintf("Kafka acknowledged offset %d after offset %d", r.Offset, b.acked-1)
		err = fmt.Errorf("records are missing in the log: %s", b.lost)
	case b.next != 0 && r.Offset != b.next:
		err = fmt.Errorf("another process writes to the log: got offset %d, want %d", r.Offset, b.next)
	}
	b.next = r.Offset + 1
	b.acked = max(b.acked, b.next)
	return err
}

// resume continues from s, the state after the last record of the log.
func (b *Bridge) resume(s *kafkalog.State) {
	b.mu.Lock()
	defer b.mu.Unlock()
	s.Raise(b.unsure)
	b.state, b.complete, b.written = s, nil, -1
	b.next, b.acked, b.lost = 0, s.Offset()+1, ""
}

// refusedError says that the bridge must not record an engine.
type refusedError struct{ error }

func (e refusedError) Unwrap() error { return e.error }

// check applies the table of the design document to the hello of an engine.
func (b *Bridge) check(h feed.Hello) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.state.Check(h); err != nil {
		return refusedError{err}
	}
	return nil
}

// begin records the hello of an accepted engine and waits until Kafka has
// acknowledged it. If the log has records before it that the state does not
// know, read applies them, and the hello is checked again. Every record that
// was handed over before must be acknowledged already.
func (b *Bridge) begin(ev feed.Event, source string, place feed.Place, read func(s *kafkalog.State, end int64) error) error {
	b.source, b.place = source, place
	type result struct {
		rec *kgo.Record
		err error
	}
	settled := make(chan result, 1)
	b.produce(ev, func(r *kgo.Record, err error) { settled <- result{r, err} })
	res := <-settled
	ev = res.rec.Context.Value(eventKey{}).(feed.Event)

	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.settleLocked(ev, res.rec, res.err); err != nil {
		return err
	}
	offset, next := res.rec.Offset, b.state.Offset()+1
	if offset < next {
		return fmt.Errorf("the log has changed: got offset %d, want %d", offset, next)
	}
	if offset > next {
		slog.Warn("the log has records of an earlier bridge that became visible late", "from", next, "to", offset-1)
		before, _ := b.state.Source()
		if err := read(b.state, offset); err != nil {
			return err
		}
		if after, _ := b.state.Source(); after != before {
			return fmt.Errorf("an earlier bridge has changed the source of the log from %q to %q", before, after)
		}
		if newest := b.state.Epoch(); ev.Epoch <= newest {
			return fmt.Errorf("an earlier bridge has recorded epoch %s; nobody would count the records of %s", newest, ev.Epoch)
		}
	}
	b.state.Apply(ev, offset)
	if err := b.state.Refused(); err != nil {
		return refusedError{err}
	}
	b.prev = b.state.NewestTrades()
	return nil
}

// The following methods describe the state for a Runner.

// logSource returns the source of the log, "" for none.
func (b *Bridge) logSource() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	source, _ := b.state.Source()
	return source
}

// logTopic returns the events topic whose records the state has.
func (b *Bridge) logTopic() feed.TopicID {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, place := b.state.Source()
	return place.Topic
}

// withoutSource returns a checkpoint that ends the source of the log. Only
// the marks and the place stay, so it needs no complete state.
func (b *Bridge) withoutSource() kafkalog.Checkpoint {
	b.mu.Lock()
	defer b.mu.Unlock()
	cp := b.checkpointLocked()
	marks := b.state.Marks()
	marks.Raise(b.unsure)
	return kafkalog.Checkpoint{Epoch: cp.Epoch, Offset: cp.Offset, Seq: cp.Seq, Events: []json.RawMessage{}, Marks: marks, Place: cp.Place}
}

// recorded reports whether an accepted hello was acknowledged since resume.
func (b *Bridge) recorded() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.next != 0 && b.state.Refused() == nil
}

// logEpoch returns the newest epoch in the log.
func (b *Bridge) logEpoch() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state.Epoch()
}

// ackedEnd returns the offset after the highest acknowledged one, and how
// Kafka has lost records below it, "" if the bridge has not noticed a loss.
func (b *Bridge) ackedEnd() (end int64, lost string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.acked, b.lost
}

// Checkpoint returns the state as of the last acknowledged event, and false
// if a checkpoint at that offset is already stored (see CheckpointWritten).
func (b *Bridge) Checkpoint() (kafkalog.Checkpoint, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == nil {
		return kafkalog.Checkpoint{}, false
	}
	cp := b.checkpointLocked()
	return cp, cp.Offset > b.written
}

func (b *Bridge) checkpointLocked() kafkalog.Checkpoint {
	if b.complete != nil {
		return *b.complete
	}
	return b.state.Checkpoint()
}

// CheckpointWritten records that Kafka acknowledged the checkpoint at
// offset. Until then, Checkpoint keeps returning it, so a failed write is
// retried on the next interval.
func (b *Bridge) CheckpointWritten(offset int64) {
	b.mu.Lock()
	b.written = max(b.written, offset)
	b.mu.Unlock()
}

// CheckpointsTooLarge returns how many checkpoints Kafka did not accept
// because of their size.
func (b *Bridge) CheckpointsTooLarge() uint64 { return b.tooLarge.Load() }

// Recording reports whether events of an engine reach the log: an accepted
// engine is connected, and the last answer of Kafka was a complete one.
func (b *Bridge) Recording() bool { return b.recording.Load() && b.proven.Load() }

// Stats returns records acknowledged by Kafka and records that failed.
func (b *Bridge) Stats() (produced, failed uint64) {
	return b.produced.Load(), b.failed.Load()
}

// Pending returns event records handed to the producer that Kafka has not
// yet acknowledged or failed: the bridge's lag behind the engine. Checkpoint
// records are not counted.
func (b *Bridge) Pending() uint64 {
	// Read the outcomes first: emitted only grows, so it is then at least
	// their sum.
	done := b.produced.Load() + b.failed.Load()
	return b.emitted.Load() - done
}

// Stamp returns raw, a JSON object, with "epoch" as its first field. The
// epoch must not need JSON escaping (NewEpoch makes hex strings).
func Stamp(raw []byte, epoch string) []byte { return feed.AddField(raw, "epoch", `"`+epoch+`"`) }

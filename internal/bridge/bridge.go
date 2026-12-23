// Package bridge copies the engine's event stream into Kafka, the durable
// event log that storage, gateways and other consumers read from.
//
// Every record is the engine's JSON line with an "epoch" field prepended.
// The engine restarts seq at 1 when it restarts, and a reconnect replays a
// snapshot that reuses the current seq, so (epoch, seq) is what identifies
// an event: a new epoch starts on every engine connection. Epochs are
// fixed-width hex of a strictly increasing start time, so the log is ordered
// by (epoch, seq) (see internal/kafkalog).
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
	emitted          atomic.Uint64
	produced, failed atomic.Uint64

	mu          sync.Mutex
	state       *kafkalog.State // acknowledged events, for checkpoints
	written     int64           // events offset of the last checkpoint Kafka acknowledged
	failedEpoch string          // epoch in which a record was lost
	onFailure   func()
}

// OnFailure sets f to be called (once per epoch, from a Kafka client
// goroutine) when a record could not be written. The caller must then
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
func (b *Bridge) Emit(ev feed.Event) {
	if b.Epoch() == "" {
		b.NewEpoch("")
	}
	if !ev.Snapshot || ev.Type == feed.TypeHello {
		b.lastSeq = ev.Seq
	}
	ev.Epoch = b.Epoch()
	ev.Raw = Stamp(ev.Raw, ev.Epoch)
	rec := &kgo.Record{Topic: b.Topic, Value: ev.Raw}
	if ev.Sym != "" {
		rec.Key = []byte(ev.Sym)
	}
	rec.Context = context.WithValue(context.Background(), eventKey{}, ev)
	// Background context: records already handed over are still delivered
	// during shutdown, when the caller flushes.
	b.emitted.Add(1)
	b.Producer.Produce(context.Background(), rec, b.done)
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
	if err != nil {
		if n := b.failed.Add(1); n == 1 || n%1000 == 0 {
			slog.Error("kafka produce failed", "err", err, "failed_total", n)
		}
		if ev.Epoch != "" && ev.Epoch != b.failedEpoch {
			b.failedEpoch = ev.Epoch
			slog.Error("event lost from the log; reconnecting to the engine for a new epoch", "epoch", ev.Epoch, "seq", ev.Seq)
			if b.onFailure != nil {
				b.onFailure()
			}
		}
		return
	}
	b.produced.Add(1)
	// Promises for one partition run in produce order, so the state
	// follows the log. After a loss the epoch's state would be incomplete:
	// it stops advancing (checkpoints stay at the last complete point)
	// until the epoch's disconnect marker clears it.
	if ev.Type == "" || (ev.Epoch == b.failedEpoch && ev.Type != feed.TypeDisconnect) {
		return
	}
	if b.state == nil {
		b.state, b.written = kafkalog.NewState(), -1
	}
	b.state.Apply(ev, r.Offset)
}

// Checkpoint returns the state as of the last acknowledged event, and false
// if a checkpoint at that offset is already stored (see CheckpointWritten).
func (b *Bridge) Checkpoint() (kafkalog.Checkpoint, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == nil || b.state.Offset() <= b.written {
		return kafkalog.Checkpoint{}, false
	}
	return b.state.Checkpoint(), true
}

// CheckpointWritten records that Kafka acknowledged the checkpoint at
// offset. Until then, Checkpoint keeps returning it, so a failed write is
// retried on the next interval.
func (b *Bridge) CheckpointWritten(offset int64) {
	b.mu.Lock()
	b.written = max(b.written, offset)
	b.mu.Unlock()
}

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
func Stamp(raw []byte, epoch string) []byte {
	if len(raw) < 2 || raw[0] != '{' {
		return raw
	}
	out := make([]byte, 0, len(raw)+len(epoch)+12)
	out = append(out, `{"epoch":"`...)
	out = append(out, epoch...)
	out = append(out, '"')
	rest := raw[1:]
	if rest[0] != '}' {
		out = append(out, ',')
	}
	return append(out, rest...)
}

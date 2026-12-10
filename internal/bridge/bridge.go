// Package bridge copies the engine's event stream into Kafka, the durable
// event log that storage and other consumers read from.
//
// Every record is the engine's JSON line with an "epoch" field prepended.
// The engine restarts seq at 1 when it restarts, and a reconnect replays a
// snapshot that reuses the current seq, so (epoch, seq) is what identifies
// an event: a new epoch starts on every engine connection.
package bridge

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"sync/atomic"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

// Producer is the part of *kgo.Client the bridge uses.
type Producer interface {
	Produce(ctx context.Context, r *kgo.Record, promise func(*kgo.Record, error))
}

// Bridge produces engine events to Kafka. NewEpoch and Emit must be called
// from one goroutine (feed.Remote calls OnConnect and emit that way); Epoch
// and Stats may be called from any.
type Bridge struct {
	Producer Producer
	// Topic overrides the producer's default topic when set.
	Topic string

	epoch            atomic.Pointer[string]
	produced, failed atomic.Uint64
}

// NewEpoch starts a new epoch; call it on every engine (re)connection.
func (b *Bridge) NewEpoch() {
	var buf [8]byte
	_, _ = rand.Read(buf[:])
	e := hex.EncodeToString(buf[:])
	b.epoch.Store(&e)
	slog.Info("new epoch", "epoch", e)
}

// Epoch returns the current epoch ("" before the first connection). It is
// safe to call from any goroutine.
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
	if b.epoch.Load() == nil {
		b.NewEpoch()
	}
	rec := &kgo.Record{Topic: b.Topic, Value: Stamp(ev.Raw, b.Epoch())}
	if ev.Sym != "" {
		rec.Key = []byte(ev.Sym) // per-symbol order if the topic is partitioned
	}
	// Background context: records already handed over are still delivered
	// during shutdown, when the caller flushes.
	b.Producer.Produce(context.Background(), rec, b.done)
}

func (b *Bridge) done(r *kgo.Record, err error) {
	if err != nil {
		if n := b.failed.Add(1); n == 1 || n%1000 == 0 {
			slog.Error("kafka produce failed", "err", err, "failed_total", n)
		}
		return
	}
	b.produced.Add(1)
}

// Stats returns records acknowledged by Kafka and records that failed.
func (b *Bridge) Stats() (produced, failed uint64) {
	return b.produced.Load(), b.failed.Load()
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

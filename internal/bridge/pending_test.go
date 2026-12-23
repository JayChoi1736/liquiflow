package bridge

import (
	"context"
	"errors"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

// heldProducer keeps promises until the test resolves them.
type heldProducer struct {
	recs     []*kgo.Record
	promises []func(*kgo.Record, error)
}

func (p *heldProducer) Produce(_ context.Context, r *kgo.Record, promise func(*kgo.Record, error)) {
	r.Offset = int64(len(p.recs))
	p.recs = append(p.recs, r)
	p.promises = append(p.promises, promise)
}

func (p *heldProducer) resolve(i int, err error) { p.promises[i](p.recs[i], err) }

// Pending counts records handed to the producer that Kafka has neither
// acknowledged nor failed.
func TestPendingCountsUnacknowledgedRecords(t *testing.T) {
	p := &heldProducer{}
	b := &Bridge{Producer: p}
	b.OnFailure(func() {})
	if n := b.Pending(); n != 0 {
		t.Fatalf("idle: pending %d", n)
	}
	b.NewEpoch("")
	b.Emit(parse(t, `{"seq":1,"type":"hello","symbols":["A"]}`))
	b.Emit(parse(t, `{"seq":2,"type":"trade","sym":"A"}`))
	b.Emit(parse(t, `{"seq":3,"type":"trade","sym":"A"}`))
	if n := b.Pending(); n != 3 {
		t.Fatalf("3 emitted: pending %d, want 3", n)
	}
	p.resolve(0, nil)
	if n := b.Pending(); n != 2 {
		t.Fatalf("1 acked: pending %d, want 2", n)
	}
	p.resolve(1, errors.New("record lost")) // a failure is no longer pending
	if n := b.Pending(); n != 1 {
		t.Fatalf("1 acked, 1 failed: pending %d, want 1", n)
	}
	b.Disconnect() // the marker is an event record too
	if n := b.Pending(); n != 2 {
		t.Fatalf("after the disconnect marker: pending %d, want 2", n)
	}
	p.resolve(2, nil)
	p.resolve(3, nil)
	produced, failed := b.Stats()
	if n := b.Pending(); n != 0 || produced != 3 || failed != 1 {
		t.Fatalf("all resolved: pending %d, produced %d, failed %d; want 0, 3, 1", n, produced, failed)
	}
}

// Package feed reads the matching engine's NDJSON event stream.
package feed

import (
	"encoding/json"
	"fmt"
)

// Event types emitted by liquiflow-engine.
const (
	TypeHello = "hello"
	TypeOrder = "order"
	TypeTrade = "trade"
	TypeBBO   = "bbo"
	TypeDepth = "depth"
	// TypeDisconnect is written by lfbridge to the Kafka log when it loses
	// the engine; it is never sent to clients.
	TypeDisconnect = "disconnect"
)

// Event is one engine event. Raw holds the exact JSON line (without the
// trailing newline) and is what gets forwarded to clients; the other fields
// are decoded only for routing.
type Event struct {
	Seq  uint64 `json:"seq"`
	Type string `json:"type"`
	// Epoch is set on events read from the Kafka log (lfbridge stamps it);
	// it identifies the engine connection the seq belongs to.
	Epoch string `json:"epoch,omitempty"`
	Sym   string `json:"sym"`
	// Snapshot marks state replayed to a newly connected consumer; it reuses
	// the current seq instead of advancing it.
	Snapshot bool `json:"snapshot,omitempty"`

	// Present on hello events only.
	Symbols []string `json:"symbols,omitempty"`

	Raw []byte `json:"-"`
}

// Parse decodes the routing header of one NDJSON line. The line is copied,
// so the caller may reuse its buffer. Errors never quote the line: callers
// log them, and a line may carry anything.
func Parse(line []byte) (Event, error) {
	var ev Event
	if err := json.Unmarshal(line, &ev); err != nil {
		return Event{}, fmt.Errorf("decode event: %w", err)
	}
	if ev.Type == "" {
		return Event{}, fmt.Errorf("event without type (%d bytes)", len(line))
	}
	ev.Raw = append([]byte(nil), line...)
	return ev, nil
}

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
	// TypeLevel lists every aggregated price level that one order action
	// changed, at any depth. It is the last event of the action.
	TypeLevel = "level"
	// TypeBook is the full aggregated book of a symbol. It is only part of a
	// snapshot, reuses the current seq and is not sent to /v1 clients.
	TypeBook = "book"
	// TypeHeartbeat is sent when the engine has published nothing for 100 ms.
	TypeHeartbeat = "heartbeat"
	// TypeDisconnect is written by lfbridge to the Kafka log when it loses
	// the engine; it is never sent to clients.
	TypeDisconnect = "disconnect"
)

// MaxID is the largest update, trade or aggregate trade ID: every ID must be
// exact in a JSON number.
const MaxID = 1<<53 - 1

// Event is one engine event. Raw holds the exact JSON line (without the
// trailing newline) and is what gets forwarded to clients; the other fields
// are decoded only for routing and for keeping state.
type Event struct {
	Seq  uint64 `json:"seq"`
	Type string `json:"type"`
	// Time is the engine's time in Unix nanoseconds. It never goes down.
	Time int64 `json:"ts"`
	// Epoch is set on events read from the Kafka log (lfbridge stamps it);
	// it identifies the engine connection the seq belongs to.
	Epoch string `json:"epoch,omitempty"`
	Sym   string `json:"sym"`
	// Snapshot marks state replayed to a newly connected consumer; it reuses
	// the current seq instead of advancing it.
	Snapshot bool `json:"snapshot,omitempty"`

	// Present on hello events only.
	Symbols []string `json:"symbols,omitempty"`

	UpdateID int64 `json:"u,omitempty"`   // level, book
	TradeID  int64 `json:"tid,omitempty"` // trade, book
	AggID    int64 `json:"aid,omitempty"` // trade, book

	// What the Kafka log says about the record, from its headers (see
	// internal/kafkalog); empty on events read from an engine. Prev, on
	// trades, is the ID of the recorded trade of the symbol before this one,
	// 0 if there is none. A checkpoint has it in the event itself.
	Prev      int64  `json:"prev,omitempty"`
	LogSource string `json:"-"`
	LogPlace  Place  `json:"-"` // hello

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

// Hello is what a hello event says about the engine process.
type Hello struct {
	// Run identifies the engine process; "" for an engine without IDs.
	Run string `json:"run"`
	// Every ID of this run is higher than IDBase, and LastID is the highest
	// one that the process has used.
	IDBase int64 `json:"id_base"`
	LastID int64 `json:"last_id"`
	Time   int64 `json:"ts"`
	// Source names the engine's ID file, "" without one. Unused says that no
	// consumer has received an ID of this source before.
	Source      string       `json:"source"`
	Unused      bool         `json:"unused"`
	Instruments []Instrument `json:"instruments"`
}

// Instrument describes a symbol: a price tick is 10^-PxDec of the quote
// asset and a quantity unit 10^-QtyDec of the base asset.
type Instrument struct {
	Sym     string `json:"sym"`
	Base    string `json:"base"`
	Quote   string `json:"quote"`
	PxDec   int    `json:"px_dec"`
	QtyDec  int    `json:"qty_dec"`
	MinPx   int64  `json:"min_px"`
	PxStep  int64  `json:"px_step"`
	MinQty  int64  `json:"min_qty"`
	QtyStep int64  `json:"qty_step"`
}

// ParseHello decodes a hello event.
func ParseHello(raw []byte) (Hello, error) {
	var h Hello
	if err := json.Unmarshal(raw, &h); err != nil {
		return Hello{}, fmt.Errorf("decode hello: %w", err)
	}
	return h, nil
}

// AddField returns raw, a JSON object, with key as its first field. Neither
// the key nor the encoded value is checked.
func AddField(raw []byte, key, value string) []byte {
	if len(raw) < 2 || raw[0] != '{' {
		return raw
	}
	out := make([]byte, 0, len(raw)+len(key)+len(value)+5)
	out = append(out, `{"`...)
	out = append(out, key...)
	out = append(out, `":`...)
	out = append(out, value...)
	if raw[1] != '}' {
		out = append(out, ',')
	}
	return append(out, raw[1:]...)
}

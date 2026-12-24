package feed

import (
	"cmp"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
)

// Book is the full aggregated book of one symbol after the update U.
type Book struct {
	U int64
	// The newest trade and aggregate trade when U was assigned.
	TradeID, AggID int64
	Bids, Asks     map[int64]int64 // total quantity per price
}

// NewBook returns the empty book that every symbol has when an engine starts:
// all its IDs are the engine's id_base.
func NewBook(idBase int64) *Book {
	return &Book{U: idBase, TradeID: idBase, AggID: idBase, Bids: map[int64]int64{}, Asks: map[int64]int64{}}
}

// Levels are the price levels of a book or level event as [price, quantity].
type Levels struct {
	Bids [][2]int64 `json:"bids"`
	Asks [][2]int64 `json:"asks"`
}

// ParseLevels returns the levels of ev, which must have the type typ.
func ParseLevels(ev Event, typ string) (Levels, error) {
	var l Levels
	if ev.Type != typ {
		return l, fmt.Errorf("%s event, want %s", ev.Type, typ)
	}
	if err := json.Unmarshal(ev.Raw, &l); err != nil {
		return l, fmt.Errorf("decode %s: %w", typ, err)
	}
	return l, nil
}

// ParseBook returns the book of a book event.
func ParseBook(ev Event) (*Book, error) {
	l, err := ParseLevels(ev, TypeBook)
	if err != nil {
		return nil, err
	}
	b := NewBook(0)
	b.U, b.TradeID, b.AggID = ev.UpdateID, ev.TradeID, ev.AggID
	set(b.Bids, l.Bids)
	set(b.Asks, l.Asks)
	return b, nil
}

// ErrUpdateGap means that a level event does not continue the book.
var ErrUpdateGap = errors.New("update ID does not follow the book")

// Apply applies a level event. The book is unchanged if it returns an error.
func (b *Book) Apply(ev Event) error {
	if ev.UpdateID != b.U+1 {
		return ErrUpdateGap
	}
	l, err := ParseLevels(ev, TypeLevel)
	if err != nil {
		return err
	}
	b.U = ev.UpdateID
	set(b.Bids, l.Bids)
	set(b.Asks, l.Asks)
	return nil
}

func set(side map[int64]int64, levels [][2]int64) {
	for _, l := range levels {
		if px, qty := l[0], l[1]; qty == 0 {
			delete(side, px)
		} else {
			side[px] = qty
		}
	}
}

// AppendLevels appends the levels as the engine writes them in a book event,
// best first: "bids":[[px,qty],...],"asks":[[px,qty],...]
func (b *Book) AppendLevels(dst []byte) []byte {
	side := func(name string, levels map[int64]int64, order func(a, b int64) int) {
		dst = append(dst, `"`+name+`":[`...)
		for i, px := range slices.SortedFunc(maps.Keys(levels), order) {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = append(dst, '[')
			dst = strconv.AppendInt(dst, px, 10)
			dst = append(dst, ',')
			dst = strconv.AppendInt(dst, levels[px], 10)
			dst = append(dst, ']')
		}
		dst = append(dst, ']')
	}
	side("bids", b.Bids, func(a, b int64) int { return cmp.Compare(b, a) })
	dst = append(dst, ',')
	side("asks", b.Asks, cmp.Compare[int64])
	return dst
}

// Place says which Kafka log an event is in. The zero value is no place.
type Place struct {
	Cluster string  `json:"cluster"`
	Broker  int32   `json:"broker"`
	Topic   TopicID `json:"topic"` // of the events topic
}

// TopicID is the random ID that Kafka gives a topic when it is created. Its
// text form is the one that Kafka's tools print.
type TopicID [16]byte

func (id TopicID) String() string { return base64.RawURLEncoding.EncodeToString(id[:]) }

func (id TopicID) MarshalText() ([]byte, error) { return []byte(id.String()), nil }

func (id *TopicID) UnmarshalText(text []byte) error {
	b, err := base64.RawURLEncoding.DecodeString(string(text))
	if err != nil || len(b) != len(id) {
		return errors.New("bad topic ID")
	}
	copy(id[:], b)
	return nil
}

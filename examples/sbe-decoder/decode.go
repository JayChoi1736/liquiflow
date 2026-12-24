package main

import (
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// The messages of the SBE streams, with the names of the schema:
// https://github.com/binance/binance-spot-api-docs/blob/master/sbe/schemas/stream_1_0.xml
// Times are in microseconds. A price or quantity is an integer. The exponent
// in the same message makes it a decimal number.

type TradesStreamEvent struct {
	EventTime, TransactTime int64
	exponents
	Trades []Trade
	Symbol string
}

type Trade struct {
	ID, Price, Qty int64
	IsBuyerMaker   bool
}

type BestBidAskStreamEvent struct {
	EventTime, BookUpdateID int64
	exponents
	BidPrice, BidQty, AskPrice, AskQty int64
	Symbol                             string
}

type DepthSnapshotStreamEvent struct {
	EventTime, BookUpdateID int64
	exponents
	Bids, Asks []Level
	Symbol     string
}

type DepthDiffStreamEvent struct {
	EventTime, FirstBookUpdateID, LastBookUpdateID int64
	exponents
	Bids, Asks []Level // the new total quantities; 0 removes a level
	Symbol     string
}

type Level struct{ Price, Qty int64 }

type exponents struct{ PriceExponent, QtyExponent int8 }

func (e exponents) price(mantissa int64) string { return decimal(mantissa, e.PriceExponent) }
func (e exponents) qty(mantissa int64) string   { return decimal(mantissa, e.QtyExponent) }

// decimal writes mantissa × 10^exponent without rounding. The mantissa is not
// negative.
func decimal(mantissa int64, exponent int8) string {
	if exponent >= 0 {
		return strconv.FormatInt(mantissa, 10) + strings.Repeat("0", int(exponent))
	}
	digits := fmt.Sprintf("%0*d", 1-int(exponent), mantissa)
	point := len(digits) + int(exponent)
	return digits[:point] + "." + digits[point:]
}

func (e *TradesStreamEvent) String() string {
	var lines []string
	for _, t := range e.Trades {
		taker := "buy"
		if t.IsBuyerMaker {
			taker = "sell"
		}
		lines = append(lines, fmt.Sprintf("%s trade %d: %s %s at %s", e.Symbol, t.ID, taker, e.qty(t.Qty), e.price(t.Price)))
	}
	return strings.Join(lines, "\n")
}

func (e *BestBidAskStreamEvent) String() string {
	return fmt.Sprintf("%s best prices %d: bid %s (%s), ask %s (%s)", e.Symbol, e.BookUpdateID,
		e.price(e.BidPrice), e.qty(e.BidQty), e.price(e.AskPrice), e.qty(e.AskQty))
}

func (e *DepthSnapshotStreamEvent) String() string {
	return fmt.Sprintf("%s book %d: the best %d bids and %d asks", e.Symbol, e.BookUpdateID, len(e.Bids), len(e.Asks))
}

func (e *DepthDiffStreamEvent) String() string {
	return fmt.Sprintf("%s updates %d to %d: %d bids and %d asks changed", e.Symbol,
		e.FirstBookUpdateID, e.LastBookUpdateID, len(e.Bids), len(e.Asks))
}

// decode reads one message: a header, a block of fields, the groups, and the
// symbol.
func decode(msg []byte) (fmt.Stringer, error) {
	r := &reader{rest: msg}
	length, template, schema, version := r.uint16(), r.uint16(), r.uint16(), r.uint16()
	if r.err == nil && schema != 1 {
		return nil, fmt.Errorf("the message has the schema %d:%d, want 1", schema, version)
	}
	var event fmt.Stringer
	switch template {
	case 10000:
		e := &TradesStreamEvent{Trades: []Trade{}}
		r.block(length, func(r *reader) {
			e.EventTime, e.TransactTime, e.exponents = r.int64(), r.int64(), r.exponents()
		})
		length, n := r.uint16(), r.uint32()
		r.group(length, int(n), func(r *reader) {
			e.Trades = append(e.Trades, Trade{r.int64(), r.int64(), r.int64(), r.uint8() == 1})
		})
		e.Symbol = r.text()
		event = e
	case 10001:
		e := &BestBidAskStreamEvent{}
		r.block(length, func(r *reader) {
			e.EventTime, e.BookUpdateID, e.exponents = r.int64(), r.int64(), r.exponents()
			e.BidPrice, e.BidQty, e.AskPrice, e.AskQty = r.int64(), r.int64(), r.int64(), r.int64()
		})
		e.Symbol = r.text()
		event = e
	case 10002:
		e := &DepthSnapshotStreamEvent{}
		r.block(length, func(r *reader) {
			e.EventTime, e.BookUpdateID, e.exponents = r.int64(), r.int64(), r.exponents()
		})
		e.Bids, e.Asks, e.Symbol = r.levels(), r.levels(), r.text()
		event = e
	case 10003:
		e := &DepthDiffStreamEvent{}
		r.block(length, func(r *reader) {
			e.EventTime, e.FirstBookUpdateID, e.LastBookUpdateID, e.exponents = r.int64(), r.int64(), r.int64(), r.exponents()
		})
		e.Bids, e.Asks, e.Symbol = r.levels(), r.levels(), r.text()
		event = e
	default:
		r.err = cmp.Or(r.err, fmt.Errorf("unknown template %d", template))
	}
	return event, r.err
}

var errShort = errors.New("the message ends too early")

// reader takes little-endian fields from the beginning of rest. When rest is
// too short, it returns zeros and sets err.
type reader struct {
	rest []byte
	err  error
}

func (r *reader) take(n int) []byte {
	if n > len(r.rest) {
		r.rest, r.err = nil, errShort
		return make([]byte, n)
	}
	field := r.rest[:n]
	r.rest = r.rest[n:]
	return field
}

func (r *reader) uint8() uint8         { return r.take(1)[0] }
func (r *reader) uint16() uint16       { return binary.LittleEndian.Uint16(r.take(2)) }
func (r *reader) uint32() uint32       { return binary.LittleEndian.Uint32(r.take(4)) }
func (r *reader) int64() int64         { return int64(binary.LittleEndian.Uint64(r.take(8))) }
func (r *reader) exponents() exponents { return exponents{int8(r.uint8()), int8(r.uint8())} }
func (r *reader) text() string         { return string(r.take(int(r.uint8()))) }

// block reads the fields of one block. A later version of the schema can add
// fields at its end. They are skipped, because the message says how long the
// block is.
func (r *reader) block(length uint16, fields func(*reader)) {
	b := &reader{rest: r.take(int(length))}
	fields(b)
	r.err = cmp.Or(r.err, b.err)
}

func (r *reader) group(length uint16, n int, fields func(*reader)) {
	for i := 0; i < n && r.err == nil; i++ {
		r.block(length, fields)
	}
}

func (r *reader) levels() []Level {
	levels := []Level{}
	length, n := r.uint16(), r.uint16()
	r.group(length, int(n), func(r *reader) { levels = append(levels, Level{r.int64(), r.int64()}) })
	return levels
}

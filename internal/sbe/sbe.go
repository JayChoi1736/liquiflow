// Package sbe encodes market data as Simple Binary Encoding messages of the
// Binance Spot schemas 3:5 (REST and WebSocket API) and 1:0 (streams):
// https://github.com/binance/binance-spot-api-docs/tree/master/sbe/schemas
//
// Message, group and field names are those of the schemas, so that
// scripts/sbe_conformance.sh can compare every field with the official files.
// Fields that have the same value in every message of liquiflow have no Go field.
//
// A decimal is an integer mantissa, and the exponent is a separate field of the
// message: price 2501 with PriceExponent -2 is 25.01.
package sbe

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
)

// Schema IDs and versions, as they appear in the header of each message.
const (
	SpotSchemaID        = 3
	SpotSchemaVersion   = 5
	StreamSchemaID      = 1
	StreamSchemaVersion = 0
)

// Message is one SBE message.
type Message interface {
	// AppendSBE appends the message, header included, to dst. It allocates only
	// if dst is too small. If a string or a group is longer than its length
	// field allows, it returns dst as it was and an error.
	AppendSBE(dst []byte) ([]byte, error)
}

// Micros is a time in microseconds since the Unix epoch, UTC. The engine counts
// in nanoseconds.
type Micros int64

// Opt is an optional field. The zero value is null.
type Opt[T any] struct {
	Value T
	Valid bool
}

// Some returns a field that is present.
func Some[T any](v T) Opt[T] { return Opt[T]{v, true} }

func (o Opt[T]) or(null T) T {
	if o.Valid {
		return o.Value
	}
	return null
}

// Int128 is a signed 128-bit mantissa in two's complement.
type Int128 struct {
	Hi int64
	Lo uint64
}

// NewInt128 returns v as a 128-bit value.
func NewInt128(v int64) Int128 { return Int128{Hi: v >> 63, Lo: uint64(v)} }

// Exponents are the exponents of all prices and quantities of a message, or of a
// ticker. Amounts in the quote asset use the exponent of the price. The zero value
// stands for whole numbers.
type Exponents struct {
	PriceExponent int8
	QtyExponent   int8
}

// Level is a price level of the book.
type Level struct{ Price, Qty int64 }

const (
	nullInt64 = math.MinInt64
	nullBool  = 255

	// The highest value of an unsigned type is its null value, so a length
	// ends one below it.
	maxLen8  = math.MaxUint8 - 1
	maxLen16 = math.MaxUint16 - 1

	levelBlock = 16
)

var nullFloat32 = math.Float32frombits(0x7fc00000)

// writer appends fields. It keeps the first error, so that an encoder reads like
// the list of fields in the schema.
type writer struct {
	b     []byte
	start int
	err   error
}

func newMessage(dst []byte, schemaID, version, templateID, blockLength uint16) writer {
	w := writer{b: dst, start: len(dst)}
	w.u16(blockLength)
	w.u16(templateID)
	w.u16(schemaID)
	w.u16(version)
	return w
}

func newSpot(dst []byte, templateID, blockLength uint16) writer {
	return newMessage(dst, SpotSchemaID, SpotSchemaVersion, templateID, blockLength)
}

func newStream(dst []byte, templateID, blockLength uint16) writer {
	return newMessage(dst, StreamSchemaID, StreamSchemaVersion, templateID, blockLength)
}

func (w *writer) end() ([]byte, error) {
	if w.err != nil {
		return w.b[:w.start], w.err
	}
	return w.b, nil
}

func (w *writer) checkLen(what string, n, limit int) {
	if n > limit && w.err == nil {
		w.err = fmt.Errorf("sbe: %s has length %d, the limit is %d", what, n, limit)
	}
}

func (w *writer) u8(v uint8)    { w.b = append(w.b, v) }
func (w *writer) i8(v int8)     { w.b = append(w.b, uint8(v)) }
func (w *writer) u16(v uint16)  { w.b = binary.LittleEndian.AppendUint16(w.b, v) }
func (w *writer) u32(v uint32)  { w.b = binary.LittleEndian.AppendUint32(w.b, v) }
func (w *writer) u64(v uint64)  { w.b = binary.LittleEndian.AppendUint64(w.b, v) }
func (w *writer) i64(v int64)   { w.u64(uint64(v)) }
func (w *writer) time(v Micros) { w.u64(uint64(v)) }
func (w *writer) f32(v float32) { w.u32(math.Float32bits(v)) }

func (w *writer) optI64(v Opt[int64])   { w.i64(v.or(nullInt64)) }
func (w *writer) optTime(v Opt[Micros]) { w.time(v.or(nullInt64)) }
func (w *writer) optF32(v Opt[float32]) { w.f32(v.or(nullFloat32)) }

func (w *writer) i128(v Int128) {
	w.u64(v.Lo)
	w.u64(uint64(v.Hi))
}

func (w *writer) exp(e Exponents) {
	w.i8(e.PriceExponent)
	w.i8(e.QtyExponent)
}

func (w *writer) bool(v bool) {
	if v {
		w.u8(1)
	} else {
		w.u8(0)
	}
}

func (w *writer) optBool(v Opt[bool]) {
	if v.Valid {
		w.bool(v.Value)
	} else {
		w.u8(nullBool)
	}
}

func (w *writer) str8(name, s string) {
	w.checkLen(name, len(s), maxLen8)
	w.u8(uint8(len(s)))
	w.b = append(w.b, s...)
}

func (w *writer) str16(name, s string) {
	w.checkLen(name, len(s), maxLen16)
	w.u16(uint16(len(s)))
	w.b = append(w.b, s...)
}

// group writes the dimensions of a groupSizeEncoding group, the default.
func (w *writer) group(blockLength uint16, n int) {
	w.b = slices.Grow(w.b, 6+n*int(blockLength))
	w.u16(blockLength)
	w.u32(uint32(n))
}

// group16 writes the dimensions of a groupSize16Encoding group.
func (w *writer) group16(name string, blockLength uint16, n int) {
	w.checkLen(name, n, maxLen16)
	w.b = slices.Grow(w.b, 4+n*int(blockLength))
	w.u16(blockLength)
	w.u16(uint16(n))
}

func (w *writer) levels(ls []Level) {
	for _, l := range ls {
		w.i64(l.Price)
		w.i64(l.Qty)
	}
}

// message appends a nested message and returns its length.
func (w *writer) message(m Message) int {
	n := len(w.b)
	b, err := m.AppendSBE(w.b)
	if w.err == nil {
		w.err = err
	}
	w.b = b
	return len(b) - n
}

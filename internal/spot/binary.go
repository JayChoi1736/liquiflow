package spot

import (
	"errors"
	"math"
	"math/bits"
	"mime"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/sbe"
	"github.com/JayChoi1736/liquiflow/internal/stats"
)

const (
	typeJSON = "application/json;charset=UTF-8"
	typeSBE  = "application/sbe"
)

// encoding is the form in which a client wants its answers.
type encoding struct {
	sbe    bool // Simple Binary Encoding, not JSON
	micros bool // times in JSON are in microseconds; those in SBE always are
}

func (e encoding) contentType() string {
	if e.sbe {
		return typeSBE
	}
	return typeJSON
}

func (e encoding) append(dst []byte, r Result) ([]byte, error) {
	if e.sbe {
		return r.AppendSBE(dst)
	}
	return r.AppendJSON(dst, e.micros), nil
}

// headers reads the encoding from the headers of a REST request. After an error
// e.sbe still says in which form the client gets the error.
func headers(h http.Header) (e encoding, err error) {
	if e.sbe, err = acceptsSBE(h); err == nil {
		e.micros, err = timeUnit("header X-MBX-TIME-UNIT", h.Get("X-MBX-TIME-UNIT"))
	}
	return e, err
}

// sbeSchema is the only schema that the gateway has.
var sbeSchema = strconv.Itoa(sbe.SpotSchemaID) + ":" + strconv.Itoa(sbe.SpotSchemaVersion)

var schemaText = regexp.MustCompile(`^[0-9]+:[0-9]+$`)

// acceptsSBE applies the rules of
// https://github.com/binance/binance-spot-api-docs/blob/master/faqs/sbe_faq.md.
// A client that accepts JSON as well gets JSON if the header X-MBX-SBE is
// wrong. Another one gets the error in SBE. A form with the weight q=0 is not
// accepted (RFC 9110, section 12.4.2). Other weights have no effect.
func acceptsSBE(h http.Header) (bool, error) {
	var accepted []string
	for item := range strings.SplitSeq(strings.Join(h.Values("Accept"), ","), ",") {
		mediaType, params, _ := mime.ParseMediaType(item)
		if q, err := strconv.ParseFloat(params["q"], 64); err != nil || q != 0 {
			accepted = append(accepted, mediaType)
		}
	}
	if !slices.Contains(accepted, typeSBE) {
		return false, nil
	}
	var err error
	switch schema := strings.Join(h.Values("X-MBX-SBE"), ","); {
	case !schemaText.MatchString(schema):
		err = badRequest(codeBadSBEHeader, "The header X-MBX-SBE must be <SCHEMA_ID>:<VERSION>.")
	case schema != sbeSchema:
		err = badSchema()
	}
	if err != nil && slices.Contains(accepted, "application/json") {
		return false, nil
	}
	return true, err
}

func badSchema() *Error {
	return badRequest(codeBadSchema, "The only SBE schema of this gateway is %s.", sbeSchema)
}

// timeUnit reads a time unit. name says where the client has sent it.
func timeUnit(name, value string) (microseconds bool, err error) {
	switch value {
	case "", "MILLISECOND", "millisecond":
		return false, nil
	case "MICROSECOND", "microsecond":
		return true, nil
	}
	return false, badRequest(codeBadTimeUnit, "The %s must be MILLISECOND or MICROSECOND.", name)
}

// sbeExponents make each mantissa the digits of the number in JSON.
var sbeExponents = sbe.Exponents{PriceExponent: -market.Decimals, QtyExponent: -market.Decimals}

var errTooLarge = errors.New("a price or quantity needs more than 64 bits")

// fixed converts numbers to mantissas with the exponent -8. It keeps the error
// of a number that does not fit, so that a message reads like its fields.
type fixed struct{ err error }

func (f *fixed) price(sym *market.Symbol, ticks int64) int64 { return f.scale(ticks, sym.PxDec) }
func (f *fixed) qty(sym *market.Symbol, units int64) int64   { return f.scale(units, sym.QtyDec) }

func (f *fixed) scale(v int64, dec int) int64 {
	by := unit(dec)
	if v > math.MaxInt64/by || v < -math.MaxInt64/by {
		f.err = errTooLarge
	}
	return v * by
}

// unit returns 10^-dec with the exponent -8.
func unit(dec int) int64 {
	by := int64(1)
	for range market.Decimals - dec {
		by *= 10
	}
	return by
}

// volume converts a sum of quantities, which is not negative.
func (f *fixed) volume(sym *market.Symbol, units int64) sbe.Int128 {
	hi, lo := bits.Mul64(uint64(units), uint64(unit(sym.QtyDec)))
	return sbe.Int128{Hi: int64(hi), Lo: lo}
}

// quote converts a sum of prices × quantities.
func (f *fixed) quote(sym *market.Symbol, s stats.Sum) sbe.Int128 {
	v := s.Fixed(sym.PxDec + sym.QtyDec)
	if v.Hi > math.MaxInt64 {
		f.err = errTooLarge
	}
	return sbe.Int128{Hi: int64(v.Hi), Lo: v.Lo}
}

// notional converts one price × quantity, neither of which is negative.
func (f *fixed) notional(sym *market.Symbol, px, qty int64) int64 {
	hi, lo := bits.Mul64(uint64(px), uint64(qty))
	v := f.quote(sym, stats.Sum{Hi: hi, Lo: lo})
	if v.Hi != 0 || v.Lo > math.MaxInt64 {
		f.err = errTooLarge
	}
	return int64(v.Lo)
}

func (f *fixed) levels(sym *market.Symbol, side []market.Level) []sbe.Level {
	out := make([]sbe.Level, len(side))
	for i, l := range side {
		out[i] = sbe.Level{Price: f.price(sym, l.Px), Qty: f.qty(sym, l.Qty)}
	}
	return out
}

// encode appends m, whose numbers f has converted.
func (f *fixed) encode(dst []byte, m sbe.Message) ([]byte, error) {
	if f.err != nil {
		return dst, f.err
	}
	return m.AppendSBE(dst)
}

// convert returns the SBE form of each item.
func convert[T, M any](f *fixed, items []T, to func(T, *fixed) M) []M {
	out := make([]M, len(items))
	for i, item := range items {
		out[i] = to(item, f)
	}
	return out
}

// when returns v if there is one. A field without a value is null in SBE and
// has a default in JSON.
func when[T any](valid bool, v T) sbe.Opt[T] { return sbe.Opt[T]{Value: v, Valid: valid} }

func sbeTime(ns int64) sbe.Micros { return sbe.Micros(ns / int64(time.Microsecond)) }

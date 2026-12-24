package spot

import (
	"encoding/binary"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"
)

// decoder reads messages of the SBE schema 3:5. Its tables come from the
// official schema and not from internal/sbe, so the two check each other. The
// result is what json.Unmarshal returns for the same answer in JSON with times
// in microseconds.
type decoder struct {
	*testing.T
	b                []byte // what is left of the message
	priceExp, qtyExp int8
}

// field is one value. name is its name in JSON: "" for a value that JSON does
// not have, "[]" for the next element of an array, ".." for a value that stands
// for the whole object, and "a.b" for b in the object a.
type field struct {
	name string
	read func(*decoder) any // returns nil for null
	null any                // how JSON shows null, nil if the field must have a value
}

// layout is a message after its header, or an entry of a group. The header says
// how long the block is. The rest are groups and texts.
type layout struct{ block, rest []field }

// omitted stands for a null that JSON leaves out.
type omitted struct{}

func decodeSBE(t *testing.T, b []byte) any {
	t.Helper()
	d := &decoder{T: t, b: b}
	length, template, schema, version := d.uint(2), d.uint(2), d.uint(2), d.uint(2)
	l, known := layouts[template]
	if !known || schema != 3 || version != 5 {
		t.Fatalf("message %d of schema %d:%d", template, schema, version)
	}
	v := d.body(l, int(length))
	if len(d.b) > 0 {
		t.Fatalf("%d bytes follow message %d", len(d.b), template)
	}
	return v
}

func (d *decoder) body(l layout, length int) any {
	d.Helper()
	object := map[string]any{}
	var value any = object
	put := func(fields []field) {
		for _, f := range fields {
			v := f.read(d)
			if v == nil {
				v = f.null
			}
			if v == nil && f.name != "" {
				d.Fatalf("%s is null", f.name)
			}
			if _, skip := v.(omitted); skip || f.name == "" {
				continue
			}
			switch parent, name, inner := strings.Cut(f.name, "."); {
			case f.name == "..":
				value = v
			case f.name == "[]":
				list, _ := value.([]any)
				value = append(list, v)
			case inner:
				if object[parent] == nil {
					object[parent] = map[string]any{}
				}
				object[parent].(map[string]any)[name] = v
			default:
				object[f.name] = v
			}
		}
	}
	after := len(d.b) - length
	put(l.block)
	if len(d.b) != after {
		d.Fatalf("a block of %d bytes has fields of %d bytes", length, length+after-len(d.b))
	}
	put(l.rest)
	return value
}

func (d *decoder) next(n int) []byte {
	d.Helper()
	if n > len(d.b) {
		d.Fatalf("the message ends %d bytes too early", n-len(d.b))
	}
	b := d.b[:n]
	d.b = d.b[n:]
	return b
}

// uint reads an unsigned number of n bytes.
func (d *decoder) uint(n int) uint64 {
	d.Helper()
	var b [8]byte
	copy(b[:], d.next(n))
	return binary.LittleEndian.Uint64(b[:])
}

// decimal reads a signed mantissa of n bytes and returns it × 10^exp. The lowest
// mantissa is null.
func (d *decoder) decimal(n int, exp int8) any {
	d.Helper()
	b := slices.Clone(d.next(n))
	slices.Reverse(b)
	v, half := new(big.Int).SetBytes(b), new(big.Int).Lsh(big.NewInt(1), uint(8*n-1))
	switch v.Cmp(half) {
	case 0:
		return nil
	case 1:
		v.Sub(v, half.Lsh(half, 1))
	}
	r := new(big.Rat).SetInt(v)
	for range max(exp, -exp) {
		if exp < 0 {
			r.Quo(r, big.NewRat(10, 1))
		} else {
			r.Mul(r, big.NewRat(10, 1))
		}
	}
	s := r.FloatString(8)
	if back, _ := new(big.Rat).SetString(s); back.Cmp(r) != 0 {
		d.Fatalf("%s × 10^%d has more than 8 decimals", v, exp)
	}
	return s
}

// signed reads an integer of n bytes. The lowest one is null.
func signed(n int) func(*decoder) any {
	return func(d *decoder) any {
		d.Helper()
		v := int64(d.uint(n)) << (64 - 8*n) // with the sign in the highest bit
		if v == math.MinInt64 {
			return nil
		}
		v >>= 64 - 8*n
		if v > 1<<53 || v < -1<<53 {
			d.Fatalf("a float64 cannot hold %d", v)
		}
		return float64(v)
	}
}

// uint8Number reads an unsigned byte. The highest one is null.
func uint8Number(d *decoder) any {
	d.Helper()
	if v := d.uint(1); v != 255 {
		return float64(v)
	}
	return nil
}

func percent(d *decoder) any {
	d.Helper()
	v := math.Float32frombits(uint32(d.uint(4)))
	if v != v {
		return nil
	}
	s := strconv.FormatFloat(float64(v), 'f', 3, 32)
	if back, _ := strconv.ParseFloat(s, 32); float32(back) != v {
		d.Fatalf("the percentage %v is not the nearest one to %s", v, s)
	}
	return s
}

func flag(d *decoder) any {
	d.Helper()
	switch v := d.uint(1); v {
	case 0, 1:
		return v == 1
	case 255:
		return nil
	default:
		d.Fatalf("%d is no boolean", v)
		return nil
	}
}

// enum reads a number that stands for a name. The first name has the number 0.
func enum(names ...string) func(*decoder) any {
	return func(d *decoder) any {
		d.Helper()
		v := d.uint(1)
		if v >= uint64(len(names)) || names[v] == "" {
			d.Fatalf("%d is none of %q", v, names)
		}
		return names[v]
	}
}

// set reads n bytes with a bit for each name. It has no order, so the result has
// that of the alphabet.
func set(n int, names ...string) func(*decoder) any {
	return func(d *decoder) any {
		d.Helper()
		bits := d.uint(n)
		if bits>>len(names) != 0 {
			d.Fatalf("the set %b has more than %q", bits, names)
		}
		var in []string
		for i, name := range names {
			if bits>>i&1 == 1 {
				in = append(in, name)
			}
		}
		slices.Sort(in)
		out := []any{}
		for _, name := range in {
			out = append(out, name)
		}
		return out
	}
}

// varText reads a text behind its length, which has n bytes.
func varText(n int) func(*decoder) any {
	return func(d *decoder) any {
		d.Helper()
		b := d.next(int(d.uint(n)))
		if !utf8.Valid(b) {
			d.Fatalf("%q is not UTF-8", b)
		}
		return string(b)
	}
}

// nested reads a message behind its length, which has n bytes. A length of 0 is
// null.
func nested(n int) func(*decoder) any {
	return func(d *decoder) any {
		d.Helper()
		b := d.next(int(d.uint(n)))
		if len(b) == 0 {
			return nil
		}
		return decodeSBE(d.T, b)
	}
}

func entries(l layout) func(*decoder) any { return entriesOf(4, l) }

// entriesOf reads the entries behind their number, which has size bytes.
func entriesOf(size int, l layout) func(*decoder) any {
	return func(d *decoder) any {
		d.Helper()
		length, n := int(d.uint(2)), d.uint(size)
		out := []any{}
		for range n {
			out = append(out, d.body(l, length))
		}
		return out
	}
}

// layouts has the messages by their template ID. An initializer would refer to
// itself, because a message can be in a message.
var layouts map[uint64]layout

func init() {
	const zero = "0.00000000"
	var (
		integer  = signed(8) // also IDs and times
		price    = func(d *decoder) any { return d.decimal(8, d.priceExp) }
		qty      = func(d *decoder) any { return d.decimal(8, d.qtyExp) }
		price128 = func(d *decoder) any { return d.decimal(16, d.priceExp) }
		qty128   = func(d *decoder) any { return d.decimal(16, d.qtyExp) }
	)
	alike := func(read func(*decoder) any, null any, names ...string) (out []field) {
		for _, name := range names {
			out = append(out, field{name, read, null})
		}
		return out
	}
	priceExp := []field{{"", func(d *decoder) any { d.priceExp = int8(d.uint(1)); return nil }, nil}}
	qtyExp := []field{{"", func(d *decoder) any { d.qtyExp = int8(d.uint(1)); return nil }, nil}}
	exponents := slices.Concat(priceExp, qtyExp)
	filter := func(name string) []field {
		return []field{{"filterType", func(*decoder) any { return name }, nil}} // not on the wire
	}

	level := layout{block: []field{{"[]", price, nil}, {"[]", qty, nil}}}
	trade := layout{block: slices.Concat(
		[]field{{"id", integer, nil}, {"price", price, nil}, {"qty", qty, nil}, {"quoteQty", price, nil}, {"time", integer, nil}},
		alike(flag, nil, "isBuyerMaker", "isBestMatch"),
	)}
	aggTrade := layout{block: slices.Concat(
		[]field{{"a", integer, nil}, {"p", price, nil}, {"q", qty, nil}},
		alike(integer, nil, "f", "l", "T"), alike(flag, nil, "m", "M"),
	)}
	kline := layout{block: slices.Concat(
		[]field{{"[]", integer, nil}}, alike(price, nil, "[]", "[]", "[]", "[]"),
		[]field{{"[]", qty128, nil}, {"[]", integer, nil}, {"[]", price128, nil}, {"[]", integer, nil}, {"[]", qty128, nil}, {"[]", price128, nil}},
	)}

	change := []field{{"priceChange", price, zero}, {"priceChangePercent", percent, "0.000"}, {"weightedAvgPrice", price, zero}}
	best := []field{{"bidPrice", price, zero}, {"bidQty", qty, nil}, {"askPrice", price, zero}, {"askQty", qty, nil}}
	prices := alike(price, zero, "openPrice", "highPrice", "lowPrice")
	window := []field{
		{"volume", qty128, nil}, {"quoteVolume", price128, nil}, {"openTime", integer, nil}, {"closeTime", integer, nil},
		{"firstId", integer, -1.0}, {"lastId", integer, -1.0}, {"count", integer, nil},
	}
	day := slices.Concat(exponents, change, alike(price, zero, "prevClosePrice", "lastPrice"), alike(qty128, nil, "lastQty"), best, prices, window)
	full := slices.Concat(exponents, change, prices, alike(price, zero, "lastPrice"), window)
	mini := slices.Concat(exponents, prices, alike(price, zero, "lastPrice"), window)
	last := slices.Concat(priceExp, alike(price, zero, "price"))
	book := slices.Concat(exponents, best)
	one := func(block []field) layout { return layout{block, alike(varText(1), nil, "symbol")} }
	all := func(block []field) layout { return layout{rest: alike(entries(one(block)), nil, "..")} }

	rateLimit := layout{block: []field{
		{"rateLimitType", enum("RAW_REQUESTS", "CONNECTIONS", "REQUEST_WEIGHT", "ORDERS"), nil},
		{"interval", enum("SECOND", "MINUTE", "HOUR", "DAY"), nil}, {"intervalNum", uint8Number, nil}, {"limit", integer, nil},
	}}
	usage := layout{block: slices.Concat(rateLimit.block, alike(integer, nil, "count"))}
	filters := entries(layout{rest: alike(nested(1), nil, "..")})
	texts := entries(layout{rest: alike(varText(1), nil, "..")})
	symbol := layout{
		slices.Concat(
			[]field{{"status", enum("TRADING", "END_OF_DAY", "HALT", "BREAK", "CANCEL_ONLY"), nil}},
			alike(uint8Number, nil, "baseAssetPrecision", "quoteAssetPrecision", "baseCommissionPrecision", "quoteCommissionPrecision"),
			[]field{{"orderTypes", set(2, "MARKET", "LIMIT", "STOP_LOSS", "STOP_LOSS_LIMIT", "TAKE_PROFIT", "TAKE_PROFIT_LIMIT", "LIMIT_MAKER"), nil}},
			alike(flag, nil, "icebergAllowed", "ocoAllowed", "otoAllowed", "quoteOrderQtyMarketAllowed", "allowTrailingStop",
				"cancelReplaceAllowed", "amendAllowed", "isSpotTradingAllowed", "isMarginTradingAllowed"),
			[]field{
				{"defaultSelfTradePreventionMode", enum("", "NONE", "EXPIRE_TAKER", "EXPIRE_MAKER", "EXPIRE_BOTH", "DECREMENT", "TRANSFER"), nil},
				{"allowedSelfTradePreventionModes", set(1, "NONE", "EXPIRE_TAKER", "EXPIRE_MAKER", "EXPIRE_BOTH", "DECREMENT", "TRANSFER"), nil},
				{"pegInstructionsAllowed", flag, omitted{}},
			},
		),
		slices.Concat(
			[]field{{"filters", filters, nil}, {"permissionSets", entries(layout{rest: alike(texts, nil, "..")}), nil}},
			alike(varText(1), nil, "symbol", "baseAsset", "quoteAsset"),
		),
	}
	sors := func(d *decoder) any {
		list := entries(layout{rest: []field{{"symbols", texts, nil}, {"baseAsset", varText(1), nil}}})(d)
		if len(list.([]any)) == 0 {
			return nil
		}
		return list
	}

	layouts = map[uint64]layout{
		1: {block: slices.Concat(filter("PRICE_FILTER"), priceExp, alike(price, nil, "minPrice", "maxPrice", "tickSize"))},
		4: {block: slices.Concat(filter("LOT_SIZE"), qtyExp, alike(qty, nil, "minQty", "maxQty", "stepSize"))},
		6: {block: slices.Concat(filter("NOTIONAL"), priceExp, []field{
			{"minNotional", price, nil}, {"applyMinToMarket", flag, nil}, {"maxNotional", price, nil}, {"applyMaxToMarket", flag, nil},
			{"avgPriceMins", signed(4), nil},
		})},

		50: {
			[]field{{"", flag, nil}, {"status", func(d *decoder) any { return float64(d.uint(2)) }, nil}},
			[]field{{"rateLimits", entriesOf(2, usage), nil}, {"id", varText(1), nil}, {"result", nested(4), nil}},
		},
		100: {
			[]field{{"code", signed(2), nil}, {"data.serverTime", integer, omitted{}}, {"data.retryAfter", integer, omitted{}}},
			[]field{{"msg", varText(2), nil}, {"data", nested(4), omitted{}}},
		},
		101: {},
		102: {block: alike(integer, nil, "serverTime")},
		103: {rest: []field{
			{"rateLimits", entries(rateLimit), nil}, {"exchangeFilters", filters, nil}, {"symbols", entries(symbol), nil}, {"sors", sors, omitted{}},
		}},

		200: {slices.Concat(alike(integer, nil, "lastUpdateId"), exponents), alike(entries(level), nil, "bids", "asks")},
		201: {exponents, alike(entries(trade), nil, "..")},
		202: {exponents, alike(entries(aggTrade), nil, "..")},
		203: {exponents, alike(entries(kline), nil, "..")},
		204: {block: slices.Concat(alike(integer, nil, "mins"), last, alike(integer, -1.0, "closeTime"))},
		205: one(day), 206: all(day), 207: one(mini), 208: all(mini),
		209: one(last), 210: all(last), 211: one(book), 212: all(book),
		213: one(full), 214: all(full), 215: one(mini), 216: all(mini),
	}
}

package sbe_test

import (
	"bufio"
	"encoding/hex"
	"encoding/json"
	"math"
	"math/big"
	"math/rand/v2"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/JayChoi1736/liquiflow/internal/sbe"
)

var (
	responses = []sbe.Message{
		sbe.ErrorResponse{}, sbe.PingResponse{}, sbe.ServerTimeResponse{}, sbe.ExchangeInfoResponse{},
		sbe.DepthResponse{}, sbe.TradesResponse{}, sbe.AggTradesResponse{}, sbe.KlinesResponse{},
		sbe.AveragePriceResponse{},
		sbe.Ticker24hSymbolFullResponse{}, sbe.Ticker24hFullResponse{},
		sbe.Ticker24hSymbolMiniResponse{}, sbe.Ticker24hMiniResponse{},
		sbe.PriceTickerSymbolResponse{}, sbe.PriceTickerResponse{},
		sbe.BookTickerSymbolResponse{}, sbe.BookTickerResponse{},
		sbe.TickerSymbolFullResponse{}, sbe.TickerFullResponse{},
		sbe.TickerSymbolMiniResponse{}, sbe.TickerMiniResponse{},
	}
	filters      = []sbe.Message{sbe.PriceFilter{}, sbe.LotSizeFilter{}, sbe.NotionalFilter{}}
	messageTypes = slices.Concat(responses, filters, []sbe.Message{
		sbe.WebSocketResponse{}, sbe.ServerShutdownEvent{},
		sbe.TradesStreamEvent{}, sbe.BestBidAskStreamEvent{},
		sbe.DepthSnapshotStreamEvent{}, sbe.DepthDiffStreamEvent{},
	})
)

// constant pairs a name of the schema with our value.
type constant struct {
	Type, Name string
	Value      any
}

var constants = []constant{
	{"rateLimitType", "RawRequests", sbe.RateLimitRawRequests},
	{"rateLimitType", "Connections", sbe.RateLimitConnections},
	{"rateLimitType", "RequestWeight", sbe.RateLimitRequestWeight},
	{"rateLimitType", "Orders", sbe.RateLimitOrders},
	{"rateLimitInterval", "Second", sbe.IntervalSecond},
	{"rateLimitInterval", "Minute", sbe.IntervalMinute},
	{"rateLimitInterval", "Hour", sbe.IntervalHour},
	{"rateLimitInterval", "Day", sbe.IntervalDay},
	{"symbolStatus", "Trading", sbe.StatusTrading},
	{"symbolStatus", "EndOfDay", sbe.StatusEndOfDay},
	{"symbolStatus", "Halt", sbe.StatusHalt},
	{"symbolStatus", "Break", sbe.StatusBreak},
	{"symbolStatus", "CancelOnly", sbe.StatusCancelOnly},
	{"orderTypes", "Market", sbe.OrderTypeMarket},
	{"orderTypes", "Limit", sbe.OrderTypeLimit},
	{"orderTypes", "StopLoss", sbe.OrderTypeStopLoss},
	{"orderTypes", "StopLossLimit", sbe.OrderTypeStopLossLimit},
	{"orderTypes", "TakeProfit", sbe.OrderTypeTakeProfit},
	{"orderTypes", "TakeProfitLimit", sbe.OrderTypeTakeProfitLimit},
	{"orderTypes", "LimitMaker", sbe.OrderTypeLimitMaker},
	{"selfTradePreventionMode", "None", sbe.SelfTradePreventionNone},
	{"allowedSelfTradePreventionModes", "None", sbe.AllowSelfTradePreventionNone},
}

// TestWriteSamples writes the input of scripts/sbe_check.py to $SBE_SAMPLES: the
// constants, and messages of each type with random and special values. A message
// comes with its bytes and with the values that went in. The values are read from
// the Go fields by reflection, not from the encoder.
func TestWriteSamples(t *testing.T) {
	path := os.Getenv("SBE_SAMPLES")
	if path == "" {
		t.Skip("scripts/sbe_conformance.sh sets SBE_SAMPLES")
	}
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	out := bufio.NewWriter(file)
	enc := json.NewEncoder(out)
	write := func(v any) {
		if err := enc.Encode(v); err != nil {
			t.Fatal(err)
		}
	}

	for _, c := range constants {
		write(map[string]any{"constant": c})
	}
	f := filler{t, rand.New(rand.NewPCG(1, 2))}
	for _, typ := range messageTypes {
		for range 200 {
			m := f.message(typ)
			b, err := m.AppendSBE(nil)
			if err != nil {
				t.Fatalf("%T: %v", m, err)
			}
			write(map[string]any{"hex": hex.EncodeToString(b), "want": describe(reflect.ValueOf(&m).Elem())})
		}
	}
	if err := out.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
}

type filler struct {
	t *testing.T
	r *rand.Rand
}

func (f filler) message(typ sbe.Message) sbe.Message {
	p := reflect.New(reflect.TypeOf(typ)).Elem()
	f.fill(p, "")
	return p.Interface().(sbe.Message)
}

func (f filler) oneOf(types []sbe.Message) reflect.Value {
	return reflect.ValueOf(f.message(types[f.r.IntN(len(types))]))
}

func (f filler) flip() bool { return f.r.IntN(2) == 0 }

// between returns one of the limits in one of three calls.
func (f filler) between(low, high int64) int64 {
	switch f.r.IntN(6) {
	case 0:
		return low
	case 1:
		return high
	}
	n := f.r.Int64N(high)
	if low < 0 && f.flip() {
		return -n
	}
	return n
}

// fill sets v, the field with this name, to a value that the schema allows. The
// lowest value of a signed type and the highest of an unsigned one mean null.
func (f filler) fill(v reflect.Value, name string) {
	switch v.Type() {
	case reflect.TypeFor[sbe.Int128]():
		n := sbe.Int128{Hi: f.between(-math.MaxInt64, math.MaxInt64), Lo: f.r.Uint64()}
		switch f.r.IntN(6) {
		case 0:
			n = sbe.Int128{Hi: math.MinInt64, Lo: 1}
		case 1:
			n = sbe.Int128{Hi: math.MaxInt64, Lo: math.MaxUint64}
		}
		v.Set(reflect.ValueOf(n))
		return
	case reflect.TypeFor[sbe.Message]():
		v.Set(f.oneOf(responses))
		return
	case reflect.TypeFor[sbe.Filter]():
		v.Set(f.oneOf(filters))
		return
	case reflect.TypeFor[sbe.OrderTypes](), reflect.TypeFor[sbe.SelfTradePreventionModes]():
		var set uint64
		for _, member := range constantsOf(v.Type()) {
			if f.flip() {
				set |= member
			}
		}
		v.SetUint(set)
		return
	}
	if values := constantsOf(v.Type()); values != nil {
		v.SetUint(values[f.r.IntN(len(values))])
		return
	}

	switch v.Kind() {
	case reflect.Bool:
		v.SetBool(f.flip())
	case reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		highest := int64(1)<<(v.Type().Bits()-1) - 1
		v.SetInt(f.between(-highest, highest))
	case reflect.Uint8, reflect.Uint16:
		v.SetUint(uint64(f.between(0, 1<<v.Type().Bits()-2)))
	case reflect.Float32:
		switch f.r.IntN(6) {
		case 0:
			v.SetFloat(-math.MaxFloat32)
		case 1:
			v.SetFloat(math.MaxFloat32)
		default:
			v.SetFloat(f.r.NormFloat64() * 100)
		}
	case reflect.String:
		longest := 254
		if name == "Msg" {
			longest = 65534
		}
		n := [...]int{0, longest, f.r.IntN(12)}[f.r.IntN(3)]
		s := strings.Repeat("x", n)
		if n > 1 {
			s = s[2:] + "é"
		}
		v.SetString(s)
	case reflect.Slice:
		n := f.r.IntN(4)
		v.Set(reflect.MakeSlice(v.Type(), n, n))
		for i := range n {
			f.fill(v.Index(i), "")
		}
	case reflect.Struct:
		for i := range v.NumField() {
			f.fill(v.Field(i), v.Type().Field(i).Name)
		}
	default:
		f.t.Fatalf("no sample values for %s", v.Type())
	}
}

func constantsOf(t reflect.Type) (values []uint64) {
	for _, c := range constants {
		if v := reflect.ValueOf(c.Value); v.Type() == t {
			values = append(values, v.Uint())
		}
	}
	return values
}

// describe returns v as data for JSON, under the names of the Go fields.
func describe(v reflect.Value) any {
	if n, ok := v.Interface().(sbe.Int128); ok {
		hi := new(big.Int).Lsh(big.NewInt(n.Hi), 64)
		return hi.Add(hi, new(big.Int).SetUint64(n.Lo))
	}
	switch v.Kind() {
	case reflect.Interface:
		m := v.Elem()
		return map[string]any{"message": m.Type().Name(), "fields": describe(m)}
	case reflect.Slice:
		list := make([]any, v.Len())
		for i := range list {
			list[i] = describe(v.Index(i))
		}
		return list
	case reflect.Struct:
		if valid := v.FieldByName("Valid"); valid.IsValid() {
			if !valid.Bool() {
				return nil
			}
			return describe(v.FieldByName("Value"))
		}
		fields := map[string]any{}
		addFields(fields, v)
		return fields
	case reflect.Float32:
		return v.Float()
	}
	return v.Interface()
}

func addFields(fields map[string]any, v reflect.Value) {
	for i := range v.NumField() {
		if f := v.Type().Field(i); f.Anonymous {
			addFields(fields, v.Field(i))
		} else {
			fields[f.Name] = describe(v.Field(i))
		}
	}
}

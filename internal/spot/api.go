// Package spot serves the spot market data API over HTTP and WebSocket. Its
// paths, parameters, field names, control messages and error codes are those of
// rest-api.md, web-socket-api.md and web-socket-streams.md in
// https://github.com/binance/binance-spot-api-docs. The data is that of
// internal/market and never comes from Binance. The design is in
// docs/spot-api-architecture.md.
package spot

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/netip"
	"slices"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/budget"
	"github.com/JayChoi1736/liquiflow/internal/fanout"
	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/sbe"
	"github.com/JayChoi1736/liquiflow/internal/stats"
)

// DefaultWeightLimit is the documented request weight of a client per minute.
const DefaultWeightLimit = 6000

// answerTimeout is the documented time limit of a request. An answer about
// older trades can need several queries to ClickHouse.
const answerTimeout = 10 * time.Second

// Options are the limits of the API.
type Options struct {
	WeightLimit    int              // per client IP and minute, 0 for none
	TrustedProxies []netip.Prefix   // whose X-Forwarded-For header is believed
	Memory         *budget.Bytes    // replies that clients have not read yet
	Registry       *fanout.Registry // the connections of the WebSocket API
}

// API answers requests from the state of one gateway.
type API struct {
	market  *market.State
	stats   *stats.Stats
	opts    Options
	weights weights
	warned  atomic.Int64 // the minute of the last warning about ClickHouse
}

// New returns the API for the state m and the values s that follow it.
func New(m *market.State, s *stats.Stats, o Options) *API {
	return &API{market: m, stats: s, opts: o, weights: weights{limit: o.WeightLimit}}
}

// Result is an answer in both of its forms, which have the same values.
type Result interface {
	// AppendJSON appends the answer. Its times are in milliseconds or in
	// microseconds.
	AppendJSON(dst []byte, microseconds bool) []byte
	sbe.Message
}

// method is one kind of request. plan checks the parameters and returns what
// the request costs, also if they are wrong, and how to answer it.
type method struct {
	params []string
	plan   func(*API, *params) (weight int, answer answer)
}

type answer func(context.Context) (Result, error)

func (a *API) plan(m method, values map[string]string) (int, answer, error) {
	p := &params{values: values}
	p.only(m.params)
	weight, answer := m.plan(a, p)
	if p.err != nil {
		return weight, nil, p.err
	}
	return weight, func(ctx context.Context) (Result, error) {
		ctx, cancel := context.WithTimeout(ctx, answerTimeout)
		defer cancel()
		result, err := answer(ctx)
		// The client only gets a 503. Trades that are missing without a
		// further reason are normal on a gateway without ClickHouse.
		if errors.Is(err, market.ErrTrades) && err != market.ErrTrades && !errors.Is(err, context.Canceled) {
			if minute := time.Now().Unix() / 60; a.warned.Swap(minute) != minute {
				slog.Warn("ClickHouse did not supply older trades for the spot API", "err", err)
			}
		}
		return result, err
	}, nil
}

// find returns the symbols that sel names, in the order of the engine. Every
// answer about the market begins here, because the data must first be as new as
// what the client can have seen on another gateway.
func (a *API) find(ctx context.Context, sel selection) ([]*market.Symbol, error) {
	if err := a.market.Sync(ctx); err != nil {
		return nil, err
	}
	all := a.market.Symbols()
	found := all
	if sel.names != nil {
		found = slices.DeleteFunc(all, func(s *market.Symbol) bool { return !slices.Contains(sel.names, s.Name) })
		if len(found) < len(sel.names) {
			return nil, badRequest(codeBadSymbol, "No symbol has this name.")
		}
	}
	if sel.status != "" && sel.status != trading {
		if sel.single {
			return nil, badRequest(codeStatusMismatch, "The status of the symbol is not %s.", sel.status)
		}
		return nil, nil
	}
	return found, nil
}

// one answers about the symbol that the request has named with the parameter
// symbol.
func (a *API) one(sel selection, get func(context.Context, *market.Symbol) (Result, error)) answer {
	return func(ctx context.Context) (Result, error) {
		symbols, err := a.find(ctx, sel)
		if err != nil {
			return nil, err
		}
		return get(ctx, symbols[0])
	}
}

// each answers like one, or about several symbols if the request has not used
// the parameter symbol. group is the SBE message for that.
func each[T Result](a *API, sel selection, group group[T], get func(context.Context, *market.Symbol) (T, error)) answer {
	if sel.single {
		return a.one(sel, func(ctx context.Context, sym *market.Symbol) (Result, error) { return get(ctx, sym) })
	}
	return func(ctx context.Context) (Result, error) {
		symbols, err := a.find(ctx, sel)
		if err != nil {
			return nil, err
		}
		items := make([]T, len(symbols))
		for i, sym := range symbols {
			if items[i], err = get(ctx, sym); err != nil {
				return nil, err
			}
		}
		return several[T]{items, group}, nil
	}
}

// group returns the message that has all items in one group.
type group[T any] func(f *fixed, items []T) sbe.Message

// several is an array in JSON.
type several[T Result] struct {
	items []T
	group group[T]
}

func (r several[T]) AppendSBE(dst []byte) ([]byte, error) {
	var f fixed
	return f.encode(dst, r.group(&f, r.items))
}

func (r several[T]) AppendJSON(dst []byte, microseconds bool) []byte {
	dst = append(dst, '[')
	for i, item := range r.items {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = item.AppendJSON(dst, microseconds)
	}
	return append(dst, ']')
}

// appendTime appends the Unix time ns, which is in nanoseconds.
func appendTime(dst []byte, ns int64, microseconds bool) []byte {
	if microseconds {
		return strconv.AppendInt(dst, ns/int64(time.Microsecond), 10)
	}
	return strconv.AppendInt(dst, ns/int64(time.Millisecond), 10)
}

func appendString(dst []byte, s string) []byte {
	quoted, _ := json.Marshal(s)
	return append(dst, quoted...)
}

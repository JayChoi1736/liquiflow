package spot

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/market"
	"github.com/JayChoi1736/liquiflow/internal/sbe"
)

type pong struct{}

func (pong) AppendJSON(dst []byte, _ bool) []byte { return append(dst, "{}"...) }
func (pong) AppendSBE(dst []byte) ([]byte, error) { return sbe.PingResponse{}.AppendSBE(dst) }

func (a *API) ping(*params) (int, answer) {
	return 1, func(context.Context) (Result, error) { return pong{}, a.market.Err() }
}

type serverTime int64 // Unix time in nanoseconds

func (r serverTime) AppendJSON(dst []byte, microseconds bool) []byte {
	dst = append(dst, `{"serverTime":`...)
	dst = appendTime(dst, int64(r), microseconds)
	return append(dst, '}')
}

func (r serverTime) AppendSBE(dst []byte) ([]byte, error) {
	return sbe.ServerTimeResponse{ServerTime: sbeTime(int64(r))}.AppendSBE(dst)
}

func (a *API) time(*params) (int, answer) {
	return 1, func(context.Context) (Result, error) { return serverTime(time.Now().UnixNano()), a.market.Err() }
}

func (a *API) exchangeInfo(p *params) (int, answer) {
	sel := p.symbols()
	if sel.names != nil && (sel.status != "" || p.has("permissions")) {
		p.fail(badRequest(codeBadCombination, "Use permissions and symbolStatus only without symbol and symbols."))
	}
	spot := p.permissions()
	sets := p.enum("showPermissionSets", codeBadParam, "true", "false") != "false"
	return 20, func(ctx context.Context) (Result, error) {
		symbols, err := a.find(ctx, sel)
		if err != nil {
			return nil, err
		}
		if !spot {
			symbols = nil
		}
		return exchangeInfo{a.opts.WeightLimit, symbols, sets}, nil
	}
}

// Every symbol of liquiflow has this permission and no other one.
const spotPermission = "SPOT"

// permissions reads a permission or a list of them, and reports whether it has
// the one of liquiflow's symbols.
func (p *params) permissions() (spot bool) {
	v := p.values["permissions"]
	if v == "" {
		return true
	}
	list := []string{v}
	if v[0] == '[' {
		list = p.list("permissions")
	}
	for _, permission := range list {
		if !knownPermissions[permission] {
			p.fail(badRequest(codeBadParam, "The parameter permissions has an unknown value."))
		}
		spot = spot || permission == spotPermission
	}
	return spot
}

var knownPermissions = func() map[string]bool {
	known := map[string]bool{spotPermission: true, "MARGIN": true, "LEVERAGED": true}
	for i := 2; i <= 25; i++ {
		known[fmt.Sprintf("TRD_GRP_%03d", i)] = true
	}
	return known
}()

type exchangeInfo struct {
	weightLimit int
	symbols     []*market.Symbol
	sets        bool // fill permissionSets
}

type rateLimit struct {
	RateLimitType string `json:"rateLimitType"`
	Interval      string `json:"interval"`
	IntervalNum   int    `json:"intervalNum"`
	Limit         int    `json:"limit"`
}

type symbolInfo struct {
	Symbol                          string     `json:"symbol"`
	Status                          string     `json:"status"`
	BaseAsset                       string     `json:"baseAsset"`
	BaseAssetPrecision              int        `json:"baseAssetPrecision"`
	QuoteAsset                      string     `json:"quoteAsset"`
	QuotePrecision                  int        `json:"quotePrecision"`
	QuoteAssetPrecision             int        `json:"quoteAssetPrecision"`
	BaseCommissionPrecision         int        `json:"baseCommissionPrecision"`
	QuoteCommissionPrecision        int        `json:"quoteCommissionPrecision"`
	OrderTypes                      []string   `json:"orderTypes"`
	IcebergAllowed                  bool       `json:"icebergAllowed"`
	OCOAllowed                      bool       `json:"ocoAllowed"`
	OTOAllowed                      bool       `json:"otoAllowed"`
	OPOAllowed                      bool       `json:"opoAllowed"`
	QuoteOrderQtyMarketAllowed      bool       `json:"quoteOrderQtyMarketAllowed"`
	AllowTrailingStop               bool       `json:"allowTrailingStop"`
	CancelReplaceAllowed            bool       `json:"cancelReplaceAllowed"`
	AmendAllowed                    bool       `json:"amendAllowed"`
	PegInstructionsAllowed          bool       `json:"pegInstructionsAllowed"`
	MarketQuoteNotionalLimitAllowed bool       `json:"marketQuoteNotionalLimitAllowed"`
	LimitQuoteNotionalLimitAllowed  bool       `json:"limitQuoteNotionalLimitAllowed"`
	IsSpotTradingAllowed            bool       `json:"isSpotTradingAllowed"`
	IsMarginTradingAllowed          bool       `json:"isMarginTradingAllowed"`
	Filters                         []any      `json:"filters"`
	Permissions                     []string   `json:"permissions"`
	PermissionSets                  [][]string `json:"permissionSets"`
	DefaultSelfTradePreventionMode  string     `json:"defaultSelfTradePreventionMode"`
	AllowedSelfTradePreventionModes []string   `json:"allowedSelfTradePreventionModes"`
}

type priceFilter struct {
	FilterType string `json:"filterType"`
	MinPrice   string `json:"minPrice"`
	MaxPrice   string `json:"maxPrice"`
	TickSize   string `json:"tickSize"`
}

type lotSize struct {
	FilterType string `json:"filterType"`
	MinQty     string `json:"minQty"`
	MaxQty     string `json:"maxQty"`
	StepSize   string `json:"stepSize"`
}

type notional struct {
	FilterType       string `json:"filterType"`
	MinNotional      string `json:"minNotional"`
	ApplyMinToMarket bool   `json:"applyMinToMarket"`
	MaxNotional      string `json:"maxNotional"`
	ApplyMaxToMarket bool   `json:"applyMaxToMarket"`
	AvgPriceMins     int    `json:"avgPriceMins"`
}

func (r exchangeInfo) AppendJSON(dst []byte, microseconds bool) []byte {
	info := struct {
		Timezone        string          `json:"timezone"`
		ServerTime      json.RawMessage `json:"serverTime"`
		RateLimits      []rateLimit     `json:"rateLimits"`
		ExchangeFilters []any           `json:"exchangeFilters"`
		Symbols         []symbolInfo    `json:"symbols"`
	}{
		Timezone: "UTC", ServerTime: appendTime(nil, time.Now().UnixNano(), microseconds),
		RateLimits: []rateLimit{}, ExchangeFilters: []any{}, Symbols: []symbolInfo{},
	}
	if r.weightLimit > 0 {
		info.RateLimits = append(info.RateLimits, rateLimit{"REQUEST_WEIGHT", "MINUTE", 1, r.weightLimit})
	}
	for _, sym := range r.symbols {
		info.Symbols = append(info.Symbols, describe(sym, r.sets))
	}
	body, _ := json.Marshal(info)
	return append(dst, body...)
}

func (r exchangeInfo) AppendSBE(dst []byte) ([]byte, error) {
	var f fixed
	info := sbe.ExchangeInfoResponse{Symbols: convert(&f, r.symbols, r.symbol)}
	if r.weightLimit > 0 {
		info.RateLimits = []sbe.RateLimit{{
			RateLimitType: sbe.RateLimitRequestWeight, Interval: sbe.IntervalMinute, IntervalNum: 1, RateLimit: int64(r.weightLimit),
		}}
	}
	return f.encode(dst, info)
}

// describe says what the engine does with the symbol. It matches limit and
// market orders of the simulator and has none of the optional order features.
func describe(sym *market.Symbol, sets bool) symbolInfo {
	info := symbolInfo{
		Symbol: sym.Name, Status: trading, BaseAsset: sym.Base, QuoteAsset: sym.Quote,
		BaseAssetPrecision: market.Decimals, QuotePrecision: market.Decimals, QuoteAssetPrecision: market.Decimals,
		BaseCommissionPrecision: market.Decimals, QuoteCommissionPrecision: market.Decimals,
		OrderTypes:           []string{"LIMIT", "MARKET"},
		IsSpotTradingAllowed: true,
		Filters:              filtersJSON(sym),
		Permissions:          []string{}, PermissionSets: [][]string{},
		DefaultSelfTradePreventionMode: "NONE", AllowedSelfTradePreventionModes: []string{"NONE"},
	}
	if sets {
		info.PermissionSets = append(info.PermissionSets, []string{spotPermission})
	}
	return info
}

// symbol says the same as describe.
func (r exchangeInfo) symbol(sym *market.Symbol, f *fixed) sbe.SymbolInfo {
	price, lot, value := filters(f, sym)
	info := sbe.SymbolInfo{
		Symbol: sym.Name, Status: sbe.StatusTrading, BaseAsset: sym.Base, QuoteAsset: sym.Quote,
		BaseAssetPrecision: market.Decimals, QuoteAssetPrecision: market.Decimals,
		BaseCommissionPrecision: market.Decimals, QuoteCommissionPrecision: market.Decimals,
		OrderTypes:             sbe.OrderTypeLimit | sbe.OrderTypeMarket,
		IsSpotTradingAllowed:   true,
		PegInstructionsAllowed: sbe.Some(false),
		Filters:                []sbe.Filter{price, lot, value},
	}
	if r.sets {
		info.PermissionSets = [][]string{{spotPermission}}
	}
	return info
}

// filters returns the rules for prices and quantities. The engine has no upper
// limits. A maximum price of 0 says so. The other two filters have no such
// value, so they show the largest number that 64 bits hold with 8 decimals.
func filters(f *fixed, sym *market.Symbol) (price sbe.PriceFilter, lot sbe.LotSizeFilter, value sbe.NotionalFilter) {
	maxQty := math.MaxInt64 / unit(sym.QtyDec)
	if sym.QtyStep > 0 {
		maxQty -= maxQty % sym.QtyStep
	}
	price = sbe.PriceFilter{
		PriceExponent: sbeExponents.PriceExponent, MinPrice: f.price(sym, sym.MinPx), TickSize: f.price(sym, sym.PxStep),
	}
	lot = sbe.LotSizeFilter{
		QtyExponent: sbeExponents.QtyExponent, MinQty: f.qty(sym, sym.MinQty), MaxQty: f.qty(sym, maxQty), StepSize: f.qty(sym, sym.QtyStep),
	}
	value = sbe.NotionalFilter{
		PriceExponent: sbeExponents.PriceExponent, MinNotional: f.notional(sym, sym.MinPx, sym.MinQty), MaxNotional: math.MaxInt64,
	}
	return price, lot, value
}

func filtersJSON(sym *market.Symbol) []any {
	price, lot, value := filters(new(fixed), sym)
	text := func(v int64) string { return string(market.AppendDecimal(nil, v, market.Decimals)) }
	return []any{
		priceFilter{"PRICE_FILTER", text(price.MinPrice), text(price.MaxPrice), text(price.TickSize)},
		lotSize{"LOT_SIZE", text(lot.MinQty), text(lot.MaxQty), text(lot.StepSize)},
		notional{
			"NOTIONAL", text(value.MinNotional), value.ApplyMinToMarket,
			text(value.MaxNotional), value.ApplyMaxToMarket, int(value.AvgPriceMins),
		},
	}
}

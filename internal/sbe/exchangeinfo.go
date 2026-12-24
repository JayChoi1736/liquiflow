package sbe

// ExchangeInfoResponse answers exchangeInfo.
type ExchangeInfoResponse struct {
	RateLimits []RateLimit
	Symbols    []SymbolInfo
}

// SymbolInfo describes one symbol.
type SymbolInfo struct {
	Status                          SymbolStatus
	BaseAssetPrecision              uint8
	QuoteAssetPrecision             uint8
	BaseCommissionPrecision         uint8
	QuoteCommissionPrecision        uint8
	OrderTypes                      OrderTypes
	IcebergAllowed                  bool
	OCOAllowed                      bool
	OTOAllowed                      bool
	QuoteOrderQtyMarketAllowed      bool
	AllowTrailingStop               bool
	CancelReplaceAllowed            bool
	AmendAllowed                    bool
	IsSpotTradingAllowed            bool
	IsMarginTradingAllowed          bool
	DefaultSelfTradePreventionMode  SelfTradePreventionMode
	AllowedSelfTradePreventionModes SelfTradePreventionModes
	PegInstructionsAllowed          Opt[bool]
	Filters                         []Filter
	PermissionSets                  [][]string
	Symbol, BaseAsset, QuoteAsset   string
}

// SymbolStatus is the enum symbolStatus.
type SymbolStatus uint8

// Values of SymbolStatus.
const (
	StatusTrading SymbolStatus = iota
	StatusEndOfDay
	StatusHalt
	StatusBreak
	StatusCancelOnly
)

// OrderTypes is the set orderTypes.
type OrderTypes uint16

// Members of OrderTypes.
const (
	OrderTypeMarket OrderTypes = 1 << iota
	OrderTypeLimit
	OrderTypeStopLoss
	OrderTypeStopLossLimit
	OrderTypeTakeProfit
	OrderTypeTakeProfitLimit
	OrderTypeLimitMaker
)

// SelfTradePreventionMode is the enum selfTradePreventionMode. liquiflow has no
// self-trade prevention, so only NONE has a name here.
type SelfTradePreventionMode uint8

// SelfTradePreventionModes is the set allowedSelfTradePreventionModes. NONE has
// another number in it than in the enum.
type SelfTradePreventionModes uint8

// NONE as the default mode and as a member of the allowed modes.
const (
	SelfTradePreventionNone      SelfTradePreventionMode  = 1
	AllowSelfTradePreventionNone SelfTradePreventionModes = 1 << 0
)

// AppendSBE implements Message.
func (m ExchangeInfoResponse) AppendSBE(dst []byte) ([]byte, error) {
	w := newSpot(dst, 103, 0)
	w.group(11, len(m.RateLimits))
	for _, l := range m.RateLimits {
		w.rateLimit(l)
	}
	w.group(0, 0) // exchangeFilters
	w.group(19, len(m.Symbols))
	for i := range m.Symbols {
		w.symbolInfo(&m.Symbols[i])
	}
	w.group(0, 0) // sors
	return w.end()
}

func (w *writer) symbolInfo(s *SymbolInfo) {
	w.u8(uint8(s.Status))
	w.u8(s.BaseAssetPrecision)
	w.u8(s.QuoteAssetPrecision)
	w.u8(s.BaseCommissionPrecision)
	w.u8(s.QuoteCommissionPrecision)
	w.u16(uint16(s.OrderTypes))
	w.bool(s.IcebergAllowed)
	w.bool(s.OCOAllowed)
	w.bool(s.OTOAllowed)
	w.bool(s.QuoteOrderQtyMarketAllowed)
	w.bool(s.AllowTrailingStop)
	w.bool(s.CancelReplaceAllowed)
	w.bool(s.AmendAllowed)
	w.bool(s.IsSpotTradingAllowed)
	w.bool(s.IsMarginTradingAllowed)
	w.u8(uint8(s.DefaultSelfTradePreventionMode))
	w.u8(uint8(s.AllowedSelfTradePreventionModes))
	w.optBool(s.PegInstructionsAllowed)

	w.group(0, len(s.Filters))
	for _, f := range s.Filters {
		at := len(w.b)
		w.u8(0)
		n := w.message(f)
		w.b[at] = uint8(n)
	}
	w.group(0, len(s.PermissionSets))
	for _, set := range s.PermissionSets {
		w.group(0, len(set))
		for _, p := range set {
			w.str8("permission", p)
		}
	}
	w.str8("symbol", s.Symbol)
	w.str8("baseAsset", s.BaseAsset)
	w.str8("quoteAsset", s.QuoteAsset)
}

// Filter is a symbol filter. The filters of this package are at most 33 bytes
// long, so they always fit the 8-bit length field.
type Filter interface {
	Message
	filter()
}

// PriceFilter is PRICE_FILTER.
type PriceFilter struct {
	PriceExponent int8
	MinPrice      int64
	MaxPrice      int64
	TickSize      int64
}

func (PriceFilter) filter() {}

// AppendSBE implements Message.
func (f PriceFilter) AppendSBE(dst []byte) ([]byte, error) {
	w := newSpot(dst, 1, 25)
	w.i8(f.PriceExponent)
	w.i64(f.MinPrice)
	w.i64(f.MaxPrice)
	w.i64(f.TickSize)
	return w.end()
}

// LotSizeFilter is LOT_SIZE.
type LotSizeFilter struct {
	QtyExponent int8
	MinQty      int64
	MaxQty      int64
	StepSize    int64
}

func (LotSizeFilter) filter() {}

// AppendSBE implements Message.
func (f LotSizeFilter) AppendSBE(dst []byte) ([]byte, error) {
	w := newSpot(dst, 4, 25)
	w.i8(f.QtyExponent)
	w.i64(f.MinQty)
	w.i64(f.MaxQty)
	w.i64(f.StepSize)
	return w.end()
}

// NotionalFilter is NOTIONAL.
type NotionalFilter struct {
	PriceExponent    int8
	MinNotional      int64
	ApplyMinToMarket bool
	MaxNotional      int64
	ApplyMaxToMarket bool
	AvgPriceMins     int32
}

func (NotionalFilter) filter() {}

// AppendSBE implements Message.
func (f NotionalFilter) AppendSBE(dst []byte) ([]byte, error) {
	w := newSpot(dst, 6, 23)
	w.i8(f.PriceExponent)
	w.i64(f.MinNotional)
	w.bool(f.ApplyMinToMarket)
	w.i64(f.MaxNotional)
	w.bool(f.ApplyMaxToMarket)
	w.u32(uint32(f.AvgPriceMins))
	return w.end()
}

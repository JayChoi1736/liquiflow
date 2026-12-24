package sbe_test

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/JayChoi1736/liquiflow/internal/sbe"
)

// The bytes below were written by hand from the schema files, field by field.
// "#" starts a comment.

const (
	btcusdt = `07 42544355534454`
	null64  = `0000000000000080`
)

var exp28 = sbe.Exponents{PriceExponent: -2, QtyExponent: -8}

var (
	ticker24h = sbe.Ticker24hFull{
		Exponents:          exp28,
		PriceChange:        sbe.Some(int64(-1)),
		PriceChangePercent: sbe.Some(float32(-0.5)),
		WeightedAvgPrice:   sbe.Some(int64(0x02)),
		PrevClosePrice:     sbe.Some(int64(0x03)),
		LastPrice:          sbe.Some(int64(0x04)),
		LastQty:            sbe.NewInt128(0x05),
		BidPrice:           sbe.Some(int64(0x06)),
		BidQty:             0x07,
		AskPrice:           sbe.Some(int64(0x08)),
		AskQty:             0x09,
		OpenPrice:          sbe.Some(int64(0x0a)),
		HighPrice:          sbe.Some(int64(0x0b)),
		LowPrice:           sbe.Some(int64(0x0c)),
		Volume:             sbe.Int128{Hi: 1, Lo: 0x0d},
		QuoteVolume:        sbe.NewInt128(-2),
		OpenTime:           0x0e,
		CloseTime:          0x0f,
		FirstID:            sbe.Some(int64(0x10)),
		LastID:             sbe.Some(int64(0x11)),
		NumTrades:          0x12,
		Symbol:             "BTCUSDT",
	}
	ticker24hBytes = `
		fe f8
		ffffffffffffffff                   # priceChange
		000000bf                           # priceChangePercent
		0200000000000000                   # weightedAvgPrice
		0300000000000000                   # prevClosePrice
		0400000000000000                   # lastPrice
		0500000000000000 0000000000000000  # lastQty
		0600000000000000 0700000000000000  # bidPrice, bidQty
		0800000000000000 0900000000000000  # askPrice, askQty
		0a00000000000000                   # openPrice
		0b00000000000000                   # highPrice
		0c00000000000000                   # lowPrice
		0d00000000000000 0100000000000000  # volume
		feffffffffffffff ffffffffffffffff  # quoteVolume
		0e00000000000000 0f00000000000000  # openTime, closeTime
		1000000000000000 1100000000000000  # firstId, lastId
		1200000000000000                   # numTrades
	` + btcusdt

	emptyTicker24h      = sbe.Ticker24hFull{Exponents: exp28, OpenTime: 1, CloseTime: 2}
	emptyTicker24hBytes = `
		fe f8` +
		null64 + `0000c07f` + strings.Repeat(null64, 3) + // up to lastPrice
		strings.Repeat(`00`, 16) + // lastQty
		null64 + strings.Repeat(`00`, 8) + // bid
		null64 + strings.Repeat(`00`, 8) + // ask
		strings.Repeat(null64, 3) + // open, high, low
		strings.Repeat(`00`, 32) + // volumes
		`0100000000000000 0200000000000000` +
		null64 + null64 + strings.Repeat(`00`, 8) + // IDs, numTrades
		`00` // symbol

	mini = sbe.TickerMini{
		Exponents:   exp28,
		OpenPrice:   sbe.Some(int64(0x01)),
		HighPrice:   sbe.Some(int64(0x02)),
		LowPrice:    sbe.Some(int64(0x03)),
		LastPrice:   sbe.Opt[int64]{},
		Volume:      sbe.NewInt128(0x04),
		QuoteVolume: sbe.NewInt128(0x05),
		OpenTime:    0x06,
		CloseTime:   0x07,
		FirstID:     sbe.Some(int64(0x08)),
		LastID:      sbe.Some(int64(0x09)),
		NumTrades:   0x0a,
		Symbol:      "BTCUSDT",
	}
	miniBytes = `
		fe f8
		0100000000000000 0200000000000000  # openPrice, highPrice
		0300000000000000 0000000000000080  # lowPrice, lastPrice null
		0400000000000000 0000000000000000  # volume
		0500000000000000 0000000000000000  # quoteVolume
		0600000000000000 0700000000000000  # openTime, closeTime
		0800000000000000 0900000000000000  # firstId, lastId
		0a00000000000000                   # numTrades
	` + btcusdt

	full = sbe.TickerFull{
		Exponents:          exp28,
		PriceChange:        sbe.Some(int64(0x01)),
		PriceChangePercent: sbe.Some(float32(1.5)),
		WeightedAvgPrice:   sbe.Some(int64(0x02)),
		OpenPrice:          sbe.Some(int64(0x03)),
		HighPrice:          sbe.Some(int64(0x04)),
		LowPrice:           sbe.Some(int64(0x05)),
		LastPrice:          sbe.Some(int64(0x06)),
		Volume:             sbe.NewInt128(0x07),
		QuoteVolume:        sbe.NewInt128(0x08),
		OpenTime:           0x09,
		CloseTime:          0x0a,
		FirstID:            sbe.Opt[int64]{},
		LastID:             sbe.Some(int64(0x0b)),
		NumTrades:          0x0c,
		Symbol:             "BTCUSDT",
	}
	fullBytes = `
		fe f8
		0100000000000000 0000c03f          # priceChange, priceChangePercent
		0200000000000000                   # weightedAvgPrice
		0300000000000000 0400000000000000  # openPrice, highPrice
		0500000000000000 0600000000000000  # lowPrice, lastPrice
		0700000000000000 0000000000000000  # volume
		0800000000000000 0000000000000000  # quoteVolume
		0900000000000000 0a00000000000000  # openTime, closeTime
		0000000000000080 0b00000000000000  # firstId null, lastId
		0c00000000000000                   # numTrades
	` + btcusdt

	price      = sbe.PriceTicker{PriceExponent: -2, Price: sbe.Some(int64(0x9c5)), Symbol: "BTCUSDT"}
	priceBytes = `fe c509000000000000` + btcusdt

	book = sbe.BookTicker{
		Exponents: exp28,
		BidPrice:  sbe.Some(int64(0x01)), BidQty: 0x02,
		AskPrice: sbe.Opt[int64]{}, AskQty: 0,
		Symbol: "BTCUSDT",
	}
	bookBytes = `
		fe f8
		0100000000000000 0200000000000000  # bidPrice, bidQty
		0000000000000080 0000000000000000  # askPrice null, askQty
	` + btcusdt

	bids      = []sbe.Level{{Price: 0x0201, Qty: 0x03}, {Price: 0x0200, Qty: 0}}
	asks      = []sbe.Level{{Price: 0x0301, Qty: math.MaxInt64}}
	bidsBytes = `0102000000000000 0300000000000000 0002000000000000 0000000000000000`
	asksBytes = `0103000000000000 ffffffffffffff7f`
)

var golden = []struct {
	name string
	msg  sbe.Message
	want string
}{
	{"trades stream", sbe.TradesStreamEvent{
		EventTime: 0x0102030405060708, TransactTime: 0x11, Exponents: exp28,
		Trades: []sbe.StreamTrade{
			{ID: 0x1234, Price: 0x9c5, Qty: 3, IsBuyerMaker: true},
			{ID: 0x1235, Price: 0x9c6, Qty: 4},
		},
		Symbol: "BTCUSDT",
	}, `
		1200 1027 0100 0000                # block 18, template 10000, schema 1:0
		0807060504030201 1100000000000000  # eventTime, transactTime
		fe f8                              # priceExponent, qtyExponent
		1900 02000000                      # trades: block 25, 2 entries
		3412000000000000 c509000000000000 0300000000000000 01
		3512000000000000 c609000000000000 0400000000000000 00
	` + btcusdt},
	{"trades stream, empty", sbe.TradesStreamEvent{}, `
		1200 1027 0100 0000
		0000000000000000 0000000000000000 00 00
		1900 00000000
		00`},
	{"best bid and ask", sbe.BestBidAskStreamEvent{
		EventTime: 0x01, BookUpdateID: 0x02, Exponents: exp28,
		BidPrice: 0x03, BidQty: 0x04, AskPrice: 0x05, AskQty: 0x06,
		Symbol: "BTCUSDT",
	}, `
		3200 1127 0100 0000                # block 50, template 10001
		0100000000000000 0200000000000000  # eventTime, bookUpdateId
		fe f8
		0300000000000000 0400000000000000  # bidPrice, bidQty
		0500000000000000 0600000000000000  # askPrice, askQty
	` + btcusdt},
	{"depth snapshot", sbe.DepthSnapshotStreamEvent{
		EventTime: 0x01, BookUpdateID: 0x02, Exponents: exp28,
		Bids: bids, Asks: asks, Symbol: "BTCUSDT",
	}, `
		1200 1227 0100 0000                # block 18, template 10002
		0100000000000000 0200000000000000  # eventTime, bookUpdateId
		fe f8
		1000 0200                          # bids: block 16, 2 entries
	` + bidsBytes + `
		1000 0100                          # asks
	` + asksBytes + btcusdt},
	{"depth snapshot, 300 levels", sbe.DepthSnapshotStreamEvent{Asks: make([]sbe.Level, 300)}, `
		1200 1227 0100 0000
		0000000000000000 0000000000000000 00 00
		1000 0000
		1000 2c01
	` + strings.Repeat(`00`, 300*16) + `00`},
	{"depth diff", sbe.DepthDiffStreamEvent{
		EventTime: 0x01, FirstBookUpdateID: 0x02, LastBookUpdateID: 0x03, Exponents: exp28,
		Bids: bids, Asks: asks, Symbol: "BTCUSDT",
	}, `
		1a00 1327 0100 0000                # block 26, template 10003
		0100000000000000                   # eventTime
		0200000000000000 0300000000000000  # firstBookUpdateId, lastBookUpdateId
		fe f8
		1000 0200
	` + bidsBytes + `
		1000 0100
	` + asksBytes + btcusdt},
	{"depth diff, one side empty", sbe.DepthDiffStreamEvent{Asks: asks, Symbol: "BTCUSDT"}, `
		1a00 1327 0100 0000
		0000000000000000 0000000000000000 0000000000000000 00 00
		1000 0000
		1000 0100
	` + asksBytes + btcusdt},

	{"WebSocket response", sbe.WebSocketResponse{
		SBESchemaIDVersionDeprecated: true,
		Status:                       429,
		RateLimits: []sbe.RateLimitUsage{{
			RateLimit: sbe.RateLimit{
				RateLimitType: sbe.RateLimitRequestWeight,
				Interval:      sbe.IntervalMinute,
				IntervalNum:   1,
				RateLimit:     6000,
			},
			Current: 6001,
		}},
		ID:     "a1",
		Result: sbe.ServerTimeResponse{ServerTime: 0x0102030405060708},
	}, `
		0300 3200 0300 0500                # block 3, template 50, schema 3:5
		01 ad01                            # deprecated, status
		1300 0100                          # rateLimits: block 19, 1 entry
		02 01 01 7017000000000000 7117000000000000
		02 6131                            # id
		10000000                           # result: 16 bytes
		0800 6600 0300 0500 0807060504030201`},
	{"WebSocket response, no limits and no id", sbe.WebSocketResponse{
		Status: 200, Result: sbe.PingResponse{},
	}, `
		0300 3200 0300 0500
		00 c800
		1300 0000
		00
		08000000
		0000 6500 0300 0500`},
	{"error", sbe.ErrorResponse{
		Code: -1003, ServerTime: sbe.Some(sbe.Micros(0x01)), RetryAfter: sbe.Some(sbe.Micros(0x02)),
		Msg: "slow",
	}, `
		1200 6400 0300 0500                # block 18, template 100
		15fc                               # code
		0100000000000000 0200000000000000  # serverTime, retryAfter
		0400 736c6f77                      # msg
		00000000                           # data`},
	{"error, nulls", sbe.ErrorResponse{Code: -1121}, `
		1200 6400 0300 0500
		9ffb` + null64 + null64 + `
		0000
		00000000`},
	{"ping", sbe.PingResponse{}, `0000 6500 0300 0500`},
	{"server time", sbe.ServerTimeResponse{ServerTime: 0x01}, `0800 6600 0300 0500 0100000000000000`},
	{"server shutdown", sbe.ServerShutdownEvent{EventTime: 0x01}, `0800 6202 0300 0500 0100000000000000`},
	{"exchange info", sbe.ExchangeInfoResponse{
		RateLimits: []sbe.RateLimit{{
			RateLimitType: sbe.RateLimitRawRequests,
			Interval:      sbe.IntervalDay,
			IntervalNum:   5,
			RateLimit:     0x0102,
		}},
		Symbols: []sbe.SymbolInfo{
			{
				Status:                     sbe.StatusTrading,
				BaseAssetPrecision:         8,
				QuoteAssetPrecision:        7,
				BaseCommissionPrecision:    6,
				QuoteCommissionPrecision:   5,
				OrderTypes:                 sbe.OrderTypeLimit | sbe.OrderTypeLimitMaker,
				OCOAllowed:                 true,
				QuoteOrderQtyMarketAllowed: true,
				CancelReplaceAllowed:       true,
				IsSpotTradingAllowed:       true,
				PegInstructionsAllowed:     sbe.Some(false),
				Filters: []sbe.Filter{
					sbe.PriceFilter{PriceExponent: -2, MinPrice: 1, MaxPrice: 2, TickSize: 3},
					sbe.LotSizeFilter{QtyExponent: -8, MinQty: 4, MaxQty: 5, StepSize: 6},
					sbe.NotionalFilter{
						PriceExponent: -2, MinNotional: 7, ApplyMinToMarket: true,
						MaxNotional: 8, AvgPriceMins: -9,
					},
				},
				PermissionSets: [][]string{{"SPOT", "X"}, {}},
				Symbol:         "BTCUSDT", BaseAsset: "BTC", QuoteAsset: "USDT",
			},
			{Status: sbe.StatusCancelOnly},
		},
	}, `
		0000 6700 0300 0500                # block 0, template 103
		0b00 01000000                      # rateLimits: block 11, 1 entry
		00 03 05 0201000000000000
		0000 00000000                      # exchangeFilters
		1300 02000000                      # symbols: block 19, 2 entries
		00 08 07 06 05                     # status, precisions
		4200                               # orderTypes
		00 01 00 01 00 01 00 01 00         # icebergAllowed to isMarginTradingAllowed
		01 01 00                           # self-trade prevention, pegInstructionsAllowed
		0000 03000000                      # filters
		21 1900 0100 0300 0500             # 33 bytes, block 25, template 1
		fe 0100000000000000 0200000000000000 0300000000000000
		21 1900 0400 0300 0500             # 33 bytes, block 25, template 4
		f8 0400000000000000 0500000000000000 0600000000000000
		1f 1700 0600 0300 0500             # 31 bytes, block 23, template 6
		fe 0700000000000000 01 0800000000000000 00 f7ffffff
		0000 02000000                      # permissionSets
		0000 02000000 04 53504f54 01 58
		0000 00000000
	` + btcusdt + `
		03 425443 04 55534454              # baseAsset, quoteAsset
		04 00 00 00 00 0000                # second symbol
		00 00 00 00 00 00 00 00 00
		01 01 ff                           # pegInstructionsAllowed null
		0000 00000000                      # filters
		0000 00000000                      # permissionSets
		00 00 00
		0000 00000000                      # sors`},

	{"depth", sbe.DepthResponse{LastUpdateID: 0x01, Exponents: exp28, Bids: bids, Asks: asks}, `
		0a00 c800 0300 0500                # block 10, template 200
		0100000000000000 fe f8
		1000 02000000
	` + bidsBytes + `
		1000 01000000
	` + asksBytes},
	{"depth, empty", sbe.DepthResponse{}, `
		0a00 c800 0300 0500
		0000000000000000 00 00
		1000 00000000
		1000 00000000`},
	{"depth, 300 levels", sbe.DepthResponse{Bids: make([]sbe.Level, 300)}, `
		0a00 c800 0300 0500
		0000000000000000 00 00
		1000 2c010000
	` + strings.Repeat(`00`, 300*16) + `
		1000 00000000`},
	{"trades", sbe.TradesResponse{Exponents: exp28, Trades: []sbe.Trade{
		{ID: 1, Price: 2, Qty: 3, QuoteQty: 4, Time: 5, IsBuyerMaker: true},
		{ID: 6},
	}}, `
		0200 c900 0300 0500 fe f8          # block 2, template 201
		2a00 02000000                      # trades: block 42
		0100000000000000 0200000000000000 0300000000000000
		0400000000000000 0500000000000000 01 01  # quoteQty, time, isBuyerMaker, isBestMatch
		0600000000000000 0000000000000000 0000000000000000
		0000000000000000 0000000000000000 00 01`},
	{"aggregate trades", sbe.AggTradesResponse{Exponents: exp28, AggTrades: []sbe.AggTrade{{
		AggTradeID: 1, Price: 2, Qty: 3, FirstTradeID: 4, LastTradeID: 5, Time: 6,
	}}}, `
		0200 ca00 0300 0500 fe f8          # block 2, template 202
		3200 01000000                      # aggTrades: block 50
		0100000000000000 0200000000000000 0300000000000000
		0400000000000000 0500000000000000 0600000000000000 00 01`},
	{"klines", sbe.KlinesResponse{Exponents: exp28, Klines: []sbe.Kline{{
		OpenTime: 1, OpenPrice: 2, HighPrice: 3, LowPrice: 4, ClosePrice: 5,
		Volume: sbe.Int128{Hi: math.MaxInt64, Lo: math.MaxUint64}, CloseTime: 6,
		QuoteVolume: sbe.NewInt128(7), NumTrades: 8,
		TakerBuyBaseVolume: sbe.NewInt128(9), TakerBuyQuoteVolume: sbe.NewInt128(math.MinInt64),
	}}}, `
		0200 cb00 0300 0500 fe f8          # block 2, template 203
		7800 01000000                      # klines: block 120
		0100000000000000                   # openTime
		0200000000000000 0300000000000000  # openPrice, highPrice
		0400000000000000 0500000000000000  # lowPrice, closePrice
		ffffffffffffffff ffffffffffffff7f  # volume
		0600000000000000                   # closeTime
		0700000000000000 0000000000000000  # quoteVolume
		0800000000000000                   # numTrades
		0900000000000000 0000000000000000  # takerBuyBaseVolume
		0000000000000080 ffffffffffffffff  # takerBuyQuoteVolume`},
	{"average price", sbe.AveragePriceResponse{
		Mins: 5, PriceExponent: -8, Price: sbe.Some(int64(6)), CloseTime: sbe.Some(sbe.Micros(7)),
	}, `
		1900 cc00 0300 0500                # block 25, template 204
		0500000000000000 f8 0600000000000000 0700000000000000`},
	{"average price, nulls", sbe.AveragePriceResponse{Mins: 5}, `
		1900 cc00 0300 0500
		0500000000000000 00` + null64 + null64},
	{"average price, zeros", sbe.AveragePriceResponse{
		Price: sbe.Some(int64(0)), CloseTime: sbe.Some(sbe.Micros(0)),
	}, `
		1900 cc00 0300 0500
		0000000000000000 00 0000000000000000 0000000000000000`},

	// Block 0 and a group of tickers, or the ticker as the block.
	{"24h", sbe.Ticker24hSymbolFullResponse(ticker24h), `b600 cd00 0300 0500` + ticker24hBytes},
	{"24h, nulls", sbe.Ticker24hSymbolFullResponse(emptyTicker24h), `b600 cd00 0300 0500` + emptyTicker24hBytes},
	{"24h list", sbe.Ticker24hFullResponse{Tickers: []sbe.Ticker24hFull{ticker24h, emptyTicker24h}},
		`0000 ce00 0300 0500 b600 02000000` + ticker24hBytes + emptyTicker24hBytes},
	{"24h mini", sbe.Ticker24hSymbolMiniResponse(mini), `6a00 cf00 0300 0500` + miniBytes},
	{"24h mini list", sbe.Ticker24hMiniResponse{Tickers: []sbe.TickerMini{mini, mini}},
		`0000 d000 0300 0500 6a00 02000000` + miniBytes + miniBytes},
	{"price", sbe.PriceTickerSymbolResponse(price), `0900 d100 0300 0500` + priceBytes},
	{"price list", sbe.PriceTickerResponse{Tickers: []sbe.PriceTicker{price, {}}},
		`0000 d200 0300 0500 0900 02000000` + priceBytes + `00` + null64 + `00`},
	{"book ticker", sbe.BookTickerSymbolResponse(book), `2200 d300 0300 0500` + bookBytes},
	{"book ticker list", sbe.BookTickerResponse{Tickers: []sbe.BookTicker{book}},
		`0000 d400 0300 0500 2200 01000000` + bookBytes},
	{"window", sbe.TickerSymbolFullResponse(full), `7e00 d500 0300 0500` + fullBytes},
	{"window list", sbe.TickerFullResponse{Tickers: []sbe.TickerFull{full}},
		`0000 d600 0300 0500 7e00 01000000` + fullBytes},
	{"window mini", sbe.TickerSymbolMiniResponse(mini), `6a00 d700 0300 0500` + miniBytes},
	{"window mini list, empty", sbe.TickerMiniResponse{}, `0000 d800 0300 0500 6a00 00000000`},
}

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	var digits strings.Builder
	for line := range strings.Lines(s) {
		line, _, _ = strings.Cut(line, "#")
		for _, f := range strings.Fields(line) {
			digits.WriteString(f)
		}
	}
	b, err := hex.DecodeString(digits.String())
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestGolden(t *testing.T) {
	for _, tc := range golden {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.msg.AppendSBE(nil)
			if err != nil {
				t.Fatal(err)
			}
			if want := unhex(t, tc.want); !bytes.Equal(got, want) {
				t.Errorf("got\n%swant\n%s", hex.Dump(got), hex.Dump(want))
			}
		})
	}
}

// The caller's buffer may end anywhere in the message, also between a length
// field and the nested message that it counts.
func TestAppendsToAnyBuffer(t *testing.T) {
	prefix := []byte("before")
	for _, tc := range golden {
		t.Run(tc.name, func(t *testing.T) {
			want := append(bytes.Clone(prefix), unhex(t, tc.want)...)
			for c := len(prefix); c <= len(want); c++ {
				dst := append(make([]byte, 0, c), prefix...)
				got, err := tc.msg.AppendSBE(dst)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got, want) {
					t.Fatalf("capacity %d: got\n%swant\n%s", c, hex.Dump(got), hex.Dump(want))
				}
				if c == len(want) && &got[0] != &dst[0] {
					t.Error("the buffer is large enough, but the message is not in it")
				}
			}
		})
	}
}

func TestDoesNotAllocate(t *testing.T) {
	for _, tc := range golden {
		buf := make([]byte, 0, 1024)
		allocs := testing.AllocsPerRun(10, func() {
			var err error
			if buf, err = tc.msg.AppendSBE(buf[:0]); err != nil {
				t.Fatal(err)
			}
		})
		if allocs != 0 {
			t.Errorf("%s: %v allocations", tc.name, allocs)
		}
	}
}

func TestTooLong(t *testing.T) {
	str := func(n int) string { return strings.Repeat("x", n) }
	levels := func(n int) []sbe.Level { return make([]sbe.Level, n) }
	wrap := func(m sbe.Message) sbe.Message { return sbe.WebSocketResponse{Result: m} }

	for _, tc := range []struct {
		field string
		limit int
		msg   func(n int) sbe.Message
	}{
		{"symbol", 254, func(n int) sbe.Message { return sbe.BestBidAskStreamEvent{Symbol: str(n)} }},
		{"id", 254, func(n int) sbe.Message { return sbe.WebSocketResponse{ID: str(n), Result: sbe.PingResponse{}} }},
		{"msg", 65534, func(n int) sbe.Message { return sbe.ErrorResponse{Msg: str(n)} }},
		{"msg", 65534, func(n int) sbe.Message { return wrap(sbe.ErrorResponse{Msg: str(n)}) }},
		{"symbol", 254, func(n int) sbe.Message {
			return sbe.PriceTickerResponse{Tickers: []sbe.PriceTicker{{Symbol: str(n)}, {Symbol: "ok"}}}
		}},
		{"permission", 254, func(n int) sbe.Message {
			return sbe.ExchangeInfoResponse{Symbols: []sbe.SymbolInfo{{PermissionSets: [][]string{{str(n)}}}}}
		}},
		{"bids", 65534, func(n int) sbe.Message { return sbe.DepthDiffStreamEvent{Bids: levels(n)} }},
		{"asks", 65534, func(n int) sbe.Message { return sbe.DepthSnapshotStreamEvent{Asks: levels(n)} }},
	} {
		if _, err := tc.msg(tc.limit).AppendSBE(nil); err != nil {
			t.Errorf("%s at the limit: %v", tc.field, err)
		}
		dst := []byte("before")
		got, err := tc.msg(tc.limit + 1).AppendSBE(dst)
		want := fmt.Sprintf("sbe: %s has length %d, the limit is %d", tc.field, tc.limit+1, tc.limit)
		if err == nil || err.Error() != want {
			t.Errorf("%s: error %v, want %s", tc.field, err, want)
		}
		if string(got) != "before" {
			t.Errorf("%s: returned %d bytes with the error, want dst as it was", tc.field, len(got))
		}
	}
}

// streamEvents are the events of a busy moment: one trade, the best prices, 20
// levels per side, and the 6 changed levels of a short window.
func streamEvents() map[string]func(dst []byte) ([]byte, error) {
	side := make([]sbe.Level, 20)
	for i := range side {
		side[i] = sbe.Level{Price: 6_500_000_000_000 + int64(i)*1_000_000, Qty: 12_345_678}
	}
	exp := sbe.Exponents{PriceExponent: -8, QtyExponent: -8}
	const now, id, sym = 1_798_107_093_000_000, 1_798_107_093_000_001, "BTCUSDT"

	trades := sbe.TradesStreamEvent{EventTime: now, TransactTime: now, Exponents: exp, Symbol: sym,
		Trades: []sbe.StreamTrade{{ID: id, Price: side[0].Price, Qty: side[0].Qty}}}
	bba := sbe.BestBidAskStreamEvent{EventTime: now, BookUpdateID: id, Exponents: exp, Symbol: sym,
		BidPrice: side[0].Price, BidQty: side[0].Qty, AskPrice: side[1].Price, AskQty: side[1].Qty}
	snapshot := sbe.DepthSnapshotStreamEvent{EventTime: now, BookUpdateID: id, Exponents: exp, Symbol: sym,
		Bids: side, Asks: side}
	diff := sbe.DepthDiffStreamEvent{EventTime: now, FirstBookUpdateID: id, LastBookUpdateID: id + 5,
		Exponents: exp, Symbol: sym, Bids: side[:3], Asks: side[:3]}
	return map[string]func([]byte) ([]byte, error){
		"trade":      trades.AppendSBE,
		"bestBidAsk": bba.AppendSBE,
		"depth20":    snapshot.AppendSBE,
		"depth":      diff.AppendSBE,
	}
}

func BenchmarkStreamEvents(b *testing.B) {
	for name, encode := range streamEvents() {
		b.Run(name, func(b *testing.B) {
			buf := make([]byte, 0, 1024)
			b.ReportAllocs()
			for b.Loop() {
				buf, _ = encode(buf[:0])
			}
			b.ReportMetric(float64(len(buf)), "bytes")
		})
	}
}

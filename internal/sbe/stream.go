package sbe

// TradesStreamEvent is the event of <symbol>@trade. The schema fixes isBestMatch
// to true, so it is not on the wire.
type TradesStreamEvent struct {
	EventTime    Micros
	TransactTime Micros
	Exponents
	Trades []StreamTrade
	Symbol string
}

// StreamTrade is one trade of a TradesStreamEvent.
type StreamTrade struct {
	ID           int64
	Price, Qty   int64
	IsBuyerMaker bool
}

// AppendSBE implements Message.
func (m TradesStreamEvent) AppendSBE(dst []byte) ([]byte, error) {
	w := newStream(dst, 10000, 18)
	w.time(m.EventTime)
	w.time(m.TransactTime)
	w.exp(m.Exponents)
	w.group(25, len(m.Trades))
	for i := range m.Trades {
		t := &m.Trades[i]
		w.i64(t.ID)
		w.i64(t.Price)
		w.i64(t.Qty)
		w.bool(t.IsBuyerMaker)
	}
	w.str8("symbol", m.Symbol)
	return w.end()
}

// BestBidAskStreamEvent is the event of <symbol>@bestBidAsk. It has no null
// prices: an empty side has price and quantity 0.
type BestBidAskStreamEvent struct {
	EventTime    Micros
	BookUpdateID int64
	Exponents
	BidPrice, BidQty int64
	AskPrice, AskQty int64
	Symbol           string
}

// AppendSBE implements Message.
func (m BestBidAskStreamEvent) AppendSBE(dst []byte) ([]byte, error) {
	w := newStream(dst, 10001, 50)
	w.time(m.EventTime)
	w.i64(m.BookUpdateID)
	w.exp(m.Exponents)
	w.i64(m.BidPrice)
	w.i64(m.BidQty)
	w.i64(m.AskPrice)
	w.i64(m.AskQty)
	w.str8("symbol", m.Symbol)
	return w.end()
}

// DepthSnapshotStreamEvent is the event of <symbol>@depth20.
type DepthSnapshotStreamEvent struct {
	EventTime    Micros
	BookUpdateID int64
	Exponents
	Bids, Asks []Level
	Symbol     string
}

// AppendSBE implements Message.
func (m DepthSnapshotStreamEvent) AppendSBE(dst []byte) ([]byte, error) {
	w := newStream(dst, 10002, 18)
	w.time(m.EventTime)
	w.i64(m.BookUpdateID)
	w.exp(m.Exponents)
	w.group16("bids", levelBlock, len(m.Bids))
	w.levels(m.Bids)
	w.group16("asks", levelBlock, len(m.Asks))
	w.levels(m.Asks)
	w.str8("symbol", m.Symbol)
	return w.end()
}

// DepthDiffStreamEvent is the event of <symbol>@depth. Each side holds at most
// 65,534 levels.
type DepthDiffStreamEvent struct {
	EventTime         Micros
	FirstBookUpdateID int64
	LastBookUpdateID  int64
	Exponents
	Bids, Asks []Level
	Symbol     string
}

// AppendSBE implements Message.
func (m DepthDiffStreamEvent) AppendSBE(dst []byte) ([]byte, error) {
	w := newStream(dst, 10003, 26)
	w.time(m.EventTime)
	w.i64(m.FirstBookUpdateID)
	w.i64(m.LastBookUpdateID)
	w.exp(m.Exponents)
	w.group16("bids", levelBlock, len(m.Bids))
	w.levels(m.Bids)
	w.group16("asks", levelBlock, len(m.Asks))
	w.levels(m.Asks)
	w.str8("symbol", m.Symbol)
	return w.end()
}

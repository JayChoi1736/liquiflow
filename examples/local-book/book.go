package main

import "errors"

// errGap means that the server has sent an update that this program has not
// received. The book is then wrong for good.
var errGap = errors.New("updates are missing")

// level is a price and the quantity that rests there, as the API writes them.
type level [2]string

// snapshot is the answer of GET /api/v3/depth.
type snapshot struct {
	LastUpdateID int64   `json:"lastUpdateId"`
	Bids         []level `json:"bids"`
	Asks         []level `json:"asks"`
}

// update is a message of the depth stream.
type update struct {
	Type    string  `json:"e"`
	Time    int64   `json:"E"`
	FirstID int64   `json:"U"`
	LastID  int64   `json:"u"`
	Bids    []level `json:"b"`
	Asks    []level `json:"a"`
}

// book is the local order book. It maps each price to its quantity.
type book struct {
	id         int64 // of the last update that it contains
	bids, asks map[string]string
}

func newBook(s snapshot) *book {
	b := &book{id: s.LastUpdateID, bids: map[string]string{}, asks: map[string]string{}}
	set(b.bids, s.Bids)
	set(b.asks, s.Asks)
	return b
}

// apply applies the next update of the stream.
func (b *book) apply(u update) error {
	switch {
	case u.LastID <= b.id:
		return nil // the book already contains it
	case u.FirstID > b.id+1:
		return errGap
	}
	set(b.bids, u.Bids)
	set(b.asks, u.Asks)
	b.id = u.LastID
	return nil
}

func set(side map[string]string, levels []level) {
	for _, l := range levels {
		if isZero(l[1]) {
			delete(side, l[0])
		} else {
			side[l[0]] = l[1]
		}
	}
}

func isZero(qty string) bool {
	for _, c := range qty {
		if c != '0' && c != '.' {
			return false
		}
	}
	return true
}

// best returns the highest bid and the lowest ask, "" for an empty side.
func (b *book) best() (bid, ask string) {
	for px := range b.bids {
		if bid == "" || lower(bid, px) {
			bid = px
		}
	}
	for px := range b.asks {
		if ask == "" || lower(px, ask) {
			ask = px
		}
	}
	return bid, ask
}

// lower compares two prices. All prices have the same number of decimals, so
// the shorter text is the lower price.
func lower(a, b string) bool {
	return len(a) < len(b) || len(a) == len(b) && a < b
}

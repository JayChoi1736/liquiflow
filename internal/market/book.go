package market

import (
	"cmp"
	"slices"
)

// book is the full book of a symbol after the update u. Both sides are sorted,
// best price first, so that a query copies them without sorting.
type book struct {
	u          int64
	bids, asks []Level
}

// compareBids orders bids and compareAsks orders asks, best first.
func compareBids(a, b Level) int { return cmp.Compare(b.Px, a.Px) }
func compareAsks(a, b Level) int { return cmp.Compare(a.Px, b.Px) }

// set applies changed levels to one side.
func set(side, changes []Level, order func(a, b Level) int) []Level {
	for _, l := range changes {
		i, found := slices.BinarySearchFunc(side, l, order)
		switch {
		case found && l.Qty == 0:
			side = slices.Delete(side, i, i+1)
		case found:
			side[i].Qty = l.Qty
		case l.Qty != 0:
			side = slices.Insert(side, i, l)
		}
	}
	return side
}

// changes returns what turns the side before into after. Both are sorted.
func changes(before, after []Level, order func(a, b Level) int) (out []Level) {
	for len(before) > 0 || len(after) > 0 {
		c := 0
		switch {
		case len(before) == 0:
			c = 1
		case len(after) == 0:
			c = -1
		default:
			c = order(before[0], after[0])
		}
		switch {
		case c < 0:
			out = append(out, Level{Px: before[0].Px})
			before = before[1:]
		case c > 0:
			out = append(out, after[0])
			after = after[1:]
		default:
			if before[0] != after[0] {
				out = append(out, after[0])
			}
			before, after = before[1:], after[1:]
		}
	}
	return out
}

func (b *book) best() (best BBO) {
	if len(b.bids) > 0 {
		best.Bid = b.bids[0]
	}
	if len(b.asks) > 0 {
		best.Ask = b.asks[0]
	}
	return best
}

func levels(pairs [][2]int64) []Level {
	out := make([]Level, len(pairs))
	for i, p := range pairs {
		out[i] = Level{Px: p[0], Qty: p[1]}
	}
	return out
}

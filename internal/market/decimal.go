package market

import (
	"math/big"
	"strconv"
)

// AppendDecimal appends v × 10^-dec with exactly 8 decimals, as prices and
// quantities appear in the JSON of the spot API. dec is 0 to 8. The result is
// exact for every v.
func AppendDecimal(dst []byte, v int64, dec int) []byte {
	u := uint64(v)
	if v < 0 {
		dst = append(dst, '-')
		u = -u // also right for the lowest int64
	}
	var buf [20]byte
	return appendDigits(dst, strconv.AppendUint(buf[:0], u, 10), dec)
}

// AppendNotional appends the value of qty units at px ticks in the quote asset
// with exactly 8 decimals. Neither number is negative. Further decimals, which
// need a symbol with more than 8 decimals in price and quantity together, are
// cut off.
func (s *Symbol) AppendNotional(dst []byte, px, qty int64) []byte {
	v := new(big.Int).Mul(big.NewInt(px), big.NewInt(qty))
	return appendDigits(dst, v.Append(nil, 10), s.PxDec+s.QtyDec)
}

// appendDigits appends the number digits × 10^-dec with exactly 8 decimals.
func appendDigits(dst, digits []byte, dec int) []byte {
	whole := len(digits) - dec
	if whole <= 0 {
		dst = append(dst, '0')
	} else {
		dst = append(dst, digits[:whole]...)
	}
	dst = append(dst, '.')
	end := len(dst) + Decimals
	for ; whole < 0; whole++ {
		dst = append(dst, '0')
	}
	dst = append(dst, digits[whole:]...)
	for len(dst) < end {
		dst = append(dst, '0')
	}
	return dst[:end]
}

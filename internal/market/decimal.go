package market

import "strconv"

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
	digits := strconv.AppendUint(buf[:0], u, 10)
	whole := len(digits) - dec
	if whole <= 0 {
		dst = append(dst, '0')
	} else {
		dst = append(dst, digits[:whole]...)
	}
	dst = append(dst, '.')
	for ; whole < 0; whole++ {
		dst = append(dst, '0')
	}
	dst = append(dst, digits[whole:]...)
	return append(dst, "00000000"[dec:]...)
}

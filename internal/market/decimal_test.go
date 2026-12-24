package market

import (
	"math"
	"math/big"
	"testing"
)

func TestAppendDecimal(t *testing.T) {
	for _, tt := range []struct {
		v    int64
		dec  int
		want string
	}{
		{0, 0, "0.00000000"},
		{0, 8, "0.00000000"},
		{1, 0, "1.00000000"},
		{1, 2, "0.01000000"},
		{1, 8, "0.00000001"},
		{10, 5, "0.00010000"},
		{99, 2, "0.99000000"},
		{100, 2, "1.00000000"},
		{6_512_345, 2, "65123.45000000"},
		{-5, 2, "-0.05000000"},
		{123_456_789, 8, "1.23456789"},
		{math.MaxInt64, 0, "9223372036854775807.00000000"},
		{math.MaxInt64, 2, "92233720368547758.07000000"},
		{math.MaxInt64, 8, "92233720368.54775807"},
		{math.MinInt64, 0, "-9223372036854775808.00000000"},
		{math.MinInt64, 8, "-92233720368.54775808"},
	} {
		if got := string(AppendDecimal([]byte("x"), tt.v, tt.dec)); got != "x"+tt.want {
			t.Errorf("AppendDecimal(%d, %d) = %s, want %s", tt.v, tt.dec, got, tt.want)
		}
	}
}

func TestAppendNotional(t *testing.T) {
	for _, tt := range []struct {
		pxDec, qtyDec int
		px, qty       int64
		want          string
	}{
		{2, 5, 6_500_100, 20, "13.00020000"}, // 65001.00 × 0.00020
		{2, 5, 1, 10, "0.00000100"},
		{0, 0, 3, 4, "12.00000000"},
		{2, 3, 0, 10, "0.00000000"},
		{4, 4, 12_345, 1, "0.00012345"},
		{5, 5, 12_345, 1_999, "0.00246776"}, // 0.0024677655
		{8, 8, 1, 1, "0.00000000"},
		{8, 8, 100_000_001, 100_000_001, "1.00000002"},
		{0, 8, math.MaxInt64, math.MaxInt64, "850705917302346158473969077842.32501249"},
	} {
		s := Symbol{PxDec: tt.pxDec, QtyDec: tt.qtyDec}
		if got := string(s.AppendNotional([]byte("x"), tt.px, tt.qty)); got != "x"+tt.want {
			t.Errorf("%d × %d with %d and %d decimals = %s, want %s", tt.px, tt.qty, tt.pxDec, tt.qtyDec, got, tt.want)
		}
	}
}

// Every power of ten and its neighbours, against exact rational arithmetic.
func TestAppendDecimalIsExact(t *testing.T) {
	for dec := 0; dec <= Decimals; dec++ {
		unit := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(dec)), nil)
		for p := int64(1); ; p *= 10 {
			for _, v := range []int64{p - 1, p, p + 1, 1 - p, -p, -p - 1} {
				want := new(big.Rat).SetFrac(big.NewInt(v), unit).FloatString(Decimals)
				if got := string(AppendDecimal(nil, v, dec)); got != want {
					t.Fatalf("AppendDecimal(%d, %d) = %s, want %s", v, dec, got, want)
				}
			}
			if p > math.MaxInt64/10 {
				break
			}
		}
	}
}

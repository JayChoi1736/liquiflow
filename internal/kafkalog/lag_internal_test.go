package kafkalog

import "testing"

func TestConsumerLag(t *testing.T) {
	for _, tc := range []struct{ hwm, next, want int64 }{
		{10, 4, 6},  // offsets 4..9 unread
		{10, 10, 0}, // caught up: the high watermark is the next offset to be written
		{3, 5, 0},   // stale watermark behind the reader: never negative
		{0, 0, 0},   // empty partition
		{-1, 0, -1}, // watermark unknown
	} {
		if got := consumerLag(tc.hwm, tc.next); got != tc.want {
			t.Errorf("consumerLag(%d, %d) = %d, want %d", tc.hwm, tc.next, got, tc.want)
		}
	}
}

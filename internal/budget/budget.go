// Package budget limits the memory that one gateway spends on single clients.
package budget

import "sync/atomic"

// Bytes is the counter behind -request-memory: messages from clients and
// replies to them, for all connections together. A nil *Bytes has no limit.
type Bytes struct {
	limit int64
	used  atomic.Int64
}

// New returns a counter with room for limit bytes. 0 means no limit.
func New(limit int64) *Bytes {
	if limit <= 0 {
		return nil
	}
	return &Bytes{limit: limit}
}

// Reserve takes n bytes. If there is no room for all of them it takes none and
// returns false. The caller calls release exactly once, when the memory is free.
func (b *Bytes) Reserve(n int) (release func(), ok bool) {
	if b == nil {
		return func() {}, true
	}
	for {
		used := b.used.Load()
		if int64(n) > b.limit-used {
			return nil, false
		}
		if b.used.CompareAndSwap(used, used+int64(n)) {
			return func() { b.used.Add(-int64(n)) }, true
		}
	}
}

// Used returns the bytes that are taken now.
func (b *Bytes) Used() int64 {
	if b == nil {
		return 0
	}
	return b.used.Load()
}

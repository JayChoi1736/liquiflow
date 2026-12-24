package spot

import (
	"net/netip"
	"sync"
	"time"
)

// weights counts the request weight of each client in the present minute of the
// gateway's clock.
type weights struct {
	limit int // per client and minute, 0 for none

	mu     sync.Mutex
	minute int64
	used   map[netip.Addr]int
}

// charge adds n to what the client has used and returns the sum. If the limit
// does not allow it, nothing is added, and wait is the number of seconds until
// the next minute.
func (w *weights) charge(client netip.Addr, n int, now time.Time) (used, wait int) {
	sec := now.Unix()
	w.mu.Lock()
	defer w.mu.Unlock()
	if minute := sec / 60; w.used == nil || minute != w.minute {
		w.minute, w.used = minute, map[netip.Addr]int{}
	}
	used = w.used[client]
	if w.limit > 0 && used+n > w.limit {
		return used, int(60 - sec%60)
	}
	w.used[client] = used + n
	return used + n, 0
}

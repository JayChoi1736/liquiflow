package budget

import (
	"sync"
	"testing"
)

// A request that is refused must not take the room of others, not even for a
// moment.
func TestRefusedRequestTakesNoRoom(t *testing.T) {
	b := New(1000)
	stop := make(chan struct{})
	var large sync.WaitGroup
	large.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, ok := b.Reserve(2000); ok {
				t.Error("got 2,000 of 1,000 bytes")
			}
		}
	})
	for range 200_000 {
		release, ok := b.Reserve(1)
		if !ok {
			t.Error("1 byte refused with 1,000 bytes free")
			break
		}
		release()
	}
	close(stop)
	large.Wait()
}

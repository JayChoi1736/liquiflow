// Package delaywire keeps delayed cursors distinct from live cursors.
package delaywire

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

const prefix = "delay:"

func Epoch(delay time.Duration, epoch string) string {
	return prefix + strconv.FormatInt(int64(delay), 10) + ":" + epoch
}

func Parse(epoch string) (time.Duration, string, bool) {
	value, ok := strings.CutPrefix(epoch, prefix)
	if !ok {
		return 0, "", false
	}
	ns, original, _ := strings.Cut(value, ":")
	n, err := strconv.ParseInt(ns, 10, 64)
	if err != nil || n <= 0 || original == "" || Epoch(time.Duration(n), original) != epoch {
		return 0, "", false
	}
	return time.Duration(n), original, true
}

// Event gives the parsed header and the forwarded JSON the same epoch.
func Event(delay time.Duration, ev feed.Event) feed.Event {
	stamp := `{"epoch":` + strconv.Quote(ev.Epoch)
	ev.Epoch = Epoch(delay, ev.Epoch)
	encoded, _ := json.Marshal(ev.Epoch)
	// The bridge puts the epoch first. Checkpoints or older producers can
	// leave it elsewhere, so replace it by name in those records.
	if bytes.HasPrefix(ev.Raw, []byte(stamp)) && bytes.Count(ev.Raw, []byte(`"epoch"`)) == 1 {
		raw := append([]byte(`{"epoch":`), encoded...)
		ev.Raw = append(raw, ev.Raw[len(stamp):]...)
		return ev
	}
	var fields map[string]json.RawMessage
	_ = json.Unmarshal(ev.Raw, &fields) // already decoded by feed.Parse
	for key := range fields {
		if strings.EqualFold(key, "epoch") {
			delete(fields, key)
		}
	}
	fields["epoch"] = encoded
	ev.Raw, _ = json.Marshal(fields)
	return ev
}

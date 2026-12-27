package delaywire

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

func TestDelayedEventEpoch(t *testing.T) {
	for _, raw := range []string{
		`{"epoch":"original","type":"depth","seq":9,"ts":10,"bid":11}`,
		`{"type":"depth","epoch":"original","seq":9,"ts":10,"bid":11}`,
	} {
		event, err := feed.Parse([]byte(raw))
		if err != nil {
			t.Fatal(err)
		}
		got := Event(15*time.Minute, event)
		var body struct {
			Epoch string `json:"epoch"`
			Bid   int    `json:"bid"`
		}
		if err := json.Unmarshal(got.Raw, &body); err != nil {
			t.Fatal(err)
		}
		if body.Epoch != "delay:900000000000:original" || got.Epoch != body.Epoch || body.Bid != 11 || got.Seq != 9 || string(event.Raw) != raw {
			t.Fatalf("unexpected rewritten event: %s", got.Raw)
		}
		if d, epoch, ok := Parse(body.Epoch); !ok || d != 15*time.Minute || epoch != "original" {
			t.Fatalf("cannot round trip %q: %v, %q, %v", body.Epoch, d, epoch, ok)
		}
	}
	if _, _, ok := Parse("original"); ok {
		t.Fatal("live epoch identified as delayed")
	}
}

package server

import (
	"bufio"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/feed/feedtest"
	"github.com/JayChoi1736/liquiflow/internal/hub"
)

// /v1 clients get the level and heartbeat events only if they do not filter
// by type or ask for them, and never a full book. What a filtered client got
// before is unchanged.
func TestNewEventTypesOnV1(t *testing.T) {
	h := hub.New(1024)
	srv := httptest.NewServer((&Server{Hub: h}).Handler())
	defer srv.Close()
	publish := func(lines ...string) {
		for _, line := range lines {
			ev, err := feed.Parse([]byte(line))
			if err != nil {
				t.Fatal(err)
			}
			h.Publish(ev)
		}
	}
	engine := feedtest.New(1, 1_000_000, "A", "B")
	publish(engine.Snapshot()...) // with a book event per symbol

	streams := map[string][]string{ // query -> types that may arrive
		"":                                  {"hello", "depth", "bbo", "order", "trade", "level", "heartbeat"},
		"types=hello,order,trade,bbo,depth": {"hello", "depth", "bbo", "order", "trade"},
		"types=trade":                       {"hello", "trade"},
		"types=level,heartbeat":             {"hello", "level", "heartbeat"},
	}
	type stream struct {
		scan *bufio.Scanner
		resp *http.Response
	}
	open := map[string]stream{}
	client := srv.Client()
	client.Timeout = 10 * time.Second
	for query := range streams {
		resp, err := client.Get(srv.URL + "/v1/stream?" + query)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("%q: %v %v", query, resp, err)
		}
		defer resp.Body.Close()
		open[query] = stream{bufio.NewScanner(resp.Body), resp}
	}
	var live []string
	for range 200 {
		live = append(live, engine.Step()...)
	}
	publish(live...)
	publish(`{"seq":0,"type":"hello","run":"end"}`) // passes every filter

	for query, types := range streams {
		allowed := map[string]bool{}
		for _, typ := range types {
			allowed[typ] = true
		}
		seen := map[string]int{}
		var liveSeqs []uint64
		for {
			if !open[query].scan.Scan() {
				t.Fatalf("%q: stream ended: %v", query, open[query].scan.Err())
			}
			data, ok := strings.CutPrefix(open[query].scan.Text(), "data: ")
			if !ok {
				continue
			}
			var ev feed.Event
			if err := json.Unmarshal([]byte(data), &ev); err != nil {
				t.Fatal(err)
			}
			if strings.Contains(data, `"run":"end"`) {
				break
			}
			if !allowed[ev.Type] {
				t.Fatalf("%q: got a %s event", query, ev.Type)
			}
			seen[ev.Type]++
			if !ev.Snapshot {
				liveSeqs = append(liveSeqs, ev.Seq)
			}
		}
		for _, typ := range types {
			if seen[typ] == 0 {
				t.Errorf("%q: no %s event", query, typ)
			}
		}
		if query != "" {
			continue
		}
		if len(liveSeqs) != len(live) {
			t.Errorf("unfiltered: %d live events, want %d", len(liveSeqs), len(live))
		}
		for i, seq := range liveSeqs {
			if seq != uint64(i+1) {
				t.Fatalf("unfiltered: live event %d has seq %d", i+1, seq)
			}
		}
	}

	resp, err := client.Get(srv.URL + "/v1/stream?types=book")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("types=book: status %d, want 400", resp.StatusCode)
	}
}

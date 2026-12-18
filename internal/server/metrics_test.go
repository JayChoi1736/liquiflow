package server

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
)

// scrape returns the samples of GET /metrics by name.
func scrape(t *testing.T, s *Server) map[string]int64 {
	t.Helper()
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/plain; version=0.0.4") {
		t.Fatalf("status %d, Content-Type %q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	got := map[string]int64{}
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "#") {
			continue
		}
		name, val, ok := strings.Cut(line, " ")
		v, err := strconv.ParseInt(val, 10, 64)
		if !ok || err != nil {
			t.Fatalf("bad sample line %q", line)
		}
		got[name] = v
	}
	return got
}

// slots checks in_use + available == maxArchiveReplays and returns in_use.
func slots(t *testing.T, s *Server) (inUse, rejected int64) {
	t.Helper()
	m := scrape(t, s)
	inUse, avail := m["liquiflow_archive_replay_slots_in_use"], m["liquiflow_archive_replay_slots_available"]
	if inUse+avail != maxArchiveReplays {
		t.Fatalf("in_use %d + available %d != %d", inUse, avail, maxArchiveReplays)
	}
	return inUse, m["liquiflow_archive_replay_slot_rejections_total"]
}

// failArchive fails every Open.
type failArchive struct{ err error }

func (a failArchive) Open(context.Context, string, uint64) (ArchiveReader, error) { return nil, a.err }

// expiredServer has a journal of 4 events out of 40, so cursor e1/5 is
// served from the archive.
func expiredServer(t *testing.T, arch Archive) *Server {
	t.Helper()
	h := hub.NewWithJournal(64, 4, 1<<20)
	mem, _ := arch.(*memArchive)
	for seq := 1; seq <= 40; seq++ {
		line := fmt.Sprintf(`{"epoch":"e1","seq":%d,"type":"trade","sym":"A"}`, seq)
		if seq == 1 {
			line = `{"epoch":"e1","seq":1,"type":"hello","symbols":["A"]}`
		}
		e := logEvent(t, line)
		if mem != nil {
			mem.add(e)
		}
		h.Publish(e)
	}
	return &Server{Hub: h, Archive: arch}
}

func replayExpired(s *Server) (*replay, int) {
	return s.replayFrom(httptest.NewRequest("GET", "/v1/replay?epoch=e1&after=5", nil), hub.Filter{})
}

// A replay from the archive holds a slot until its reader is closed.
func TestArchiveSlotMetricsTakeAndRelease(t *testing.T) {
	s := expiredServer(t, &memArchive{})
	if n, rej := slots(t, s); n != 0 || rej != 0 {
		t.Fatalf("idle: in_use %d, rejections %d; want 0, 0", n, rej)
	}
	var open []*replay
	for i := 1; i <= 3; i++ {
		rp, code := replayExpired(s)
		if code != 0 || rp.reader == nil {
			t.Fatalf("replay %d: status %d, want an archive reader", i, code)
		}
		open = append(open, rp)
		if n, _ := slots(t, s); n != int64(i) {
			t.Fatalf("after %d archive replays: in_use %d", i, n)
		}
	}
	for i, rp := range open {
		rp.close(s.Hub)
		if n, _ := slots(t, s); n != int64(len(open)-i-1) {
			t.Fatalf("after closing %d: in_use %d", i+1, n)
		}
	}
}

// A failed Open releases its slot, whatever the error.
func TestArchiveSlotMetricsReleaseOnOpenFailure(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code int
	}{
		{kafkalog.ErrNotRetained, http.StatusConflict},
		{errors.New("broker down"), http.StatusServiceUnavailable},
	} {
		s := expiredServer(t, failArchive{tc.err})
		if _, code := replayExpired(s); code != tc.code {
			t.Fatalf("%v: status %d, want %d", tc.err, code, tc.code)
		}
		if n, rej := slots(t, s); n != 0 || rej != 0 {
			t.Fatalf("%v: in_use %d, rejections %d after a failed open; want 0, 0", tc.err, n, rej)
		}
	}
}

// With every slot taken, a replay is refused with 503 and counted; the
// gauges still add up to the limit, and a released slot is usable again.
func TestArchiveSlotMetricsCountRejections(t *testing.T) {
	s := expiredServer(t, &memArchive{})
	var open []*replay
	for range maxArchiveReplays {
		rp, code := replayExpired(s)
		if code != 0 {
			t.Fatalf("status %d while slots remain", code)
		}
		open = append(open, rp)
	}
	for i := 1; i <= 2; i++ {
		if _, code := replayExpired(s); code != http.StatusServiceUnavailable {
			t.Fatalf("full: status %d, want 503", code)
		}
		if n, rej := slots(t, s); n != maxArchiveReplays || rej != int64(i) {
			t.Fatalf("full: in_use %d, rejections %d; want %d, %d", n, rej, maxArchiveReplays, i)
		}
	}
	open[0].close(s.Hub)
	rp, code := replayExpired(s)
	if code != 0 {
		t.Fatalf("after a release: status %d", code)
	}
	open[0] = rp
	if n, rej := slots(t, s); n != maxArchiveReplays || rej != 2 {
		t.Fatalf("after reuse: in_use %d, rejections %d", n, rej)
	}
	for _, rp := range open {
		rp.close(s.Hub)
	}
	if n, _ := slots(t, s); n != 0 {
		t.Fatalf("all closed: in_use %d", n)
	}
}

// The behind-cursor lookup (503 vs 409) takes a slot and gives it back.
func TestArchiveSlotMetricsBehindLookupReleases(t *testing.T) {
	h := hub.NewWithJournal(64, 16, 1<<20)
	h.Publish(logEvent(t, `{"epoch":"e1","seq":1,"type":"hello","symbols":["A"]}`))
	arch := &memArchive{}
	arch.add(logEvent(t, `{"epoch":"e2","seq":1,"type":"hello","symbols":["A"]}`))
	s := &Server{Hub: h, Archive: arch}
	if _, code := s.replayFrom(httptest.NewRequest("GET", "/v1/replay?epoch=e2&after=1", nil), hub.Filter{}); code != http.StatusServiceUnavailable || arch.opened != 1 {
		t.Fatalf("status %d after %d lookups", code, arch.opened)
	}
	if n, rej := slots(t, s); n != 0 || rej != 0 {
		t.Fatalf("in_use %d, rejections %d after the lookup; want 0, 0", n, rej)
	}
}

func TestKafkaLagMetric(t *testing.T) {
	const name = "liquiflow_kafka_consumer_lag_records"
	s := &Server{Hub: hub.New(8)}
	if _, ok := scrape(t, s)[name]; ok {
		t.Fatalf("%s exported without a Kafka feed", name)
	}
	lag, known := int64(0), false
	s.KafkaLag = func() (int64, bool) { return lag, known }
	if _, ok := scrape(t, s)[name]; ok {
		t.Fatalf("%s exported before the first fetch", name)
	}
	lag, known = 17, true
	if v, ok := scrape(t, s)[name]; !ok || v != 17 {
		t.Fatalf("%s = %d (present %v), want 17", name, v, ok)
	}
}

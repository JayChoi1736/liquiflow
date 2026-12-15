package kafkalog_test

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// captureStates sends the default logger to a JSON buffer for this test and
// returns a function listing feed state records as "state/err_kind/source".
func captureStates(t *testing.T) func() []string {
	var buf lockedBuffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return func() []string {
		buf.mu.Lock()
		raw := buf.buf.String()
		buf.mu.Unlock()
		var out []string
		sc := bufio.NewScanner(strings.NewReader(raw))
		for sc.Scan() {
			var r map[string]any
			if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
				t.Fatalf("log line is not JSON: %q", sc.Text())
			}
			if r["state"] == nil {
				continue
			}
			if r["feed"] != "kafka" || r["topic"] == nil {
				t.Fatalf("state record lacks feed=kafka or topic: %v", r)
			}
			out = append(out, fmt.Sprintf("%v/%v/%v", r["state"], r["err_kind"], r["source"]))
		}
		return out
	}
}

// The gateway's readiness transitions in Kafka mode are distinguishable by
// state and err_kind: no checkpoint at start, ready from a hello, then a
// seq gap drops it until the next hello.
func TestSourceLogsStateTransitions(t *testing.T) {
	states := captureStates(t)
	opts, prod := rawLog(t,
		`{"epoch":"e1","seq":1,"type":"hello","snapshot":true,"symbols":["A"]}`,
		`{"epoch":"e1","seq":2,"type":"trade","sym":"A"}`,
		`{"epoch":"e1","seq":4,"type":"trade","sym":"A"}`,
	)
	r, stop := runSource(t, opts)
	defer stop()
	eventually(t, "the gap", func() bool { _, _, d := r.snapshot(); return d > 0 })
	produce(t, prod, `{"epoch":"e2","seq":1,"type":"hello","snapshot":true,"symbols":["A"]}`)
	eventually(t, "the second hello", func() bool { e, _, _ := r.snapshot(); return len(e) == 3 })
	stop()

	want := "unready/no_checkpoint/<nil> connected/<nil>/<nil> ready/<nil>/hello unready/seq_gap/<nil> ready/<nil>/hello"
	if got := strings.Join(states(), " "); got != want {
		t.Fatalf("states = %s\nwant      %s", got, want)
	}
}

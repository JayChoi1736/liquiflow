package kafkalog_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
	"github.com/twmb/franz-go/pkg/kgo"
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

// captureLog sends the default logger to a JSON buffer for this test and
// returns a function giving the whole log so far and its feed state records.
func captureLog(t *testing.T) func() (string, []map[string]any) {
	var buf lockedBuffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return func() (string, []map[string]any) {
		buf.mu.Lock()
		raw := buf.buf.String()
		buf.mu.Unlock()
		var out []map[string]any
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
			out = append(out, r)
		}
		return raw, out
	}
}

// captureStates is captureLog listing state records as "state/err_kind/source".
func captureStates(t *testing.T) func() []string {
	logs := captureLog(t)
	return func() []string {
		_, recs := logs()
		var out []string
		for _, r := range recs {
			out = append(out, fmt.Sprintf("%v/%v/%v", r["state"], r["err_kind"], r["source"]))
		}
		return out
	}
}

const secret = "synthetic_kafka_secret"

// A malformed event that carries a secret drops gateway state with
// err_kind=malformed, and the secret appears nowhere in the log.
func TestSourceMalformedEventLogsNoSecret(t *testing.T) {
	logs := captureLog(t)
	bad := `{"epoch":"e1","seq":2,"password":"` + secret + `"}`
	opts, _ := rawLog(t,
		`{"epoch":"e1","seq":1,"type":"hello","snapshot":true,"symbols":["A"]}`,
		bad,
	)
	r, stop := runSource(t, opts)
	defer stop()
	eventually(t, "the malformed event", func() bool { _, _, d := r.snapshot(); return d > 0 })
	stop()

	raw, recs := logs()
	if strings.Contains(raw, secret) {
		t.Fatalf("secret logged:\n%s", raw)
	}
	var unready map[string]any
	for _, rec := range recs {
		if rec["state"] == "unready" && rec["err_kind"] == "malformed" {
			unready = rec
		}
	}
	if unready == nil || unready["offset"] != float64(1) || unready["err"] != fmt.Sprintf("event without type (%d bytes)", len(bad)) {
		t.Fatalf("no unready/malformed record at offset 1 with a content-free err: %v", recs)
	}
}

// While unsynced, a checkpoint that cannot be parsed is retried each
// RetryInterval; every retry logs its attempt number and backoff, and the
// secret in the checkpoint appears nowhere in the log.
func TestSourceCheckpointRetryLogsAttemptAndBackoff(t *testing.T) {
	logs := captureLog(t)
	opts, prod := rawLog(t,
		`{"epoch":"e1","seq":1,"type":"hello","snapshot":true,"symbols":["A"]}`,
		`{"epoch":"e1","seq":2,"type":"trade","sym":"A"}`,
		`{"epoch":"e1","seq":3,"type":"trade","sym":"A"}`,
	)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	deleteBefore(t, ctx, opts, 1)
	_, stop := runSource(t, opts)
	defer stop()
	eventually(t, "unready at start", func() bool { _, recs := logs(); return len(recs) > 0 })
	bad := `{"epoch":"e1","seq":1,"token":"` + secret + `"}`
	cp, _ := json.Marshal(kafkalog.Checkpoint{Epoch: "e1", Offset: 2, Seq: 3, Events: []json.RawMessage{json.RawMessage(bad)}})
	if err := prod.ProduceSync(ctx, &kgo.Record{Topic: kafkalog.DefaultCheckpointTopic,
		Key: kafkalog.Key(kafkalog.DefaultTopic), Value: cp}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	retries := func() []map[string]any {
		_, recs := logs()
		var out []map[string]any
		for _, rec := range recs {
			if rec["state"] == "retrying" && rec["reason"] == "reading checkpoint failed" {
				out = append(out, rec)
			}
		}
		return out
	}
	eventually(t, "two checkpoint retries", func() bool { return len(retries()) >= 2 })
	stop()

	for i, rec := range retries()[:2] {
		if rec["attempt"] != float64(i+1) || rec["backoff"] != float64(20*time.Millisecond) ||
			rec["err_kind"] != "other" || rec["err"] != fmt.Sprintf("event without type (%d bytes)", len(bad)) {
			t.Fatalf("retry %d = %v; want attempt=%d backoff=20ms err_kind=other and a content-free err", i, rec, i+1)
		}
	}
	if raw, _ := logs(); strings.Contains(raw, secret) {
		t.Fatalf("secret logged:\n%s", raw)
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

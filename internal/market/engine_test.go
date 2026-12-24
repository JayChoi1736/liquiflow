package market

import (
	"bufio"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/kafkalog"
)

// The book of a gateway equals the one of the real engine, also after a
// restart of the gateway.
//
// Without settings, the test starts the engine that `make engine` has built and
// reads from it. LIQUIFLOW_ENGINE_ADDR names a running engine instead, which
// must accept several consumers. With LIQUIFLOW_KAFKA the gateway reads the log
// that lfbridge writes there from this engine, for the source LIQUIFLOW_SOURCE.
func TestBookOfTheRealEngine(t *testing.T) {
	engine, kafka, src := os.Getenv("LIQUIFLOW_ENGINE_ADDR"), os.Getenv("LIQUIFLOW_KAFKA"), os.Getenv("LIQUIFLOW_SOURCE")
	if src == "" {
		src = SourceAny
	}
	if engine == "" {
		engine = startEngine(t)
	}
	for _, run := range []string{"first gateway", "restarted gateway"} {
		seen := &books{text: map[string]map[int64]string{}}
		s := NewState(seen, Config{Source: src, Kafka: kafka != "", MaxAge: 5 * time.Second})
		seen.state = s
		ctx, stop := context.WithCancel(t.Context())
		var tasks sync.WaitGroup
		tasks.Go(func() { s.Watch(ctx) })
		if kafka != "" {
			l := NewLog(s, []kgo.Opt{kgo.SeedBrokers(kafka)}, kafkalog.DefaultTopic, kafkalog.DefaultCheckpointTopic)
			tasks.Go(func() { _ = l.Run(ctx) })
		} else {
			r := feed.Remote{Addr: engine, OnDisconnect: s.Disconnected}
			tasks.Go(func() { _ = r.Run(ctx, s.Apply) })
		}
		waitFor(t, run+" serves", func() bool { return s.Err() == nil })
		compared := 0
		for range 10 {
			for sym, want := range engineBooks(t, engine) {
				waitFor(t, run+" has the book of the engine", func() bool { return seen.last(sym) >= want.U })
				if got := seen.at(sym, want.U); got != string(want.AppendLevels(nil)) {
					t.Fatalf("%s: book %d of %s\n got %s\nwant %s", run, want.U, sym, got, want.AppendLevels(nil))
				}
				compared++
			}
			time.Sleep(200 * time.Millisecond)
		}
		if err := s.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
		if n := seen.closed.Load(); n != 0 {
			t.Fatalf("%s has closed its streams %d times", run, n)
		}
		t.Logf("%s: %d books are equal, last update IDs %v", run, compared, seen.newest())
		stop()
		tasks.Wait()
	}
}

// books keeps every book that a State has had since it serves.
type books struct {
	tap
	state *State
	mu    sync.Mutex
	text  map[string]map[int64]string
	u     map[string]int64
}

func (b *books) OnUpdate(up *Update) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.text[up.Sym.Feed] == nil {
		b.text[up.Sym.Feed] = map[int64]string{}
	}
	now := &b.state.view.Load().states[up.Sym].book
	b.text[up.Sym.Feed][now.u] = bookText(now.bids, now.asks)
	if b.u == nil {
		b.u = map[string]int64{}
	}
	b.u[up.Sym.Feed] = now.u
}

func (b *books) OnBatchEnd(time.Duration) {}
func (b *books) OnTime(*Symbol, int64)    {}

func (b *books) last(sym string) int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.u[sym]
}

func (b *books) at(sym string, u int64) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.text[sym][u]
}

func (b *books) newest() map[string]int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.u
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
	}
}

func startEngine(t *testing.T) (addr string) {
	bin, err := filepath.Abs("../../engine/build/liquiflow-engine")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(bin); err != nil {
		t.Skip("the engine is not built; run make engine")
	}
	dir, err := os.MkdirTemp("", "lf") // short enough for a socket path
	if err != nil {
		t.Fatal(err)
	}
	socket := filepath.Join(dir, "s")
	cmd := exec.Command(bin, "--listen", "unix:"+socket, "--rate", "500", "--seed", "1")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		os.RemoveAll(dir)
	})
	waitFor(t, "the engine listens", func() bool { _, err := os.Stat(socket); return err == nil })
	return "unix:" + socket
}

// engineBooks returns the books in the snapshot of a new connection.
func engineBooks(t *testing.T, addr string) map[string]*feed.Book {
	t.Helper()
	conn, stream, err := feed.Dial(t.Context(), addr, "")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	out := map[string]*feed.Book{}
	lines := bufio.NewReader(stream)
	for {
		line, err := lines.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		ev, err := feed.Parse([]byte(strings.TrimSpace(line)))
		if err != nil {
			t.Fatal(err)
		}
		if ev.Type != feed.TypeHello && !ev.Snapshot {
			return out // the first live event
		}
		if ev.Type == feed.TypeBook {
			if out[ev.Sym], err = feed.ParseBook(ev); err != nil {
				t.Fatal(err)
			}
		}
	}
}

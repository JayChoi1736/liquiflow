package main

import (
	"bufio"
	"compress/flate"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/coder/websocket"

	"github.com/JayChoi1736/liquiflow/internal/feed"
	"github.com/JayChoi1736/liquiflow/internal/hub"
	"github.com/JayChoi1736/liquiflow/internal/server"
)

const idleClientProcessEnv = "LIQUIFLOW_IDLE_WS_CLIENT"

const gatewayQueue = 8192 // the -queue default in cmd/liquiflow

// depthLine is over the 128 bytes from which the gateway compresses, so a
// compressed connection gets its compressor from the snapshot.
const depthLine = `{"seq":2,"ts":2,"type":"depth","sym":"BTC-USD",` +
	`"bids":[[6499,10,1],[6498,20,2],[6497,30,3],[6496,40,4],[6495,50,5],[6494,60,6],[6493,70,7],[6492,80,8],[6491,90,9],[6490,100,10]],` +
	`"asks":[[6501,10,1],[6502,20,2],[6503,30,3],[6504,40,4],[6505,50,5],[6506,60,6],[6507,70,7],[6508,80,8],[6509,90,9],[6510,100,10]]}`

func TestMain(m *testing.M) {
	if os.Getenv(idleClientProcessEnv) != "" {
		if err := runIdleClient(os.Args[1:]); err != nil {
			fmt.Fprintln(os.Stderr, "idle WebSocket client:", err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func runIdleClient(args []string) error {
	url := args[0]
	count, err := strconv.Atoi(args[1])
	if err != nil {
		return err
	}
	compressed, err := strconv.ParseBool(args[2])
	if err != nil {
		return err
	}
	opts := &websocket.DialOptions{}
	if compressed {
		opts.CompressionMode = websocket.CompressionContextTakeover
	}

	var conns []*websocket.Conn
	defer func() {
		for _, conn := range conns {
			conn.CloseNow()
		}
	}()
	dial := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		conn, _, err := websocket.Dial(ctx, url, opts)
		if err != nil {
			return err
		}
		conns = append(conns, conn)
		conn.SetReadLimit(1 << 20)
		for _, want := range []string{feed.TypeHello, feed.TypeDepth, feed.TypeBBO} {
			_, msg, err := conn.Read(ctx)
			if err != nil {
				return err
			}
			if ev, err := feed.Parse(msg); err != nil || ev.Type != want {
				return fmt.Errorf("want a %s event, got %q", want, msg)
			}
		}
		// Keeps reading, so the gateway's pings are answered.
		conn.CloseRead(context.Background())
		return nil
	}
	for range count {
		if err := dial(); err != nil {
			return err
		}
	}
	fmt.Println("ready")
	_, err = io.Copy(io.Discard, os.Stdin)
	return err
}

type idleHeap struct{ baseline, held int64 }

func (h idleHeap) perConn(conns int) float64 {
	return float64(h.held-h.baseline) / float64(conns)
}

type idleGateway struct {
	hub            *hub.Hub
	server         *httptest.Server
	openWSHandlers atomic.Int64
}

func startIdleGateway(tb testing.TB) *idleGateway {
	tb.Helper()
	g := &idleGateway{hub: hub.New(gatewayQueue)}
	for _, line := range []string{
		`{"seq":1,"ts":1,"type":"hello","symbols":["BTC-USD"]}`,
		depthLine,
		`{"seq":3,"ts":3,"type":"bbo","sym":"BTC-USD","bid":{"px":6499,"qty":10,"n":1},"ask":{"px":6501,"qty":10,"n":1}}`,
	} {
		ev, err := feed.Parse([]byte(line))
		if err != nil {
			tb.Fatal(err)
		}
		g.hub.Publish(ev)
	}
	gateway := (&server.Server{Hub: g.hub}).Handler()
	g.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/ws" {
			g.openWSHandlers.Add(1)
			defer g.openWSHandlers.Add(-1)
		}
		gateway.ServeHTTP(w, r)
	}))
	return g
}

func (g *idleGateway) waitOpen(want int) error {
	deadline := time.Now().Add(10 * time.Second)
	for {
		subs, handlers := g.hub.Stats().Subscribers, int(g.openWSHandlers.Load())
		if subs == want && handlers == want {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("gateway has %d subscribers and %d handlers, want %d", subs, handlers, want)
		}
		time.Sleep(time.Millisecond)
	}
}

func liveHeap() int64 {
	runtime.GC()
	runtime.GC() // empties the sync.Pool victim caches
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

// compressorHeap returns the heap of one compressor like the one that
// coder/websocket keeps for a compressed connection. It depends on the Go
// version: Go 1.27 replaced compress/flate, and its compressor is a third
// smaller than that of Go 1.26.
func compressorHeap(tb testing.TB) float64 {
	tb.Helper()
	writers := make([]*flate.Writer, 10)
	before := liveHeap()
	for i := range writers {
		w, err := flate.NewWriter(io.Discard, flate.BestSpeed)
		if err != nil {
			tb.Fatal(err)
		}
		// Go 1.27 allocates a part of the compressor at the first write.
		if _, err := w.Write([]byte(depthLine)); err != nil {
			tb.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			tb.Fatal(err)
		}
		writers[i] = w
	}
	after := liveHeap()
	runtime.KeepAlive(writers)
	return float64(after-before) / float64(len(writers))
}

func measureIdleHeap(tb testing.TB, conns int, compressed bool) idleHeap {
	tb.Helper()
	g := startIdleGateway(tb)
	defer g.server.Close()
	if err := g.waitOpen(0); err != nil {
		tb.Fatal(err)
	}
	h := idleHeap{baseline: liveHeap()}

	url := "ws" + strings.TrimPrefix(g.server.URL, "http") + "/v1/ws"
	client := exec.Command(os.Args[0], url, strconv.Itoa(conns), strconv.FormatBool(compressed))
	client.Env = append(os.Environ(), idleClientProcessEnv+"=1")
	client.Stderr = os.Stderr
	stdin, err := client.StdinPipe()
	if err != nil {
		tb.Fatal(err)
	}
	stdout, err := client.StdoutPipe()
	if err != nil {
		tb.Fatal(err)
	}
	if err := client.Start(); err != nil {
		tb.Fatal(err)
	}
	defer func() {
		stdin.Close()
		if err := client.Wait(); err != nil {
			tb.Errorf("client: %v", err)
		}
		if err := g.waitOpen(0); err != nil {
			tb.Errorf("after the client exited: %v", err)
		}
	}()

	if line, err := bufio.NewReader(stdout).ReadString('\n'); line != "ready\n" {
		tb.Fatalf("client said %q, not ready: %v", line, err)
	}
	if err := g.waitOpen(conns); err != nil {
		tb.Fatal(err)
	}
	h.held = liveHeap()
	if err := g.waitOpen(conns); err != nil {
		tb.Fatalf("connections were lost during the measurement: %v", err)
	}
	return h
}

// See docs/idle-connection-heap.md for the command and how to read the result.
func BenchmarkIdleWebSocketHeap(b *testing.B) {
	for _, compression := range []string{"off", "on"} {
		b.Run("compression="+compression, func(b *testing.B) {
			for _, conns := range []int{250, 1000} {
				b.Run(fmt.Sprintf("conns=%d", conns), func(b *testing.B) {
					var baseline, perConn float64
					for b.Loop() {
						h := measureIdleHeap(b, conns, compression == "on")
						baseline += float64(h.baseline)
						perConn += h.perConn(conns)
					}
					b.ReportMetric(baseline/float64(b.N), "baseline-heap-B")
					b.ReportMetric(perConn/float64(b.N), "heap-B/conn")
					b.ReportMetric(0, "ns/op") // setup time is not the result
				})
			}
		})
	}
}

func TestIdleHeapMeasurement(t *testing.T) {
	const conns = 10
	const queueBytes = gatewayQueue * int(unsafe.Sizeof([]byte(nil)))
	off := measureIdleHeap(t, conns, false).perConn(conns)
	on := measureIdleHeap(t, conns, true).perConn(conns)
	compressor := compressorHeap(t)
	t.Logf("heap per idle connection: %.0f B uncompressed, %.0f B compressed; one compressor: %.0f B with %s", off, on, compressor, runtime.Version())
	if off < float64(queueBytes) {
		t.Errorf("uncompressed connection costs %.0f B, less than its %d B queue", off, queueBytes)
	}
	// The 1 MiB floor holds for every Go version, so Go 1.27 fails here: its
	// compressor is smaller. `make test` runs the version in go.mod. The 95%
	// leaves room for the noise of the two measurements.
	if want := max(1<<20, 0.95*compressor); on-off < want {
		t.Errorf("compression adds %.0f B per connection with %s, want at least %.0f B, the larger of 1 MiB and 95%% of a compressor", on-off, runtime.Version(), want)
	}
}

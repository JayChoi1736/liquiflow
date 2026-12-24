// Command sbe-decoder prints the events of the SBE streams of the spot market
// data API. Market data comes in binary frames, which decode reads. Replies
// and the serverShutdown event are JSON in text frames.
//
//	go run ./examples/sbe-decoder -url ws://localhost:8090 -streams btcusdt@trade/btcusdt@bestBidAsk
//
// With -record it also writes the frames and their decoded values to a file.
// scripts/sbe_conformance.sh compares such a file with the official schema.
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/coder/websocket"
)

func main() {
	url := flag.String("url", "ws://localhost:8090", "base URL of the SBE streams")
	streams := flag.String("streams", "btcusdt@trade/btcusdt@bestBidAsk/btcusdt@depth/btcusdt@depth20", "names of the streams, separated by slashes")
	record := flag.String("record", "", "write the frames to this file as well")
	duration := flag.Duration("for", 0, "stop after this time; 0 for no limit")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}
	frames := io.Discard
	if *record != "" {
		file, err := os.Create(*record)
		if err != nil {
			log.Fatal(err)
		}
		frames = file
	}
	if err := follow(ctx, *url+"/stream?streams="+*streams, os.Stdout, frames); ctx.Err() == nil {
		log.Fatal(err)
	}
}

// follow prints the messages of one connection to out and records the binary
// ones in frames. It returns why it had to stop.
func follow(ctx context.Context, url string, out, frames io.Writer) error {
	conn, _, err := websocket.Dial(ctx, url, nil)
	if err != nil {
		return err
	}
	defer conn.CloseNow()
	conn.SetReadLimit(16 << 20) // after a break of the feed, one update can replace the whole book
	for {
		typ, msg, err := conn.Read(ctx)
		if err != nil {
			return err
		}
		if typ == websocket.MessageText {
			fmt.Fprintf(out, "%s\n", msg)
			continue
		}
		event, err := decode(msg)
		if err != nil {
			return fmt.Errorf("%w: %x", err, msg)
		}
		fmt.Fprintln(out, event)
		name := strings.TrimPrefix(fmt.Sprintf("%T", event), "*main.")
		if err := json.NewEncoder(frames).Encode(map[string]any{
			"hex": hex.EncodeToString(msg), "want": map[string]any{"message": name, "fields": event},
		}); err != nil {
			return err
		}
	}
}

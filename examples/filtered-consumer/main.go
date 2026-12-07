// A small SSE consumer for a filtered liquiflow stream. Run with:
// go run ./examples/filtered-consumer 'http://localhost:8080/v1/stream?symbols=BTC-USD,ETH-USD&types=trade,bbo,depth'
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"time"
)

type event struct {
	Seq  uint64 `json:"seq"`
	Type string `json:"type"`
	Sym  string `json:"sym"`
}

type state struct {
	epoch  int
	trades int
	bbo    map[string]json.RawMessage
	depth  map[string]json.RawMessage
}

func newState() *state {
	return &state{bbo: make(map[string]json.RawMessage), depth: make(map[string]json.RawMessage)}
}

func (s *state) apply(raw []byte) error {
	var ev event
	if err := json.Unmarshal(raw, &ev); err != nil {
		return fmt.Errorf("decode event: %w", err)
	}
	switch ev.Type {
	case "hello":
		// The engine may have restarted, or this may be a new subscription.
		s.epoch++
		s.bbo = make(map[string]json.RawMessage)
		s.depth = make(map[string]json.RawMessage)
		s.trades = 0
		log.Printf("hello: new state epoch %d (seq %d)", s.epoch, ev.Seq)
	case "bbo":
		s.bbo[ev.Sym] = append([]byte(nil), raw...)
		log.Printf("bbo %s at global seq %d", ev.Sym, ev.Seq)
	case "depth":
		s.depth[ev.Sym] = append([]byte(nil), raw...)
		log.Printf("depth %s at global seq %d", ev.Sym, ev.Seq)
	case "trade":
		s.trades++
		log.Printf("trade %s at global seq %d (seen %d)", ev.Sym, ev.Seq, s.trades)
	case "error":
		return fmt.Errorf("stream error: %s", raw)
	default:
		if ev.Type == "" {
			return errors.New("event missing type")
		}
	}
	// Do not require seq+1: filtering skips other symbols/types; initial cached
	// depth/bbo may also carry old seq values in non-sequence order.
	return nil
}

func readSSE(r io.Reader, s *state) error {
	scan := bufio.NewScanner(r)
	scan.Buffer(make([]byte, 64*1024), 1<<20)
	var data strings.Builder
	eventName := ""
	flush := func() error {
		if data.Len() == 0 {
			eventName = ""
			return nil
		}
		raw := []byte(strings.TrimSuffix(data.String(), "\n"))
		data.Reset()
		name := eventName
		eventName = ""
		if name == "error" {
			return fmt.Errorf("stream error: %s", raw)
		}
		return s.apply(raw)
	}
	for scan.Scan() {
		line := scan.Text()
		switch {
		case line == "":
			if err := flush(); err != nil {
				return err
			}
		case strings.HasPrefix(line, "event: "):
			eventName = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: "):
			data.WriteString(strings.TrimPrefix(line, "data: "))
			data.WriteByte('\n')
		}
	}
	if err := scan.Err(); err != nil {
		return err
	}
	return flush()
}

func run(url string) {
	client := &http.Client{Timeout: 0} // a stream is intentionally long-lived
	for {
		// No resumable offset contract: reopen to obtain hello and cached state.
		s := newState()
		resp, err := client.Get(url)
		if err == nil {
			if resp.StatusCode != http.StatusOK {
				err = fmt.Errorf("HTTP %s", resp.Status)
			} else {
				err = readSSE(resp.Body, s)
				if err == nil {
					err = io.EOF
				}
			}
			resp.Body.Close()
		}
		log.Printf("stream ended (%v); discard state and resubscribe", err)
		time.Sleep(time.Second)
	}
}

func main() {
	if len(os.Args) != 2 {
		log.Fatal("usage: filtered-consumer <SSE URL>")
	}
	run(os.Args[1])
}

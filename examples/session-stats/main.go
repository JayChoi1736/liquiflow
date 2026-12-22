// Prints the exact traded volume and value of a liquiflow time range. Run with:
// go run ./examples/session-stats 'http://localhost:8080/v1/stats/BTC-USD?from=2026-12-21T00:00:00Z&to=2026-12-21T01:00:00Z'
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/big"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

// Volume and Value are exact integers of any size. A float64 rounds some
// integers past 2^53, and an int64 holds nothing above 2^63-1.
type stats struct {
	Sym    string   `json:"sym"`
	Trades uint64   `json:"trades"`
	Volume *big.Int `json:"volume"`
	Value  *big.Int `json:"value"`
	VWAP   *float64 `json:"vwap"`
}

func fetchStats(url string) (stats, error) {
	client := &http.Client{Timeout: 30 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return stats{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		return stats{}, fmt.Errorf("HTTP %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	var s stats
	if err := json.NewDecoder(resp.Body).Decode(&s); err != nil {
		return stats{}, fmt.Errorf("decode stats: %w", err)
	}
	return s, nil
}

func main() {
	if len(os.Args) != 2 {
		log.Fatal("usage: session-stats <stats URL>")
	}
	s, err := fetchStats(os.Args[1])
	if err != nil {
		log.Fatal(err)
	}
	vwap := "none"
	if s.VWAP != nil {
		// The default float format switches to exponent notation for large prices.
		vwap = strconv.FormatFloat(*s.VWAP, 'f', -1, 64)
	}
	fmt.Println("sym", s.Sym)
	fmt.Println("trades", s.Trades)
	fmt.Println("volume", s.Volume)
	fmt.Println("value", s.Value)
	fmt.Println("vwap", vwap)
}

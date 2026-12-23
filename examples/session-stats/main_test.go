package main

import (
	"encoding/json"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func serve(t *testing.T, status int, body string) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func TestEveryDigitSurvives(t *testing.T) {
	const volume = "9007199254740993"
	const value = "18446744073709551617"
	const body = `{"sym":"BTC-USD","from":1797811200000000000,"to":1797814800000000000,"trades":3,"volume":` + volume + `,"value":` + value + `,"vwap":2047.9999999999998}`

	got, err := fetchStats(serve(t, http.StatusOK, body))
	if err != nil {
		t.Fatal(err)
	}
	if got.Sym != "BTC-USD" || got.Trades != 3 {
		t.Fatalf("sym = %q, trades = %d", got.Sym, got.Trades)
	}
	if got.Volume.String() != volume || got.Value.String() != value {
		t.Fatalf("volume = %s, value = %s", got.Volume, got.Value)
	}
	if got.VWAP == nil || *got.VWAP != 2047.9999999999998 {
		t.Fatalf("vwap = %v", got.VWAP)
	}

	var lossy struct {
		Volume float64 `json:"volume"`
		Value  float64 `json:"value"`
	}
	if err := json.Unmarshal([]byte(body), &lossy); err != nil {
		t.Fatal(err)
	}
	for digits, f := range map[string]float64{volume: lossy.Volume, value: lossy.Value} {
		if back, _ := big.NewFloat(f).Int(nil); back.String() == digits {
			t.Fatalf("float64 holds %s exactly", digits)
		}
	}
}

func TestEmptyRange(t *testing.T) {
	got, err := fetchStats(serve(t, http.StatusOK, `{"sym":"BTC-USD","from":1797811200000000000,"to":1797814800000000000,"trades":0,"volume":0,"value":0,"vwap":null}`))
	if err != nil {
		t.Fatal(err)
	}
	if got.Volume.String() != "0" || got.Value.String() != "0" || got.VWAP != nil {
		t.Fatalf("volume = %s, value = %s, vwap = %v", got.Volume, got.Value, got.VWAP)
	}
}

func TestErrorCarriesStatusAndMessage(t *testing.T) {
	_, err := fetchStats(serve(t, http.StatusBadRequest, `{"error":"from and to are required"}`))
	if err == nil || !strings.Contains(err.Error(), "400") || !strings.Contains(err.Error(), "from and to are required") {
		t.Fatalf("err = %v", err)
	}
}

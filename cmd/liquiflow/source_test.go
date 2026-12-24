package main

import "testing"

func TestCheckSource(t *testing.T) {
	for _, tt := range []struct {
		source       string
		kafka, stdin bool
		ok           bool
	}{
		{source: "", ok: true},
		{source: "any", ok: true},
		{source: "any", kafka: true, ok: true},
		{source: "any", stdin: true, ok: true},
		{source: "c5f0c91d27ab3e84", ok: true},
		{source: "k5f0c91d27ab3e84", kafka: true, ok: true},
		{source: "k5f0c91d27ab3e84"},
		{source: "c5f0c91d27ab3e84", kafka: true},
		{source: "c5f0c91d27ab3e84", stdin: true},
		{source: "k5f0c91d27ab3e8", kafka: true},
		{source: "K5F0C91D27AB3E84", kafka: true},
		{source: "ANY"},
	} {
		if err := checkSource(tt.source, tt.kafka, tt.stdin); (err == nil) != tt.ok {
			t.Errorf("checkSource(%q, kafka %v, stdin %v) = %v", tt.source, tt.kafka, tt.stdin, err)
		}
	}
}

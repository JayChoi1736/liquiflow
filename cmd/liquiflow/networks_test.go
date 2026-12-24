package main

import (
	"fmt"
	"testing"
)

func TestParseNetworks(t *testing.T) {
	for _, tt := range []struct{ list, want string }{
		{"", "[]"},
		{"10.0.0.0/8", "[10.0.0.0/8]"},
		{"10.1.2.3/32, fd00::/8", "[10.1.2.3/32 fd00::/8]"},
		{"10.1.2.3", "error"},
		{"10.0.0.0/8,", "error"},
		{"proxy", "error"},
	} {
		networks, err := parseNetworks(tt.list)
		got := fmt.Sprint(networks)
		if err != nil {
			got = "error"
		}
		if got != tt.want {
			t.Errorf("parseNetworks(%q) = %v, %v; want %s", tt.list, networks, err, tt.want)
		}
	}
}

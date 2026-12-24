package main

import (
	"fmt"
	"net/netip"
	"strings"
)

// parseNetworks reads the comma-separated list of -trusted-proxies.
func parseNetworks(list string) ([]netip.Prefix, error) {
	if list == "" {
		return nil, nil
	}
	var networks []netip.Prefix
	for item := range strings.SplitSeq(list, ",") {
		n, err := netip.ParsePrefix(strings.TrimSpace(item))
		if err != nil {
			return nil, fmt.Errorf("%q is not a network like 10.0.0.0/8 or 10.1.2.3/32", item)
		}
		networks = append(networks, n)
	}
	return networks, nil
}

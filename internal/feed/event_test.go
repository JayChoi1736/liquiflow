package feed

import (
	"strings"
	"testing"
)

// Parse errors are logged by every feed, so they must not quote the line.
func TestParseErrorOmitsLine(t *testing.T) {
	for _, line := range []string{
		`{"seq":1,"password":"synthetic_parse_secret"}`,
		`{"seq":1,"type":"trade","sym":synthetic_parse_secret}`,
		`{"seq":"synthetic_parse_secret","type":"trade"}`,
	} {
		_, err := Parse([]byte(line))
		if err == nil {
			t.Fatalf("Parse(%s) succeeded", line)
		}
		if strings.Contains(err.Error(), "synthetic_parse_secret") {
			t.Fatalf("Parse(%s) error quotes the line: %v", line, err)
		}
	}
}

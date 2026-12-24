package history

import (
	"os"
	"strings"
	"testing"
)

// The upgrade of an existing volume gives md.trades_mv the query that a new
// volume gets.
func TestUpgradeHasTheQueryOfTheSchema(t *testing.T) {
	query := func(file, begin string) string {
		t.Helper()
		text, err := os.ReadFile("../../deploy/clickhouse/" + file)
		if err != nil {
			t.Fatal(err)
		}
		_, rest, ok := strings.Cut(string(text), begin)
		q, _, end := strings.Cut(rest, ";")
		if !ok || !end || !strings.Contains(q, "SELECT") {
			t.Fatalf("%s has no query after %q", file, begin)
		}
		return strings.TrimSpace(q)
	}
	schema := query("01-schema.sql", "VIEW IF NOT EXISTS md.trades_mv TO md.trades AS")
	if upgrade := query("upgrade-trade-ids.sql", "ALTER TABLE md.trades_mv MODIFY QUERY"); upgrade != schema {
		t.Errorf("upgrade-trade-ids.sql has\n%s\n01-schema.sql has\n%s", upgrade, schema)
	}
}

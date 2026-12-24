package spot

import (
	"encoding/json"
	"math"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/stats"
)

// params reads the parameters of one request. Every value is text, and a list
// is the text of a JSON array. The first problem stays in err. What a method
// returns after a problem has no meaning.
type params struct {
	values map[string]string
	err    *Error
}

// parseQuery splits a query string into parameters.
func parseQuery(raw string) (map[string]string, error) {
	q, err := url.ParseQuery(raw)
	if err != nil {
		return nil, badRequest(codeIllegalChars, "The query string is not well-formed.")
	}
	values := make(map[string]string, len(q))
	for name, v := range q {
		if len(v) > 1 {
			return nil, badRequest(codeTooManyParams, "A parameter was sent more than once.")
		}
		values[name] = v[0]
	}
	return values, nil
}

func (p *params) fail(err *Error) {
	if p.err == nil {
		p.err = err
	}
}

// only refuses parameters that are not in known, and empty ones.
func (p *params) only(known []string) {
	if len(known) == 0 && len(p.values) > 0 {
		p.fail(badRequest(codeTooManyParams, "This path takes no parameters, but the request has %d.", len(p.values)))
		return
	}
	read := 0
	for name := range p.values {
		if slices.Contains(known, name) {
			read++
		}
	}
	if read < len(p.values) {
		p.fail(badRequest(codeUnreadParams, "This path knows only %d of the %d parameters.", read, len(p.values)))
	}
	for _, name := range known {
		if v, sent := p.values[name]; sent && v == "" {
			p.fail(badRequest(codeEmptyParam, "The parameter %s has no value.", name))
		}
	}
}

func (p *params) has(name string) bool { return p.values[name] != "" }

// enum returns the value of a parameter that must be one of allowed, or "" if
// it was not sent. code is for another value.
func (p *params) enum(name string, code int, allowed ...string) string {
	v := p.values[name]
	if v != "" && !slices.Contains(allowed, v) {
		p.fail(badRequest(code, "The parameter %s has an unknown value.", name))
	}
	return v
}

// number returns a parameter that consists of digits, or byDefault if it was
// not sent.
func (p *params) number(name string, bits int, byDefault int64) int64 {
	v := p.values[name]
	if v == "" {
		return byDefault
	}
	for _, c := range v {
		if c < '0' || c > '9' {
			p.fail(badRequest(codeIllegalChars, "The parameter %s must consist of digits.", name))
			return byDefault
		}
	}
	n, err := strconv.ParseInt(v, 10, bits)
	if err != nil {
		p.fail(badRequest(codeOverflow, "The parameter %s does not fit into %d bits.", name, bits))
		return byDefault
	}
	return n
}

// limit returns the parameter limit, or byDefault if it was not sent. A value
// above highest counts as highest.
func (p *params) limit(byDefault, highest int) int {
	n := p.number("limit", 32, int64(byDefault))
	if n == 0 {
		p.fail(badRequest(codeBadParam, "The parameter limit must be at least 1."))
	}
	return min(int(n), highest)
}

const (
	// Times from this number on are in microseconds. As milliseconds, it is a
	// time in the year 5138, as microseconds one in 1973.
	fromMicroseconds = 100_000_000_000_000
	// latest is in the year 2116. A bar and a time zone fit behind it.
	latest = math.MaxInt64 / 2
)

// instant returns the first and the last nanosecond of the millisecond or
// microsecond in a parameter, or -1 if it was not sent.
func (p *params) instant(name string) (first, last int64) {
	n := p.number(name, 64, -1)
	if n < 0 {
		return -1, -1
	}
	unit := int64(time.Millisecond)
	if n >= fromMicroseconds {
		unit = int64(time.Microsecond)
	}
	first = min(n, latest/unit) * unit
	return first, first + unit - 1
}

// period returns the first and the last nanosecond that startTime and endTime
// include. A time that was not sent is -1.
func (p *params) period() (start, end int64) {
	start, _ = p.instant("startTime")
	_, end = p.instant("endTime")
	return start, end
}

// interval reads the mandatory parameter interval.
func (p *params) interval() stats.Interval {
	name := p.values["interval"]
	if name == "" {
		p.fail(badRequest(codeMandatoryParam, "This path needs the parameter interval."))
	}
	i, ok := stats.ParseInterval(name)
	if !ok {
		p.fail(badRequest(codeBadInterval, "The parameter interval has an unknown value."))
	}
	return i
}

// timeZone returns the offset from UTC in the parameter timeZone.
func (p *params) timeZone() time.Duration {
	if !p.has("timeZone") {
		return 0
	}
	offset, err := stats.ParseOffset(p.values["timeZone"])
	if err != nil {
		p.fail(badRequest(codeBadParam, "The parameter timeZone must be hours, or hours and minutes, from -12:00 to +14:00."))
	}
	return offset
}

func (p *params) windowSize() time.Duration {
	if !p.has("windowSize") {
		return 24 * time.Hour
	}
	size, ok := stats.ParseWindow(p.values["windowSize"])
	if !ok {
		p.fail(badRequest(codeBadParam, "The parameter windowSize must be 1m to 59m, 1h to 23h or 1d to 7d."))
	}
	return size
}

// list returns the strings in a JSON array.
func (p *params) list(name string) []string {
	var items []string
	if err := json.Unmarshal([]byte(p.values[name]), &items); err != nil || items == nil {
		p.fail(badRequest(codeIllegalChars, "The parameter %s must be a JSON array of strings.", name))
		return nil
	}
	if len(items) == 0 {
		p.fail(badRequest(codeEmptyParam, "The parameter %s has no value.", name))
	}
	return items
}

// selection says for which symbols a request asks.
type selection struct {
	names  []string // nil for all symbols
	single bool     // the parameter symbol was sent, not symbols
	status string   // of the symbols, "" for any
}

// A symbol has no lowercase letters. Its assets may have names in other scripts.
var symbolName = regexp.MustCompile(`^[\p{Lu}\p{Lt}\p{Lo}\p{M}\p{N}._-]{1,50}$`)

func (p *params) name(param, symbol string) {
	if !symbolName.MatchString(symbol) {
		p.fail(badRequest(codeIllegalChars, "The parameter %s has a character that no symbol has, or a name that is too long.", param))
	}
}

// symbol reads the mandatory parameter symbol, and symbolStatus.
func (p *params) symbol() selection {
	if !p.has("symbol") {
		p.fail(badRequest(codeMandatoryParam, "This path needs the parameter symbol."))
	}
	return p.symbols()
}

// symbols reads the parameters symbol, symbols and symbolStatus.
func (p *params) symbols() selection {
	sel := selection{single: p.has("symbol"), status: p.status()}
	switch {
	case p.has("symbol") && p.has("symbols"):
		p.fail(badRequest(codeBadCombination, "Use either symbol or symbols, not both."))
	case p.has("symbol"):
		sel.names = []string{p.values["symbol"]}
		p.name("symbol", sel.names[0])
	case p.has("symbols"):
		sel.names = p.list("symbols")
		seen := map[string]bool{}
		for _, name := range sel.names {
			p.name("symbols", name)
			if seen[name] {
				p.fail(badRequest(codeDuplicateSymbols, "The list in symbols names a symbol twice."))
			}
			seen[name] = true
		}
	}
	return sel
}

// tickers reads the parameters that all statistics of price changes have.
func (p *params) tickers() (sel selection, mini bool) {
	sel = p.symbols()
	if len(sel.names) > 100 {
		p.fail(badRequest(codeBadParam, "The list in symbols has more than 100 names."))
	}
	return sel, p.enum("type", codeBadTickerType, "FULL", "MINI") == "MINI"
}

// Every symbol of liquiflow has this status.
const trading = "TRADING"

func (p *params) status() string {
	return p.enum("symbolStatus", codeBadSymbolStatus, trading, "END_OF_DAY", "HALT", "BREAK", "CANCEL_ONLY")
}

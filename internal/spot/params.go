package spot

import (
	"encoding/json"
	"errors"
	"net/url"
	"regexp"
	"slices"
	"strconv"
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

// limit returns the parameter limit, or byDefault if it was not sent. A value
// above highest counts as highest.
func (p *params) limit(byDefault, highest int) int {
	v := p.values["limit"]
	if v == "" {
		return byDefault
	}
	for _, c := range v {
		if c < '0' || c > '9' {
			p.fail(badRequest(codeIllegalChars, "The parameter limit must consist of digits."))
			return byDefault
		}
	}
	n, err := strconv.ParseInt(v, 10, 32)
	switch {
	case errors.Is(err, strconv.ErrRange):
		p.fail(badRequest(codeOverflow, "The parameter limit does not fit into 32 bits."))
	case n == 0:
		p.fail(badRequest(codeBadParam, "The parameter limit must be at least 1."))
	default:
		return min(int(n), highest)
	}
	return byDefault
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

// Every symbol of liquiflow has this status.
const trading = "TRADING"

func (p *params) status() string {
	return p.enum("symbolStatus", codeBadSymbolStatus, trading, "END_OF_DAY", "HALT", "BREAK", "CANCEL_ONLY")
}

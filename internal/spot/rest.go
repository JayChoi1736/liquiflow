package spot

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/fanout"
)

// Prefix is what every path of the API begins with.
const Prefix = "/api/v3/"

// paths has the supported requests by their path after Prefix.
var paths = map[string]method{
	"ping":              {nil, (*API).ping},
	"time":              {nil, (*API).time},
	"exchangeInfo":      {[]string{"symbol", "symbols", "permissions", "showPermissionSets", "symbolStatus"}, (*API).exchangeInfo},
	"depth":             {[]string{"symbol", "limit", "symbolStatus"}, (*API).depth},
	"trades":            {[]string{"symbol", "limit"}, (*API).trades},
	"historicalTrades":  {[]string{"symbol", "limit", "fromId"}, (*API).historicalTrades},
	"aggTrades":         {[]string{"symbol", "fromId", "startTime", "endTime", "limit"}, (*API).aggTrades},
	"klines":            {[]string{"symbol", "interval", "startTime", "endTime", "timeZone", "limit"}, (*API).klines},
	"uiKlines":          {[]string{"symbol", "interval", "startTime", "endTime", "timeZone", "limit"}, (*API).klines},
	"avgPrice":          {[]string{"symbol"}, (*API).avgPrice},
	"ticker/24hr":       {[]string{"symbol", "symbols", "type", "symbolStatus"}, (*API).ticker24h},
	"ticker/tradingDay": {[]string{"symbol", "symbols", "timeZone", "type", "symbolStatus"}, (*API).tickerTradingDay},
	"ticker":            {[]string{"symbol", "symbols", "windowSize", "type", "symbolStatus"}, (*API).tickerWindow},
	"ticker/price":      {[]string{"symbol", "symbols", "symbolStatus"}, (*API).tickerPrice},
	"ticker/bookTicker": {[]string{"symbol", "symbols", "symbolStatus"}, (*API).tickerBook},
}

// replyTimeout is how long a client may take to read a reply. The reply counts
// against Options.Memory meanwhile.
const replyTimeout = 10 * time.Second

// ServeHTTP answers a request whose path begins with Prefix.
func (a *API) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	status := http.StatusOK
	body, release, err := a.respond(w.Header(), r)
	if err != nil {
		e := refusal(err)
		status = e.Status
		body, _ = json.Marshal(e)
	} else {
		defer release()
	}
	h := w.Header()
	h.Set("Content-Type", "application/json;charset=UTF-8")
	h.Set("Cache-Control", "no-store")
	h.Set("Content-Length", strconv.Itoa(len(body)))
	c := http.NewResponseController(w)
	now := time.Now()
	if r.ContentLength != 0 {
		// net/http reads a body before it writes the reply, and the client may
		// never send it. The server lifts this deadline before the next request.
		_ = c.SetReadDeadline(now.Add(replyTimeout / 2))
	}
	_ = c.SetWriteDeadline(now.Add(replyTimeout))
	w.WriteHeader(status)
	_, _ = w.Write(body)
	_ = c.Flush()
	// The next request on this connection can be a stream of /v1.
	_ = c.SetWriteDeadline(time.Time{})
}

// respond returns the body of a successful reply. The caller calls release when
// the client has it. h gets the headers about the request weight.
func (a *API) respond(h http.Header, r *http.Request) (body []byte, release func(), err error) {
	weight, answer, err := a.read(h, r)
	used, wait := a.weights.charge(fanout.ClientIP(r, a.opts.TrustedProxies), weight, time.Now())
	h.Set("X-MBX-USED-WEIGHT-1M", strconv.Itoa(used))
	if wait > 0 {
		h.Set("Retry-After", strconv.Itoa(wait))
		return nil, nil, &Error{
			Status: http.StatusTooManyRequests, Code: codeTooManyRequests,
			Msg: "This IP has used its weight of " + strconv.Itoa(a.opts.WeightLimit) + " for this minute. Retry-After says how long to wait.",
		}
	}
	if err != nil {
		return nil, nil, err
	}
	microseconds, err := timeUnit(r.Header.Get("X-MBX-TIME-UNIT"))
	if err != nil {
		return nil, nil, err
	}
	result, err := answer(r.Context())
	if err != nil {
		return nil, nil, err
	}
	body = result.AppendJSON(nil, microseconds)
	release, ok := a.opts.Memory.Reserve(len(body))
	if !ok {
		return nil, nil, errors.New("too many replies wait for their clients")
	}
	return body, release, nil
}

// read finds out what r asks for and what it costs, also if it is wrong.
func (a *API) read(h http.Header, r *http.Request) (weight int, answer answer, err error) {
	m, known := paths[strings.TrimPrefix(r.URL.Path, Prefix)]
	if !known {
		return 1, nil, &Error{Status: http.StatusNotFound, Code: codeUnsupported, Msg: "This path is not supported."}
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		h.Set("Allow", "GET, HEAD")
		return 1, nil, &Error{Status: http.StatusMethodNotAllowed, Code: codeUnsupported, Msg: "This path supports only GET."}
	}
	values, err := parseQuery(r.URL.RawQuery)
	if err != nil {
		return 1, nil, err
	}
	return a.plan(m, values)
}

// timeUnit reads the header X-MBX-TIME-UNIT.
func timeUnit(header string) (microseconds bool, err error) {
	switch header {
	case "", "MILLISECOND", "millisecond":
		return false, nil
	case "MICROSECOND", "microsecond":
		return true, nil
	}
	return false, badRequest(codeBadTimeUnit, "X-MBX-TIME-UNIT must be MILLISECOND or MICROSECOND.")
}

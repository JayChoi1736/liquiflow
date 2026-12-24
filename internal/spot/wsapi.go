package spot

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/gobwas/ws"

	"github.com/JayChoi1736/liquiflow/internal/fanout"
	"github.com/JayChoi1736/liquiflow/internal/sbe"
)

// WebSocketPath is the path of the WebSocket API.
const WebSocketPath = "/ws-api/v3"

const (
	openingWeight = 2   // of a new connection
	maxSBEID      = 254 // bytes of a request ID that fit into sbe.WebSocketResponse
)

// apiMethods has the requests of the WebSocket API. Their names differ from the
// paths of the REST API, and ticker.tradingDay and ticker have another rule for
// a request that names no symbol.
var apiMethods = map[string]method{
	"ping":              paths["ping"],
	"time":              paths["time"],
	"exchangeInfo":      paths["exchangeInfo"],
	"depth":             paths["depth"],
	"trades.recent":     paths["trades"],
	"trades.historical": paths["historicalTrades"],
	"trades.aggregate":  paths["aggTrades"],
	"klines":            paths["klines"],
	"uiKlines":          paths["uiKlines"],
	"avgPrice":          paths["avgPrice"],
	"ticker.24hr":       paths["ticker/24hr"],
	"ticker.tradingDay": {paths["ticker/tradingDay"].params, tickerTradingDay()},
	"ticker":            {paths["ticker"].params, tickerWindow("symbol", "symbols", "symbolStatus")},
	"ticker.price":      paths["ticker/price"],
	"ticker.book":       paths["ticker/bookTicker"],
}

// Handle adds the endpoints of the API to mux. The WebSocket API needs
// Options.Registry.
func (a *API) Handle(mux *http.ServeMux) {
	mux.Handle(Prefix, a)
	if a.opts.Registry != nil {
		mux.HandleFunc(WebSocketPath, a.ServeWebSocket)
	}
}

// apiSession is what the URL of a connection has set. It never changes.
type apiSession struct {
	api    *API
	client netip.Addr
	enc    encoding
	limits bool // replies have the rate limits
}

// ServeWebSocket opens a connection to the WebSocket API. Its refusals are in
// JSON, also if the client has asked for SBE.
func (a *API) ServeWebSocket(w http.ResponseWriter, r *http.Request) {
	ses := &apiSession{api: a, client: fanout.ClientIP(r, a.opts.TrustedProxies)}
	if _, wait := a.weights.charge(ses.client, openingWeight, time.Now()); wait > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(wait))
		writeError(w, a.overWeight())
		return
	}
	err := ses.configure(r.URL.RawQuery)
	if err == nil {
		err = a.market.Sync(r.Context()) // a load balancer can then find another gateway
	}
	if err != nil {
		writeError(w, refusal(err))
		return
	}
	// After an error, Accept has answered.
	_, _ = a.opts.Registry.Accept(w, r, fanout.ConnOptions{OnText: ses.onText, Session: ses, Refuse: refuseUpgrade})
}

func writeError(w http.ResponseWriter, e *Error) {
	w.Header().Set("Content-Type", typeJSON)
	w.WriteHeader(e.Status)
	_, _ = w.Write(e.AppendJSON(nil, false))
}

// refuseUpgrade answers for the registry.
func refuseUpgrade(w http.ResponseWriter, status int, reason string) {
	code := codeUnsupported
	switch status {
	case http.StatusTooManyRequests:
		code = codeTooManyRequests
	case http.StatusServiceUnavailable:
		code = codeUnavailable
	}
	writeError(w, &Error{Status: status, Code: code, Msg: reason})
}

// configure reads the parameters in the URL. It ignores unknown ones.
func (s *apiSession) configure(rawQuery string) error {
	values, err := parseQuery(rawQuery)
	if err != nil {
		return err
	}
	if s.enc.sbe, err = either(values, "responseFormat", "sbe", "json", false); err != nil {
		return err
	}
	if s.enc.sbe {
		switch schema := values["sbeSchemaId"] + ":" + values["sbeSchemaVersion"]; {
		case !schemaText.MatchString(schema):
			return badRequest(codeBadSBEHeader, "The parameters sbeSchemaId and sbeSchemaVersion must be numbers.")
		case schema != sbeSchema:
			return badSchema()
		}
	}
	if s.enc.micros, err = timeUnit("parameter timeUnit", values["timeUnit"]); err != nil {
		return err
	}
	s.limits, err = either(values, "returnRateLimits", "true", "false", true)
	return err
}

// either reports whether a parameter is yes. It can also be no, or missing.
func either(values map[string]string, name, yes, no string, byDefault bool) (bool, error) {
	v, sent := values[name]
	if sent && v != yes && v != no {
		return byDefault, badRequest(codeBadParam, "The parameter %s must be %s or %s.", name, yes, no)
	}
	return v == yes || !sent && byDefault, nil
}

// reply is an answer with what the client gets around it.
type reply struct {
	id     json.RawMessage // as the client has sent it, null if that was not valid
	result Result          // an *Error if the request has failed
	limits bool            // show the rate limits
	used   int             // weight of the client in this minute
}

// onText answers a request. The next one waits meanwhile, so the replies have
// the order of the requests.
func (s *apiSession) onText(c *fanout.Conn, msg []byte) {
	r := reply{id: json.RawMessage("null"), limits: s.limits}
	r.result = s.answer(msg, &r)
	err := s.send(c, r)
	if err != nil {
		r.result = refusal(err)
		err = s.send(c, r)
	}
	if errors.Is(err, fanout.ErrNoMemory) {
		c.Close(ws.StatusCode(1013), "no memory for the reply")
	}
}

// answer charges the client for a request, also for a wrong one, and returns
// the result or an *Error. It sets the other fields of r.
func (s *apiSession) answer(msg []byte, r *reply) Result {
	weight, answer, err := s.plan(msg, r)
	now := time.Now()
	used, wait := s.api.weights.charge(s.client, weight, now)
	r.used = used
	if wait > 0 {
		e := s.api.overWeight()
		e.Now, e.RetryAt = now.UnixNano(), (now.Unix()+int64(wait))*int64(time.Second)
		return e
	}
	if err != nil {
		return refusal(err)
	}
	result, err := answer(context.Background())
	if err != nil {
		return refusal(err)
	}
	return result
}

// plan finds out what a message asks for and what it costs. The names in it are
// case-sensitive, which the fields of a struct are not.
func (s *apiSession) plan(msg []byte, r *reply) (weight int, answer answer, err error) {
	var request, params map[string]json.RawMessage
	if json.Unmarshal(msg, &request) != nil || request == nil {
		return 1, nil, badRequest(codeBadJSON, "A request must be a JSON object.")
	}
	id, name := request["id"], request["method"]
	if _, err := strconv.ParseInt(string(id), 10, 64); err != nil && string(id) != "null" && !isString(id) {
		return 1, nil, badRequest(codeBadJSON, "The id must be an integer of 64 bits, a string or null.")
	}
	if s.enc.sbe && len(text(id)) > maxSBEID {
		return 1, nil, badRequest(codeBadJSON, "In an SBE session, the id must not be longer than %d bytes.", maxSBEID)
	}
	r.id = id
	if !isString(name) {
		return 1, nil, badRequest(codeBadJSON, "The method must be a string.")
	}
	if raw := request["params"]; raw != nil && json.Unmarshal(raw, &params) != nil {
		return 1, nil, badRequest(codeBadJSON, "The params must be an object.")
	}
	values := make(map[string]string, len(params))
	for param, v := range params {
		values[param] = text(v)
	}
	var wrong error
	r.limits, wrong = either(values, "returnRateLimits", "true", "false", r.limits)
	delete(values, "returnRateLimits")
	delete(values, "apiKey") // REST ignores the header X-MBX-APIKEY too
	m, known := apiMethods[strings.TrimPrefix(text(name), "v3/")]
	if !known {
		return 1, nil, badRequest(codeUnsupported, "This method is not supported.")
	}
	weight, answer, err = s.api.plan(m, values)
	return weight, answer, cmp.Or(err, wrong)
}

func isString(raw json.RawMessage) bool { return len(raw) > 0 && raw[0] == '"' }

// text returns a value of a request as it would stand in a URL: a string
// without its quotes, null as nothing, and anything else as its JSON.
func text(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) != nil {
		return string(raw)
	}
	return s
}

func (s *apiSession) send(c *fanout.Conn, r reply) error {
	body, err := s.encode(r)
	if err != nil {
		return err
	}
	return c.Send(fanout.NewFrame(s.enc.sbe, body))
}

func (s *apiSession) encode(r reply) ([]byte, error) {
	status, field := http.StatusOK, `,"result":`
	if e, failed := r.result.(*Error); failed {
		status, field = e.Status, `,"error":`
	}
	limit := s.api.opts.WeightLimit
	if s.enc.sbe {
		m := sbe.WebSocketResponse{Status: uint16(status), ID: text(r.id), Result: r.result}
		if r.limits && limit > 0 {
			m.RateLimits = []sbe.RateLimitUsage{{
				RateLimit: sbe.RateLimit{RateLimitType: sbe.RateLimitRequestWeight, Interval: sbe.IntervalMinute, IntervalNum: 1, RateLimit: int64(limit)},
				Current:   int64(r.used),
			}}
		}
		return m.AppendSBE(nil)
	}
	dst := append([]byte(`{"id":`), r.id...)
	dst = appendInt(dst, `,"status":`, int64(status))
	dst = r.result.AppendJSON(append(dst, field...), s.enc.micros)
	if r.limits {
		dst = append(dst, `,"rateLimits":[`...)
		if limit > 0 {
			dst = appendInt(dst, `{"rateLimitType":"REQUEST_WEIGHT","interval":"MINUTE","intervalNum":1,"limit":`, int64(limit))
			dst = appendInt(dst, `,"count":`, int64(r.used))
			dst = append(dst, '}')
		}
		dst = append(dst, ']')
	}
	return append(dst, '}'), nil
}

// shutdown returns the notice that the connection ends after the time left.
func (s *apiSession) shutdown(left time.Duration) *fanout.Frame {
	t := time.Now()
	if s.enc.sbe {
		body, _ := sbe.ServerShutdownEvent{EventTime: sbeTime(t.UnixNano())}.AppendSBE(nil) // it has no string or group
		return fanout.NewFrame(true, body)
	}
	unit := time.Millisecond
	if s.enc.micros {
		unit = time.Microsecond
	}
	body := appendShutdown([]byte(`{"event":`), t.UnixNano(), t.Add(left).UnixNano(), unit)
	return fanout.NewFrame(false, append(body, '}'))
}

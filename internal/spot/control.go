package spot

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/gobwas/ws"

	"github.com/JayChoi1736/liquiflow/internal/fanout"
)

// session is what a stream connection has set.
type session struct {
	streams *Streams
	sbe     bool          // its streams are SBE streams
	variant atomic.Uint32 // fanout.Variant that the client has chosen
	mu      sync.Mutex    // held while a request is handled
}

func (ses *session) current() fanout.Variant { return fanout.Variant(ses.variant.Load()) }

// dataVariant is the variant of its streams. An SBE stream has only one: its
// messages name their symbol and their type and have times in microseconds.
func (ses *session) dataVariant() fanout.Variant {
	if ses.sbe {
		return 0
	}
	return ses.current()
}

// publicName is the name of a stream for clients.
func publicName(st *fanout.Stream) string { return strings.TrimPrefix(st.Name(), sbePrefix) }

// controlRequest is a message of the client. The raw fields are nil if the
// client did not send them.
type controlRequest struct {
	method string
	params []json.RawMessage
	id     json.RawMessage
}

// controlError is an error reply. The documentation shows the id only in the
// reply for an unknown property. The replies that it does not list have it too.
type controlError struct {
	Code int             `json:"code"`
	Msg  string          `json:"msg"`
	ID   json.RawMessage `json:"id,omitempty"`
}

func invalidRequest(format string, args ...any) *controlError {
	return &controlError{Code: 2, Msg: "Invalid request: " + fmt.Sprintf(format, args...)}
}

func tooManyStreams(limit int, id json.RawMessage) *controlError {
	e := invalidRequest("too many streams, the limit is %d for each connection", limit)
	e.ID = id
	return e
}

// unavailable is the refusal of the REST API for data that is not proven.
func unavailable(err error, id json.RawMessage) *controlError {
	e := refusal(err)
	return &controlError{Code: e.Code, Msg: e.Msg, ID: id}
}

// methods are the control methods. A method returns the result as JSON.
var methods = map[string]func(*session, *fanout.Conn, controlRequest) (result string, e *controlError){
	"SUBSCRIBE":          (*session).subscribe,
	"UNSUBSCRIBE":        (*session).unsubscribe,
	"LIST_SUBSCRIPTIONS": (*session).list,
	"SET_PROPERTY":       (*session).setProperty,
	"GET_PROPERTY":       (*session).getProperty,
}

const methodNames = "`SUBSCRIBE`, `UNSUBSCRIBE`, `LIST_SUBSCRIPTIONS`, `SET_PROPERTY`, `GET_PROPERTY`"

// onText answers a message of the client.
func (ses *session) onText(c *fanout.Conn, msg []byte) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	var result string
	req, e := parseControl(msg)
	if e == nil {
		result, e = methods[req.method](ses, c, req)
	}
	var reply []byte
	if e != nil {
		reply, _ = json.Marshal(e) // the ID was parsed, so it is valid
	} else {
		reply = fmt.Appendf(nil, `{"result":%s,"id":%s}`, result, req.id)
	}
	if err := c.Send(fanout.NewFrame(false, reply)); errors.Is(err, fanout.ErrNoMemory) {
		// Without a reply the client would not know what it is subscribed to.
		c.Close(ws.StatusCode(1013), "no memory for the reply")
	}
}

func parseControl(msg []byte) (req controlRequest, e *controlError) {
	var valid json.RawMessage
	if err := json.Unmarshal(msg, &valid); err != nil {
		at := int64(len(msg))
		if syntax := (*json.SyntaxError)(nil); errors.As(err, &syntax) {
			at = syntax.Offset
		}
		return req, &controlError{Code: 3, Msg: "Invalid JSON: expected value at " + position(msg, at)}
	}
	d := json.NewDecoder(bytes.NewReader(msg))
	if t, _ := d.Token(); t != json.Delim('{') {
		return req, invalidRequest("expected an object at %s", position(msg, d.InputOffset()))
	}
	var method, params, id json.RawMessage
	methodEnd := int64(0)
	for d.More() {
		key, _ := d.Token()
		var value json.RawMessage
		_ = d.Decode(&value) // msg is valid
		switch key {
		case "method":
			method, methodEnd = value, d.InputOffset()
		case "params":
			params = value
		case "id":
			id = value
		}
	}
	_, _ = d.Token()
	if method == nil {
		return req, invalidRequest("missing field `method` at %s", position(msg, d.InputOffset()))
	}
	if json.Unmarshal(method, &req.method) != nil || methods[req.method] == nil {
		name := req.method
		if name == "" {
			name = string(method)
		}
		return req, invalidRequest("unknown variant `%.100s`, expected one of %s at %s", name, methodNames, position(msg, methodEnd))
	}
	var ok bool
	if req.id, ok = parseID(id); !ok {
		return req, invalidRequest("request ID must be an unsigned integer")
	}
	if params != nil && json.Unmarshal(params, &req.params) != nil {
		e := invalidRequest("params must be an array")
		e.ID = req.id
		return req, e
	}
	return req, nil
}

// position returns the place after the first n bytes of msg as the
// documentation shows it.
func position(msg []byte, n int64) string {
	read := msg[:n]
	return fmt.Sprintf("line %d column %d", 1+bytes.Count(read, []byte("\n")), len(read)-1-bytes.LastIndexByte(read, '\n'))
}

// idText also allows the hyphen, because a UUID with 36 characters has some.
var idText = regexp.MustCompile(`^[0-9A-Za-z_-]{1,36}$`)

// parseID accepts a signed integer of 64 bits, a short string and null. A
// missing ID is not valid. It returns the ID for the reply, without the escapes
// that a string may have.
func parseID(id json.RawMessage) (json.RawMessage, bool) {
	if _, err := strconv.ParseInt(string(id), 10, 64); err == nil || string(id) == "null" {
		return id, true
	}
	var text string
	if json.Unmarshal(id, &text) != nil || !idText.MatchString(text) {
		return nil, false
	}
	return json.RawMessage(`"` + text + `"`), true
}

// names returns the params as sorted names of streams.
func (req controlRequest) names() ([]string, *controlError) {
	names := make([]string, len(req.params))
	valid := req.params != nil
	for i, p := range req.params {
		valid = valid && p[0] == '"' && json.Unmarshal(p, &names[i]) == nil
	}
	if !valid {
		e := invalidRequest("params must be an array of stream names")
		e.ID = req.id
		return nil, e
	}
	slices.Sort(names)
	return slices.Compact(names), nil
}

func (ses *session) subscribe(c *fanout.Conn, req controlRequest) (string, *controlError) {
	names, e := req.names()
	if e != nil {
		return "", e
	}
	s := ses.streams
	// As in Streams.open, before the client learns that it is subscribed.
	if err := s.State.Sync(context.Background()); err != nil {
		return "", unavailable(err, req.id)
	}
	targets, err := s.find(names, ses.sbe)
	if err != nil {
		e := invalidRequest("%v", err)
		e.ID = req.id
		return "", e
	}
	switch err := s.subscribe(c, ses.dataVariant(), targets); {
	case errors.Is(err, fanout.ErrTooManyStreams):
		return "", tooManyStreams(s.Registry.Options().MaxStreams, req.id)
	case err != nil:
		return "", unavailable(err, req.id) // the connection ends, so nobody gets this
	}
	return "null", nil
}

func (ses *session) unsubscribe(c *fanout.Conn, req controlRequest) (string, *controlError) {
	names, e := req.names()
	if e != nil {
		return "", e
	}
	streams := slices.DeleteFunc(c.Streams(), func(st *fanout.Stream) bool {
		_, named := slices.BinarySearch(names, publicName(st))
		return !named
	})
	c.Unsubscribe(streams...)
	return "null", nil
}

func (ses *session) list(c *fanout.Conn, req controlRequest) (string, *controlError) {
	if len(req.params) > 0 {
		return "", invalidRequest("too many parameters")
	}
	names := []string{}
	for _, st := range c.Streams() {
		names = append(names, publicName(st))
	}
	result, _ := json.Marshal(names) // strings cannot fail
	return string(result), nil
}

func (ses *session) setProperty(c *fanout.Conn, req controlRequest) (string, *controlError) {
	if e := checkProperty(req, 2); e != nil {
		return "", e
	}
	v := ses.current() &^ combined
	switch {
	case len(req.params) == 2 && string(req.params[1]) == "true":
		v |= combined
	case len(req.params) == 2 && string(req.params[1]) == "false":
	default:
		return "", &controlError{Code: 1, Msg: "Invalid value type: expected Boolean"}
	}
	ses.variant.Store(uint32(v))
	_ = c.Subscribe(ses.dataVariant(), c.Streams()...) // adds none, so it fails only if the connection has ended
	return "null", nil
}

func (ses *session) getProperty(_ *fanout.Conn, req controlRequest) (string, *controlError) {
	if e := checkProperty(req, 1); e != nil {
		return "", e
	}
	return strconv.FormatBool(ses.current()&combined != 0), nil
}

// checkProperty checks that there are at most limit params and that the first
// one is the name of the only property.
func checkProperty(req controlRequest, limit int) *controlError {
	var name string
	switch {
	case len(req.params) == 0 || req.params[0][0] != '"':
		return invalidRequest("property name must be a string")
	case len(req.params) > limit:
		return invalidRequest("too many parameters")
	case json.Unmarshal(req.params[0], &name) != nil || name != "combined":
		return &controlError{Code: 0, Msg: "Unknown property", ID: req.id}
	}
	return nil
}

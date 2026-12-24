package spot

import (
	"errors"
	"fmt"
	"net/http"
)

// Error is a refusal as a client of the spot API gets it. The codes and their
// meaning are documented in
// https://github.com/binance/binance-spot-api-docs/blob/master/errors.md. That
// page says that messages can vary, so programs must look at the code.
type Error struct {
	Status int    `json:"-"` // of HTTP
	Code   int    `json:"code"`
	Msg    string `json:"msg"`
}

func (e *Error) Error() string { return fmt.Sprintf("%d: %s", e.Code, e.Msg) }

const (
	codeUnavailable      = -1001
	codeTooManyRequests  = -1003
	codeOverflow         = -1018
	codeUnsupported      = -1020
	codeIllegalChars     = -1100
	codeTooManyParams    = -1101
	codeMandatoryParam   = -1102
	codeUnreadParams     = -1104
	codeEmptyParam       = -1105
	codeBadInterval      = -1120
	codeBadSymbol        = -1121
	codeBadSymbolStatus  = -1122
	codeBadCombination   = -1128
	codeBadParam         = -1130
	codeBadTickerType    = -1139
	codeDuplicateSymbols = -1151
	codeBadTimeUnit      = -1194
	codeStatusMismatch   = -1220
)

func badRequest(code int, format string, args ...any) *Error {
	return &Error{Status: http.StatusBadRequest, Code: code, Msg: fmt.Sprintf(format, args...)}
}

// refusal returns err as the client gets it. What is not the client's fault
// can pass, so it is 503. /readyz shows the reason, which may name parts of the
// deployment.
func refusal(err error) *Error {
	if e, ok := errors.AsType[*Error](err); ok {
		return e
	}
	return &Error{
		Status: http.StatusServiceUnavailable, Code: codeUnavailable,
		Msg: "The market data is not available right now. Try again.",
	}
}

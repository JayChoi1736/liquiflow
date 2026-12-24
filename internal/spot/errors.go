package spot

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/JayChoi1736/liquiflow/internal/sbe"
)

// Error is a refusal as a client of the spot API gets it. The codes and their
// meaning are documented in
// https://github.com/binance/binance-spot-api-docs/blob/master/errors.md. That
// page says that messages can vary, so programs must look at the code.
type Error struct {
	Status int // of HTTP
	Code   int
	Msg    string
	// Now and RetryAt are times in Unix nanoseconds, or 0. The WebSocket API
	// has them in place of the header Retry-After.
	Now, RetryAt int64
}

func (e *Error) Error() string { return fmt.Sprintf("%d: %s", e.Code, e.Msg) }

// AppendJSON implements Result.
func (e *Error) AppendJSON(dst []byte, microseconds bool) []byte {
	dst = appendInt(dst, `{"code":`, int64(e.Code))
	dst = appendString(append(dst, `,"msg":`...), e.Msg)
	if e.RetryAt != 0 {
		dst = appendTime(append(dst, `,"data":{"serverTime":`...), e.Now, microseconds)
		dst = appendTime(append(dst, `,"retryAfter":`...), e.RetryAt, microseconds)
		dst = append(dst, '}')
	}
	return append(dst, '}')
}

// AppendSBE implements Result.
func (e *Error) AppendSBE(dst []byte) ([]byte, error) {
	return sbe.ErrorResponse{
		Code: int16(e.Code), Msg: e.Msg,
		ServerTime: when(e.RetryAt != 0, sbeTime(e.Now)), RetryAfter: when(e.RetryAt != 0, sbeTime(e.RetryAt)),
	}.AppendSBE(dst)
}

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
	codeBadJSON          = -1135
	codeBadTickerType    = -1139
	codeDuplicateSymbols = -1151
	codeBadSBEHeader     = -1152
	codeBadSchema        = -1153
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

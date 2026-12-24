package spot

import (
	"errors"

	"github.com/JayChoi1736/liquiflow/internal/sbe"
)

var errTODO = errors.New("no SBE form yet")

func (depth) AppendSBE(dst []byte) ([]byte, error)        { return dst, errTODO }
func (trades) AppendSBE(dst []byte) ([]byte, error)       { return dst, errTODO }
func (aggTrades) AppendSBE(dst []byte) ([]byte, error)    { return dst, errTODO }
func (klines) AppendSBE(dst []byte) ([]byte, error)       { return dst, errTODO }
func (avgPrice) AppendSBE(dst []byte) ([]byte, error)     { return dst, errTODO }
func (priceTicker) AppendSBE(dst []byte) ([]byte, error)  { return dst, errTODO }
func (bookTicker) AppendSBE(dst []byte) ([]byte, error)   { return dst, errTODO }
func (ticker) AppendSBE(dst []byte) ([]byte, error)       { return dst, errTODO }
func (exchangeInfo) AppendSBE(dst []byte) ([]byte, error) { return dst, errTODO }

func priceTickers(*fixed, []priceTicker) sbe.Message { return nil }
func bookTickers(*fixed, []bookTicker) sbe.Message   { return nil }
func tickersOf(day, mini bool) group[ticker]         { return nil }

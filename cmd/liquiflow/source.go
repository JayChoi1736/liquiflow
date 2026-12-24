package main

import (
	"errors"
	"fmt"
	"regexp"

	"github.com/JayChoi1736/liquiflow/internal/market"
)

var sourceName = regexp.MustCompile(`^[ck][0-9a-f]{15}$`)

// checkSource returns why a gateway that reads from -kafka or -stdin, or else
// from an engine, must not start with this -source. The first letter of a
// source says how its address is served, and an address cannot change that.
func checkSource(source string, kafka, stdin bool) error {
	switch {
	case source == "" || source == market.SourceAny:
		return nil
	case !sourceName.MatchString(source):
		return fmt.Errorf("-source %q is neither %q nor a source that --id-file-create has printed", source, market.SourceAny)
	case stdin:
		return errors.New("-stdin accepts only -source any, because a recording can be played again")
	case kafka && source[0] != 'k':
		return errors.New("this -source is for an engine without Kafka; use -connect")
	case !kafka && source[0] != 'c':
		return errors.New("this -source is for the Kafka log; use -kafka")
	}
	return nil
}

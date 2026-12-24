// lfcapacity calculates whether one gateway can serve 10,000 clients. Nobody
// has run that many: the inputs are sizes and counts from a replay of the
// engine's output, and times from short benchmarks of single operations.
// docs/capacity-10k.md explains the formulas.
//
//	go run ./cmd/lfcapacity
//
// The inputs are in inputs.json. scripts/capacity_inputs.sh measures them again.
package main

import (
	_ "embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"reflect"
	"slices"
	"strings"
)

//go:embed inputs.json
var measured []byte

var errTargets = errors.New("the reference load does not meet every target")

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, "lfcapacity:", err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("lfcapacity", flag.ContinueOnError)
	h := Host{}
	fs.IntVar(&h.Clients, "clients", 10_000, "clients on one gateway")
	fs.IntVar(&h.Cores, "cores", 12, "CPU cores of the gateway")
	fs.Float64Var(&h.Safety, "safety", 3, "factor for each measured time")
	fs.BoolVar(&h.Medians, "medians", false, "calculate with the median runs instead of the fastest")
	inputs := fs.String("inputs", "", "file with other inputs than the built-in ones")
	events := fs.String("events", "", "with -benchmarks: print new inputs; the file is the output of liquiflow-engine --rate 0")
	benches := fs.String("benchmarks", "", "with -events: print new inputs; the file is the output of the benchmarks")
	if err := fs.Parse(args); err != nil {
		return err
	}
	switch {
	case fs.NArg() > 0:
		return fmt.Errorf("unexpected argument %q", fs.Arg(0))
	case h.Clients < 1 || h.Cores < 1 || !(h.Safety > 0):
		return errors.New("-clients, -cores and -safety must be positive")
	case (*events == "") != (*benches == ""):
		return errors.New("-events and -benchmarks need each other")
	case *events != "":
		return writeInputs(*events, *benches, out)
	}

	data := measured
	if *inputs != "" {
		var err error
		if data, err = os.ReadFile(*inputs); err != nil {
			return err
		}
	}
	in, err := parseInputs(data)
	if err != nil {
		return err
	}
	if !report(out, in, h) {
		return errTargets
	}
	return nil
}

func parseInputs(data []byte) (*Inputs, error) {
	in := &Inputs{}
	if err := json.Unmarshal(data, in); err != nil {
		return nil, fmt.Errorf("inputs: %w", err)
	}
	bad := notPositive(reflect.ValueOf(*in), "")
	for i, l := range in.Loads {
		bad = append(bad, notPositive(reflect.ValueOf(l), fmt.Sprintf("loads[%d].", i))...)
	}
	if bad != nil {
		return nil, fmt.Errorf("inputs: missing or not positive: %s", strings.Join(bad, ", "))
	}
	if len(in.Loads) == 0 || in.Loads[0].Name != scenarios[0].name {
		return nil, fmt.Errorf("inputs: the first load must be %q", scenarios[0].name)
	}
	for i, l := range in.Loads {
		n := len(l.Ready)
		if float64(n) < l.BusiestMessages || !(l.Ready[0] >= 0) || !slices.IsSorted(l.Ready) || l.Ready[n-1] > 1 {
			return nil, fmt.Errorf("inputs: loads[%d].ready_ms must have busiest_messages or more times from 0 to 1000 in ascending order", i)
		}
		if l.Share > 1 {
			return nil, fmt.Errorf("inputs: loads[%d].share is more than 1", i)
		}
	}
	return in, nil
}

// notPositive returns the names of the numbers in a struct that are not
// positive. One that the file does not have is 0, which would lower the result.
func notPositive(v reflect.Value, prefix string) (names []string) {
	for field, f := range v.Fields() {
		name := prefix + field.Tag.Get("json")
		switch {
		case f.Kind() == reflect.Struct:
			names = append(names, notPositive(f, name+".")...)
		case f.Kind() == reflect.Float64 && !(f.Float() > 0):
			names = append(names, name)
		}
	}
	return names
}

func writeInputs(events, benches string, out io.Writer) error {
	f, err := os.Open(events)
	if err != nil {
		return err
	}
	defer f.Close()
	recorded, err := readRun(f)
	if err != nil {
		return fmt.Errorf("%s: %w", events, err)
	}
	g, err := os.Open(benches)
	if err != nil {
		return err
	}
	defer g.Close()
	b, err := readBenchmarks(g)
	if err != nil {
		return fmt.Errorf("%s: %w", benches, err)
	}
	in, err := measure(recorded, b)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(out)
	enc.SetIndent("", "\t")
	return enc.Encode(in)
}

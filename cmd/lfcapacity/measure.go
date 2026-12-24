package main

import (
	"bufio"
	"fmt"
	"io"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/fanout"
)

// benchmarks is the output of `go test -bench`.
type benchmarks struct {
	cpu string
	// runs has one value for each run, by the name of the benchmark and the unit.
	runs map[string]map[string][]float64
}

// processors is what the testing package adds to the name of a benchmark.
var processors = regexp.MustCompile(`-\d+$`)

func readBenchmarks(r io.Reader) (*benchmarks, error) {
	b := &benchmarks{runs: map[string]map[string][]float64{}}
	lines := bufio.NewScanner(r)
	for lines.Scan() {
		if cpu, ok := strings.CutPrefix(lines.Text(), "cpu: "); ok {
			b.cpu = cpu
		}
		f := strings.Fields(lines.Text())
		if len(f) < 4 || !strings.HasPrefix(f[0], "Benchmark") {
			continue
		}
		name := processors.ReplaceAllString(f[0], "")
		if b.runs[name] == nil {
			b.runs[name] = map[string][]float64{}
		}
		for i := 2; i+1 < len(f); i += 2 {
			v, err := strconv.ParseFloat(f[i], 64)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", name, err)
			}
			b.runs[name][f[i+1]] = append(b.runs[name][f[i+1]], v)
		}
	}
	return b, lines.Err()
}

func median(v []float64) float64 {
	v = slices.Sorted(slices.Values(v))
	return (v[(len(v)-1)/2] + v[len(v)/2]) / 2
}

// timingRuns is the number of replays at the reference load that measure the
// time of each action.
const timingRuns = 5

// measure returns the inputs from the output of an engine and of the
// benchmarks.
func measure(run engineRun, b *benchmarks) (*Inputs, error) {
	in := &Inputs{}
	in.Source.Actions = len(run.actions)
	in.Source.CPU, in.Source.Go = b.cpu, runtime.Version()
	in.Source.Date = time.Now().Format(time.DateOnly)

	var missing []string
	runs := func(name, unit string) []float64 {
		v := b.runs[name][unit]
		if len(v) == 0 {
			missing = append(missing, name+" "+unit)
			return []float64{0}
		}
		return v
	}
	cost := func(name, unit string) Cost {
		v := runs(name, unit)
		return Cost{Fastest: slices.Min(v), Median: median(v)}
	}
	size := func(name, unit string) float64 { return median(runs(name, unit)) }
	// With one processor, a write costs less. See BenchmarkDeliver.
	const deliver = "BenchmarkDeliver/processors=all/batch="
	t, s := &in.Times, &in.Bytes
	t.Push = cost("BenchmarkPublish/receivers=10000", "ns/receiver")
	t.Wake = cost("BenchmarkWake", "ns/receiver")
	t.Write1 = cost(deliver+"1", "cpu-ns/write")
	t.Write3 = cost(deliver+"3", "cpu-ns/write")
	t.Write11 = cost(deliver+"11", "cpu-ns/write")
	t.Pong = cost("BenchmarkPong", "cpu-ns/pong")
	t.Open = cost("BenchmarkOpen", "cpu-ns/conn")
	t.Collect = cost("BenchmarkCollect", "cpu-ns/cycle")
	t.CollectPause = cost("BenchmarkCollect", "pause-ns/cycle")
	s.JSONHeap = size("BenchmarkIdleClient/json", "heap-B/conn")
	s.SBEHeap = size("BenchmarkIdleClient/sbe", "heap-B/conn")
	s.FullHeap = size("BenchmarkIdleConnection/streams=1024", "heap-B/conn")
	s.Stack = max(size("BenchmarkIdleClient/json", "busy-stack-B/conn"), size("BenchmarkIdleClient/sbe", "busy-stack-B/conn"))
	s.Delivery = size(deliver+"3", "B/delivery")
	s.CollectHeap = size("BenchmarkCollect", "live-B")
	in.DeliveryAllocs = size(deliver+"3", "allocs/delivery")
	if missing != nil {
		return nil, fmt.Errorf("the benchmark output has no %s", strings.Join(missing, ", "))
	}

	recordings := map[float64]*recording{} // by actions per second
	flush := fanout.DefaultOptions().FlushInterval
	for _, sc := range scenarios {
		rec := recordings[sc.actions]
		if rec == nil {
			var err error
			if rec, err = replay(run, sc.actions, history); err != nil {
				return nil, err
			}
			recordings[sc.actions] = rec
		}
		in.Loads = append(in.Loads, rec.load(sc, flush))
	}

	first := recordings[scenarios[0].actions]
	s.Market, s.ActionGarbage, s.AllStreams = first.market, first.garbage, first.all
	timed := []*recording{first}
	for len(timed) < timingRuns {
		rec, err := replay(run, scenarios[0].actions, history)
		if err != nil {
			return nil, err
		}
		timed = append(timed, rec)
	}
	t.Action, t.SlowestAction = actionTimes(timed)
	return in, nil
}

// actionTimes returns the average time of an action and the time of the slowest
// one. The runs have the same actions, so what makes one of them slow in only
// one run is the machine.
func actionTimes(runs []*recording) (average, slowest Cost) {
	n := len(runs[0].apply)
	for i := range n {
		var v []float64
		for _, r := range runs {
			v = append(v, float64(r.apply[i]))
		}
		fastest, middle := slices.Min(v), median(v)
		average.Fastest += fastest / float64(n)
		average.Median += middle / float64(n)
		slowest.Fastest = max(slowest.Fastest, fastest)
		slowest.Median = max(slowest.Median, middle)
	}
	return average, slowest
}

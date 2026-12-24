package main

import (
	"fmt"
	"io"
	"strings"
	"text/tabwriter"

	"github.com/JayChoi1736/liquiflow/internal/fanout"
)

// report prints the calculation. It returns whether the reference load meets
// every target.
func report(out io.Writer, in *Inputs, h Host) bool {
	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	defer w.Flush()
	line := func(format string, args ...any) { fmt.Fprintf(w, format+"\n", args...) }
	clients := float64(h.Clients)
	ref := in.Loads[0]
	r := in.calculate(h, ref)
	const mib, gib = 1 << 20, 1 << 30

	line("Calculation for %d clients on one gateway with %d cores. Nobody has run this many clients.", h.Clients, h.Cores)
	runs := "fastest"
	if h.Medians {
		runs = "median"
	}
	line("Measured times: the %s run times a safety factor of %g. Inputs of %s, %s, %s.", runs, h.Safety, in.Source.Date, in.Source.CPU, in.Source.Go)

	line("\nINPUTS\tfastest\tmedian\t")
	t, b := in.Times, in.Bytes
	for _, c := range []struct {
		name string
		Cost
	}{
		{"queue a frame for one of 10,000 receivers", t.Push},
		{"queue a frame and wake the writer", t.Wake},
		{"one write of 1 frame", t.Write1},
		{"one write of 3 frames", t.Write3},
		{"one write of 11 frames", t.Write11},
		{"a ping and its pong", t.Pong},
		{"accept a connection", t.Open},
		{"apply and encode an average action", t.Action},
		{"apply and encode the slowest action", t.SlowestAction},
	} {
		line("%s\t%.0f ns\t%.0f ns\t", c.name, c.Fastest, c.Median)
	}
	line("one garbage collection of %.0f MiB\t%.0f ms\t%.0f ms\tCPU time", b.CollectHeap/mib, t.Collect.Fastest/1e6, t.Collect.Median/1e6)
	line("its pauses\t%.0f µs\t%.0f µs\t", t.CollectPause.Fastest/1e3, t.CollectPause.Median/1e3)
	line("heap of an idle JSON connection\t%.0f B\t\t3 streams", b.JSONHeap)
	line("heap of an idle SBE connection\t%.0f B\t\t3 streams", b.SBEHeap)
	line("heap of an idle connection\t%.0f B\t\t1,024 streams", b.FullHeap)
	line("stack of a connection that has worked\t%.0f B\t\t", b.Stack)
	line("allocated for each delivery\t%.1f B\t\t%.3f allocations", b.Delivery, in.DeliveryAllocs)

	line("\nREFERENCE LOAD\tone client\tall clients\t")
	line("%s", ref.Streams)
	line("messages per second\t%.1f\t%.2f million\tat most %.0f for each client", ref.Messages, clients*ref.Messages/1e6, ref.BusiestMessages)
	line("payload per second\t%.0f B\t%.0f MB\t%.1f B for each message", ref.Payload, clients*ref.Payload/1e6, ref.Payload/ref.Messages)
	line("on the network\t%.0f B/s\t%.2f Gbit/s\tat most %.2f Gbit/s", ref.wire(), clients*ref.wire()*8/1e9, r.Network/1e9)
	line("writes per second\t%.1f\t%.0f\tat most %.0f for each client", ref.Writes, clients*ref.Writes, ref.BusiestWrites)

	line("\nMEMORY, every budget full\t\t")
	m := r.Memory
	line("limit of the Go runtime\t%.2f GiB\tlive %.2f GiB: common %.0f MiB, connections %.0f MiB", m.Runtime/gib, m.live()/gib, m.Common/mib, m.Conns/mib)
	line("program outside of the runtime\t%.2f GiB\t", float64(programBudget)/gib)
	line("socket buffers\t%.2f GiB\t", m.Buffers/gib)
	line("socket structures\t%.2f GiB\t", m.Sockets/gib)
	line("total\t%.2f GiB\twith healthy clients the Go runtime needs %.2f GiB", m.total()/gib, in.usual(h)/gib)

	line("\nCPU CORES\taverage\tbusiest second")
	line("writes\t%.1f\t%.1f", r.CPU.Writes, r.Busiest.Writes)
	line("apply and encode\t%.2f\t%.2f", r.CPU.Feed, r.Busiest.Feed)
	line("pings\t%.2f\t%.2f", r.CPU.Pings, r.Busiest.Pings)
	line("garbage collector\t%.2f\t%.2f", r.CPU.Collector, r.Busiest.Collector)
	line("total\t%.1f\t%.1f", r.CPU.total(), r.Busiest.total())
	line("With every memory budget full, a collection runs every %.1f s and takes %.2f s.", r.Collector.Every, r.Collector.Marks)
	accept := float64(fanout.DefaultOptions().AcceptRate)
	line("After a restart, all clients connect again in %.0f s. That takes %.1f cores more.", clients/accept, accept*h.seconds(t.Open))

	line("\nWORST FAN-OUT DELAY of a healthy client\t\t")
	d := r.Delay
	ready := ref.Ready[d.Messages-1]
	line("until the message is in every queue\t%.0f ms\t%d messages that become ready within %.0f ms", d.Feed*1e3, d.Messages, ready*1e3)
	line("flush interval, or the round before\t%.0f ms\t", d.Wait*1e3)
	line("two rounds\t%.0f ms\t%.1f frames in each write", 2*d.Round*1e3, d.Frames)
	line("timers, scheduler, collector pauses\t%.0f ms\tassumed", runtimeLag*1e3)
	line("total\t%.0f ms\t", d.total()*1e3)
	line("The goroutine that queues the messages is busy for %.0f%% of the busiest second.", in.feedBusy(h, ref)*100)

	line("\nTARGETS, reference load\tcalculated\tlimit\t")
	for _, c := range r.Checks {
		verdict := "ok"
		if !c.ok() {
			verdict = "MISSED"
		}
		line("%s\t"+c.Format+"\t"+c.Format+"\t%s", c.Name, c.Value, c.Target, verdict)
	}
	line("The cores are enough up to a safety factor of %.1f, the delay up to %.1f.", in.room(h, ref, "cores"), in.room(h, ref, "fan-out delay (ms)"))

	line("\nOTHER LOADS\tmessages\tGbit/s\tcores\tdelay\t")
	for _, l := range in.Loads {
		r := in.calculate(h, l)
		verdict := "ok"
		if missed := r.failed(); missed != nil {
			verdict = "missed: " + strings.Join(missed, ", ")
		}
		line("%s\t%.1f\t%.2f\t%.1f\t%.0f ms\t%s", l.Name, l.Messages, r.Network/1e9, r.Busiest.total(), r.Delay.total()*1e3, verdict)
	}
	line("Messages are for one client and second, the other values for the busiest second.")

	if missed := r.failed(); missed != nil {
		line("\nFAIL: the reference load misses %s", strings.Join(missed, ", "))
		return false
	}
	line("\nPASS: by calculation, the reference load meets every target")
	return true
}

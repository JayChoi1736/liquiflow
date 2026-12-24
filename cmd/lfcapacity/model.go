package main

import (
	"math"
	"sort"

	"github.com/JayChoi1736/liquiflow/internal/budget"
	"github.com/JayChoi1736/liquiflow/internal/fanout"
)

// The targets of docs/spot-api-architecture.md, section 8.
const (
	targetMemory  = 4 << 30 // bytes
	targetDelay   = 0.250   // seconds
	targetNetwork = 10e9    // bits per second
)

// What the calculation assumes. docs/capacity-10k.md gives the reasons.
const (
	markShare  = 0.25  // of the cores, which the garbage collector uses while it marks
	runtimeLag = 0.050 // seconds for timers, the scheduler and pauses of the collector
	logBatch   = 0.010 // seconds in which lfbridge collects events for Kafka, the default of its client

	requestMemory = 256 << 20 // the default of -request-memory
	journalBytes  = 16 << 20  // the default of -journal-mb
	frameBudget   = 64 << 20  // shared frames that slow clients still hold
	kafkaBudget   = 64 << 20
	marketBudget  = 80 << 20 // books, trades, bars and the journal of /v1
	heapBudget    = 64 << 10 // for each connection; TestIdleConnectionHeap in internal/fanout checks it
	stackBudget   = 16 << 10 // for each connection
	socketBudget  = 4 << 10  // structures of the kernel for each connection
	programBudget = 64 << 20 // outside of the Go runtime
	mergedBooks   = 41e6     // bytes of three books with 50,000 levels each, in all variants
)

var flushInterval = fanout.DefaultOptions().FlushInterval.Seconds()

// Cost is a measured time in nanoseconds.
type Cost struct {
	Fastest float64 `json:"fastest"` // of all runs
	Median  float64 `json:"median"`
}

// Inputs are the measured values.
type Inputs struct {
	Source struct {
		Actions int    `json:"actions"` // of the engine, with seed 1
		CPU     string `json:"cpu"`
		Go      string `json:"go"`
		Date    string `json:"date"`
	} `json:"source"`

	Times struct {
		Push          Cost `json:"push"`     // queue a shared frame for one of 10,000 receivers
		Wake          Cost `json:"wake"`     // the same, and wake its writer
		Write1        Cost `json:"write_1"`  // one write of 1 frame
		Write3        Cost `json:"write_3"`  // of 3 frames
		Write11       Cost `json:"write_11"` // of 11 frames
		Pong          Cost `json:"pong"`     // one frame in each direction
		Open          Cost `json:"open"`     // accept a connection with three streams
		Action        Cost `json:"action"`   // apply an action and encode every variant of every stream
		SlowestAction Cost `json:"slowest_action"`
		Collect       Cost `json:"collect"`       // CPU time of one garbage collection of CollectHeap
		CollectPause  Cost `json:"collect_pause"` // in which the world stops
	} `json:"nanoseconds"`

	Bytes struct {
		JSONHeap      float64 `json:"json_heap"` // of an idle connection with three streams
		SBEHeap       float64 `json:"sbe_heap"`
		FullHeap      float64 `json:"full_heap"` // of one with 1,024 streams
		Stack         float64 `json:"stack"`     // of a connection that has just worked
		Market        float64 `json:"market"`    // books, trades and bars with a full history
		ActionGarbage float64 `json:"action_garbage"`
		Delivery      float64 `json:"delivery"`       // allocated for one receiver of a shared frame
		AllStreams    float64 `json:"all_per_second"` // every variant of every stream
		CollectHeap   float64 `json:"collect_heap"`
	} `json:"bytes"`
	DeliveryAllocs float64 `json:"delivery_allocs"`

	Loads []Load `json:"loads"`
}

// Host is the gateway that the calculation is for.
type Host struct {
	Clients, Cores int
	Safety         float64 // factor for each measured time
	Medians        bool    // use the median runs, not the fastest
}

func (h Host) seconds(c Cost) float64 {
	ns := c.Fastest
	if h.Medians {
		ns = c.Median
	}
	return h.Safety * ns / 1e9
}

// write returns the time of one write with this many frames, on the lines
// through the three measured points.
func (h Host) write(in *Inputs, frames float64) float64 {
	t1, t3, t11 := h.seconds(in.Times.Write1), h.seconds(in.Times.Write3), h.seconds(in.Times.Write11)
	if frames <= 3 {
		return t1 + (t3-t1)*(max(frames, 1)-1)/2
	}
	return t3 + (t11-t3)*(frames-3)/8
}

// CPU is a number of cores.
type CPU struct{ Writes, Feed, Pings, Collector float64 }

func (c CPU) total() float64 { return c.Writes + c.Feed + c.Pings + c.Collector }

// cpu returns the cores for a second with these messages and writes of each
// client. The time of a write contains the time to queue its frames.
func (in *Inputs) cpu(h Host, l Load, messages, writes float64) CPU {
	return CPU{
		Writes:    float64(h.Clients) * writes * h.write(in, messages/writes),
		Feed:      l.Actions * h.seconds(in.Times.Action),
		Pings:     float64(h.Clients) / fanout.DefaultOptions().PingInterval.Seconds() * h.seconds(in.Times.Pong),
		Collector: in.collector(h, l).Cores,
	}
}

// feed returns how long the goroutine of the feed needs from the arrival of an
// event until its last message is in every queue, in the worst case, and the
// number of messages that become ready together in this case.
//
// n messages need at least the time Ready[n-1] to become ready. When the last of
// them arrives, the feed still has the work of all of them, less the time that
// has passed since the first one. The log can shorten this time by logBatch,
// because it delivers the events of a batch together.
func (in *Inputs) feed(h Host, l Load) (delay float64, messages int) {
	for i, ready := range l.Ready {
		passed := max(0, ready-logBatch)
		if d := in.feedWork(h, l, i+1) - passed; d > delay {
			delay, messages = d, i+1
		}
	}
	if in.feedBusy(h, l) > 1 {
		return math.Inf(1), len(l.Ready)
	}
	return delay, messages
}

// feedBusy returns the part of the busiest second in which the feed works.
func (in *Inputs) feedBusy(h Host, l Load) float64 { return in.feedWork(h, l, len(l.Ready)) }

// feedWork returns the time that the feed needs for the shortest period in which
// n messages become ready: it applies the actions, encodes the messages, queues
// them for every client that has the stream, and wakes the writers.
func (in *Inputs) feedWork(h Host, l Load, n int) float64 {
	clients := float64(h.Clients) * l.Share
	push, wake := h.seconds(in.Times.Push), h.seconds(in.Times.Wake)
	actions := math.Floor((l.Ready[n-1]+logBatch)*l.Actions + 1e-6) // besides the slowest one
	work := h.seconds(in.Times.SlowestAction) + actions*h.seconds(in.Times.Action) + clients*float64(n)*push

	// A writer that has just written sleeps until the next message, and then
	// until its flush interval ends. So it is woken twice at the start, and once
	// more in each flush interval until the end of the work.
	total := work
	for {
		wakes := (2 + math.Floor(max(total, l.Ready[n-1])/flushInterval)) / l.Share
		next := work + clients*min(wakes, float64(n))*(wake-push)
		if next <= total {
			return total
		}
		total = next
	}
}

// Delay is the time in seconds from the moment in which the gateway has read an
// event until the kernel has taken its message for the last healthy client.
type Delay struct {
	Feed     float64 // until the message is in every queue
	Messages int     // that became ready together in the worst case
	Wait     float64 // for the flush interval, or for the round before if it takes longer
	Frames   float64 // in each write of a round
	Round    float64 // every client writes once
}

func (d Delay) total() float64 { return d.Feed + d.Wait + 2*d.Round + runtimeLag }

func (in *Inputs) delay(h Host, l Load) Delay {
	var d Delay
	d.Feed, d.Messages = in.feed(h, l)
	// The writers have the cores that the garbage collector and the feed leave.
	cores := float64(h.Cores)*(1-markShare) - 1
	if math.IsInf(d.Feed, 1) || cores <= 0 {
		d.Feed, d.Wait, d.Round = math.Inf(1), math.Inf(1), math.Inf(1)
		return d
	}
	for wait := flushInterval; wait-d.Wait > 1e-9; wait = max(flushInterval, d.Round) {
		if wait > fanout.DefaultOptions().MaxQueueAge.Seconds() {
			d.Wait, d.Round = math.Inf(1), math.Inf(1) // the queues grow until the clients are closed
			break
		}
		d.Wait = wait
		// What the feed queues during the wait can have been ready for as long as
		// the feed and the log can delay it.
		ready := sort.SearchFloat64s(l.Ready, wait+d.Feed+logBatch+1e-9)
		d.Frames = max(1, float64(ready)*l.Share)
		d.Round = float64(h.Clients) * h.write(in, d.Frames) / cores
	}
	return d
}

// Memory is in bytes.
type Memory struct {
	Common  float64 // for all clients together
	Conns   float64 // heap, stacks and queues of the connections
	Runtime float64 // the limit of the Go runtime
	Buffers float64 // of the sockets, all full
	Sockets float64 // structures of the kernel
}

// live is what the garbage collector cannot free if every limit is reached.
func (m Memory) live() float64 { return m.Common + m.Conns }

func (m Memory) total() float64 { return m.Runtime + programBudget + m.Buffers + m.Sockets }

func (h Host) memory() Memory {
	clients := float64(h.Clients)
	return Memory{
		Common:  requestMemory + frameBudget + kafkaBudget + marketBudget,
		Conns:   clients * (heapBudget + stackBudget + float64(fanout.QueueBytes)),
		Runtime: budget.GoMemory,
		Buffers: clients * 2 * (fanout.SendBuffer + fanout.ReceiveBuffer), // Linux doubles the sizes
		Sockets: clients * socketBudget,
	}
}

// slowFrames is the part of frameBudget that a client uses if it holds every
// frame until the age limit.
func (in *Inputs) slowFrames() float64 {
	return in.Bytes.AllStreams*fanout.DefaultOptions().MaxQueueAge.Seconds() + mergedBooks
}

// usual returns the memory of the Go runtime while all clients are healthy.
// The heap grows to twice its live size before a collection.
func (in *Inputs) usual(h Host) float64 {
	conn := max(in.Bytes.JSONHeap, in.Bytes.SBEHeap) + in.Bytes.Stack
	return 2 * (in.Bytes.Market + journalBytes + float64(h.Clients)*conn)
}

// Collector is the work of the garbage collector while every memory limit is
// reached.
type Collector struct {
	Every float64 // seconds from one collection to the next
	Marks float64 // seconds that one takes
	Cores float64 // on average
}

func (in *Inputs) collector(h Host, l Load) Collector {
	m := h.memory()
	garbage := l.Actions*in.Bytes.ActionGarbage + float64(h.Clients)*l.Messages*in.Bytes.Delivery
	cpu := h.seconds(in.Times.Collect) * m.live() / in.Bytes.CollectHeap
	every := (m.Runtime - m.live()) / garbage
	return Collector{Every: every, Marks: cpu / (markShare * float64(h.Cores)), Cores: cpu / every}
}

// Result is the calculation for one load.
type Result struct {
	CPU, Busiest CPU // on average, and in the busiest second
	Delay        Delay
	Memory       Memory
	Collector    Collector
	Network      float64 // bits per second in the busiest second
	Checks       []Check
}

// Check compares a value with its target.
type Check struct {
	Name          string
	Value, Target float64
	Format        string // of both
}

func (c Check) ok() bool { return c.Value <= c.Target }

// failed returns the names of the checks that have failed.
func (r *Result) failed() (names []string) {
	for _, c := range r.Checks {
		if !c.ok() {
			names = append(names, c.Name)
		}
	}
	return names
}

func (in *Inputs) calculate(h Host, l Load) *Result {
	m := h.memory()
	r := &Result{
		CPU:       in.cpu(h, l, l.Messages, l.Writes),
		Busiest:   in.cpu(h, l, l.BusiestMessages, l.BusiestWrites),
		Delay:     in.delay(h, l),
		Memory:    m,
		Collector: in.collector(h, l),
		Network:   float64(h.Clients) * l.BusiestWire * 8,
	}
	b := in.Bytes
	r.Checks = []Check{
		{"clients", float64(h.Clients), float64(fanout.DefaultOptions().MaxConnections), "%.0f"},
		{"memory (GiB)", m.total() / (1 << 30), targetMemory / (1 << 30), "%.2f"},
		{"fan-out delay (ms)", r.Delay.total() * 1e3, targetDelay * 1e3, "%.0f"},
		{"cores", r.Busiest.total(), float64(h.Cores), "%.1f"},
		{"network (Gbit/s)", r.Network / 1e9, targetNetwork / 1e9, "%.2f"},
		// The memory above is the result only while these hold.
		{"live Go memory (MiB)", m.live() / (1 << 20), m.Runtime / (1 << 20), "%.0f"},
		{"frames of slow clients (MiB)", in.slowFrames() / (1 << 20), frameBudget / (1 << 20), "%.0f"},
		{"market data (MiB)", (b.Market + journalBytes) / (1 << 20), marketBudget / (1 << 20), "%.0f"},
		{"heap per connection (KiB)", max(b.JSONHeap, b.SBEHeap, b.FullHeap) / (1 << 10), heapBudget / (1 << 10), "%.1f"},
		{"stack per connection (KiB)", b.Stack / (1 << 10), stackBudget / (1 << 10), "%.1f"},
	}
	return r
}

// room returns the largest safety factor with which the check still passes.
func (in *Inputs) room(h Host, l Load, name string) float64 {
	low, high := 0.0, 100.0
	for high-low > 0.001 {
		h.Safety = (low + high) / 2
		passed := true
		for _, c := range in.calculate(h, l).Checks {
			passed = passed && (c.Name != name || c.ok())
		}
		if passed {
			low = h.Safety
		} else {
			high = h.Safety
		}
	}
	return low
}

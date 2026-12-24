package stats

import (
	"fmt"
	"regexp"
	"strconv"
	"time"
)

const (
	second = int64(time.Second)
	minute = int64(time.Minute)
	hour   = int64(time.Hour)
	day    = 24 * hour
	// monday is the start of the first week after the Unix epoch.
	monday = 4 * day
)

// floor returns the highest multiple of step that is not above t.
func floor(t, step int64) int64 {
	if r := t % step; r < 0 {
		return t - r - step
	} else {
		return t - r
	}
}

// Interval is the length of a kline.
type Interval uint8

// The intervals of the spot API. Weeks begin on Monday. Bars of three days
// count from 1970-01-01, because the public documentation does not say from
// where.
const (
	Interval1s Interval = iota
	Interval1m
	Interval3m
	Interval5m
	Interval15m
	Interval30m
	Interval1h
	Interval2h
	Interval4h
	Interval6h
	Interval8h
	Interval12h
	Interval1d
	Interval3d
	Interval1w
	Interval1M
)

var intervals = [...]struct {
	name string
	step int64 // 0 for a month
}{
	{"1s", second},
	{"1m", minute}, {"3m", 3 * minute}, {"5m", 5 * minute}, {"15m", 15 * minute}, {"30m", 30 * minute},
	{"1h", hour}, {"2h", 2 * hour}, {"4h", 4 * hour}, {"6h", 6 * hour}, {"8h", 8 * hour}, {"12h", 12 * hour},
	{"1d", day}, {"3d", 3 * day}, {"1w", 7 * day}, {"1M", 0},
}

// Intervals returns all intervals, the shortest first.
func Intervals() []Interval {
	out := make([]Interval, len(intervals))
	for i := range out {
		out[i] = Interval(i)
	}
	return out
}

// ParseInterval reads a name such as "1m" or "1M". Upper and lower case
// differ.
func ParseInterval(name string) (Interval, bool) {
	for i := range intervals {
		if intervals[i].name == name {
			return Interval(i), true
		}
	}
	return 0, false
}

func (i Interval) String() string { return intervals[i].name }

// Start returns when the bar that contains t begins. offset is that of the time
// zone from UTC. All times are Unix nanoseconds in UTC.
func (i Interval) Start(t int64, offset time.Duration) int64 {
	local := t + int64(offset)
	switch i {
	case Interval1M:
		y, m, _ := time.Unix(0, local).UTC().Date()
		local = time.Date(y, m, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	case Interval1w:
		local = floor(local-monday, intervals[i].step) + monday
	default:
		local = floor(local, intervals[i].step)
	}
	return local - int64(offset)
}

// Next returns when the bar after the one that begins at start begins.
func (i Interval) Next(start int64, offset time.Duration) int64 {
	if i != Interval1M {
		return start + intervals[i].step
	}
	y, m, _ := time.Unix(0, start+int64(offset)).UTC().Date()
	return time.Date(y, m+1, 1, 0, 0, 0, 0, time.UTC).UnixNano() - int64(offset)
}

// opens returns when the bars from the one that contains t on begin, at most
// limit of them and none after last.
func (i Interval) opens(t, last int64, offset time.Duration, limit int) []int64 {
	var out []int64
	for at := i.Start(t, offset); at <= last && len(out) < limit; at = i.Next(at, offset) {
		out = append(out, at)
	}
	return out
}

var offsetForm = regexp.MustCompile(`^([+-]?)([0-9]{1,2})(?::([0-9]{2}))?$`)

// ParseOffset reads a time zone such as "8", "-1:00" or "+08:00". It accepts
// -12:00 to +14:00.
func ParseOffset(s string) (time.Duration, error) {
	m := offsetForm.FindStringSubmatch(s)
	if m == nil {
		return 0, fmt.Errorf("time zone %q is not of the form -1:00, 05:45 or 8", s)
	}
	hours, _ := strconv.Atoi(m[2])
	minutes, _ := strconv.Atoi("0" + m[3])
	d := time.Duration(hours)*time.Hour + time.Duration(minutes)*time.Minute
	if m[1] == "-" {
		d = -d
	}
	if minutes > 59 || d < -12*time.Hour || d > 14*time.Hour {
		return 0, fmt.Errorf("time zone %q is not between -12:00 and +14:00", s)
	}
	return d, nil
}

// ParseWindow reads the size of a rolling window: 1m to 59m, 1h to 23h or 1d
// to 7d.
func ParseWindow(s string) (time.Duration, bool) {
	if len(s) < 2 || s[0] < '1' || s[0] > '9' {
		return 0, false
	}
	n, err := strconv.ParseUint(s[:len(s)-1], 10, 8)
	unit, most := time.Duration(0), uint64(0)
	switch s[len(s)-1] {
	case 'm':
		unit, most = time.Minute, 59
	case 'h':
		unit, most = time.Hour, 23
	case 'd':
		unit, most = 24*time.Hour, 7
	}
	if err != nil || n > most {
		return 0, false
	}
	return time.Duration(n) * unit, true
}

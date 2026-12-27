package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/JayChoi1736/liquiflow/internal/history"
)

func (f *fakeHistory) Depth(context.Context, string, history.BookRange) ([]history.Depth, error) {
	return nil, f.err
}

func (f *fakeHistory) DepthAt(context.Context, string, time.Time) (*history.Depth, error) {
	return nil, f.err
}

type depthDB struct {
	body   string
	status int
	query  url.Values
	calls  int
}

func (d *depthDB) RoundTrip(r *http.Request) (*http.Response, error) {
	d.calls++
	d.query = r.URL.Query()
	return &http.Response{StatusCode: d.status, Body: io.NopCloser(strings.NewReader(d.body))}, nil
}

func (d *depthDB) handler() http.Handler {
	store := &history.ClickHouse{URL: "http://clickhouse.test", Client: &http.Client{Transport: d}}
	return (&Server{History: store}).Handler()
}

func getDepth(h http.Handler, query string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/depth/A"+query, nil))
	return w
}

func TestDepthEndpoint(t *testing.T) {
	d := &depthDB{status: http.StatusOK}
	h := d.handler()
	check := func(q string, status int, want string) {
		t.Helper()
		w := getDepth(h, q)
		if w.Code != status || w.Header().Get("Content-Type") != "application/json" || strings.TrimSpace(w.Body.String()) != want {
			t.Fatalf("%s: got %d %s, want %d %s", q, w.Code, w.Body, status, want)
		}
	}
	const first = `{"epoch":"e1","seq":18446744073709551615,"ts_ns":1000,"bids":[{"px":-9223372036854775808,"qty":18446744073709551615,"n":4294967295}],"asks":[]}`
	const second = `{"epoch":"e2","seq":18446744073709551615,"ts_ns":1000,"bids":[],"asks":[]}`
	const firstDepth = `{"epoch":"e1","seq":18446744073709551615,"ts":1000,"bids":[{"px":-9223372036854775808,"qty":18446744073709551615,"n":4294967295}],"asks":[]}`
	const rangeQuery = "?from=1000&to=2000&limit=1"
	d.body = first + "\n" + second
	check(rangeQuery, http.StatusOK, `{"sym":"A","from":1000,"to":2000,"depth":[`+firstDepth+`],"next":"1000:18446744073709551615:e1"}`)
	for _, clause := range []string{"arraySlice(bids, 1, 10)", "arraySlice(asks, 1, 10)", "FROM md.depth FINAL", "snapshot = 0", "ORDER BY ts, seq, epoch", "output_format_json_named_tuples_as_objects = 1"} {
		if !strings.Contains(d.query.Get("query"), clause) {
			t.Errorf("range SQL missing %q: %s", clause, d.query.Get("query"))
		}
	}
	if d.query.Get("param_sym") != "A" || d.query.Get("param_limit") != "2" {
		t.Fatalf("range parameters: %v", d.query)
	}
	d.body = second
	check(rangeQuery+"&after=1000:18446744073709551615:e1", http.StatusOK,
		`{"sym":"A","from":1000,"to":2000,"depth":[{"epoch":"e2","seq":18446744073709551615,"ts":1000,"bids":[],"asks":[]}],"next":null}`)
	if d.query.Get("param_after_ts") != "1000" || d.query.Get("param_after_seq") != "18446744073709551615" || d.query.Get("param_after_epoch") != "e1" {
		t.Fatalf("continuation parameters: %v", d.query)
	}

	d.body = first
	check("?at=1970-01-01T00:00:00.000001Z", http.StatusOK, `{"sym":"A","at":1000,"depth":`+firstDepth+`}`)
	if d.query.Get("param_at") != "1000" || !strings.Contains(d.query.Get("query"), "FROM md.recorded_epochs") || strings.Contains(d.query.Get("query"), "snapshot = 0") {
		t.Fatalf("point query: %v", d.query)
	}
	d.body = ""
	check("?at=-9223372036854775808", http.StatusOK, `{"sym":"A","at":-9223372036854775808,"depth":null}`)
	check("?from=-9223372036854775808&to=9223372036854775807", http.StatusOK, `{"sym":"A","from":-9223372036854775808,"to":9223372036854775807,"depth":[],"next":null}`)
	check("?to=3600000000000", http.StatusOK, `{"sym":"A","from":0,"to":3600000000000,"depth":[],"next":null}`)
	if d.query.Get("param_limit") != "101" {
		t.Fatalf("default limit with lookahead: %v", d.query)
	}

	d.status = http.StatusInternalServerError
	check("", http.StatusBadGateway, `{"error":"history store unavailable"}`)
	check("?at=1000", http.StatusBadGateway, `{"error":"history store unavailable"}`)
	w := getDepth((&Server{}).Handler(), "?at=1000")
	if w.Code != http.StatusServiceUnavailable || w.Body.String() != "{\"error\":\"history store not configured\"}\n" {
		t.Fatalf("unconfigured: %d %s", w.Code, w.Body)
	}
}

func TestDepthInvalidQuery(t *testing.T) {
	d := &depthDB{status: http.StatusOK}
	h := d.handler()
	for _, q := range []string{
		"?at=", "?at=1&at=2", "?at=%ZZ", "?at=2262-04-11T23:47:16.854775808Z",
		"?at=1&from=", "?at=1&to=", "?at=1&limit=", "?at=1&after=",
		"?from=2&to=1", "?from=1677-09-21T00:12:43.145224191Z", "?limit=0", "?limit=501",
		"?from=1&to=2&after=2:0:e", "?from=1&to=2&after=1:18446744073709551616:e",
	} {
		w := getDepth(h, q)
		if w.Code != http.StatusBadRequest || !strings.HasPrefix(w.Body.String(), `{"error":`) {
			t.Errorf("%s: got %d %s, want JSON 400", q, w.Code, w.Body)
		}
	}
	if d.calls != 0 {
		t.Fatalf("%d invalid requests reached the store", d.calls)
	}
}

func TestDepthInvalidQueryBound(t *testing.T) {
	d := &depthDB{status: http.StatusOK}
	w := getDepth(d.handler(), "?at="+strings.Repeat("%3C", (1<<20)/6+1))
	if w.Code != http.StatusBadRequest || w.Body.Len() > 1<<20 || d.calls != 0 {
		t.Fatalf("invalid time: HTTP %d, %d body bytes, %d store calls", w.Code, w.Body.Len(), d.calls)
	}
}

func TestDepthMaxRows(t *testing.T) {
	const epoch = "18f1000000000000"
	const ts = math.MinInt64
	const firstSeq = math.MaxUint64 - 500
	const level = `{"px":-9223372036854775808,"qty":18446744073709551615,"n":4294967295}`
	levels := "[" + strings.Repeat(level+",", 9) + level + "]"
	var data strings.Builder
	for i := uint64(0); i < 501; i++ {
		fmt.Fprintf(&data, "{\"epoch\":%q,\"seq\":%d,\"ts_ns\":%d,\"bids\":%s,\"asks\":%s}\n", epoch, firstSeq+i, ts, levels, levels)
	}
	d := &depthDB{status: http.StatusOK, body: data.String()}
	w := getDepth(d.handler(), "?from=-9223372036854775808&to=2000&limit=500")
	var got struct {
		Depth []history.Depth
		Next  string
	}
	if w.Code != http.StatusOK || w.Body.Len() > 1<<20 {
		t.Fatalf("got %d with %d bytes", w.Code, w.Body.Len())
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Depth) != 500 || got.Depth[499].Seq != uint64(math.MaxUint64-1) ||
		got.Next != "-9223372036854775808:18446744073709551614:"+epoch || d.query.Get("param_limit") != "501" {
		t.Fatalf("got %d rows, next %q, query %v", len(got.Depth), got.Next, d.query)
	}
	for _, row := range got.Depth {
		if len(row.Bids) != 10 || len(row.Asks) != 10 {
			t.Fatalf("incomplete row: %+v", row)
		}
	}
}

func TestDepthMaxBytes(t *testing.T) {
	d := &depthDB{status: http.StatusOK}
	h := d.handler()
	for _, mode := range []struct {
		name, query, emptyEpoch string
	}{
		{"at", "?at=1000", `{"sym":"A","at":1000,"depth":{"epoch":"","seq":1,"ts":1000,"bids":[],"asks":[]}}`},
		{"range", "?from=1000&to=2000", `{"sym":"A","from":1000,"to":2000,"depth":[{"epoch":"","seq":1,"ts":1000,"bids":[],"asks":[]}],"next":null}`},
	} {
		t.Run(mode.name, func(t *testing.T) {
			const capBytes = 1 << 20
			for _, extra := range []int{0, 1} {
				epoch := strings.Repeat("e", capBytes-len(mode.emptyEpoch)-1+extra)
				d.body = fmt.Sprintf(`{"epoch":%q,"seq":1,"ts_ns":1000,"bids":[],"asks":[]}`, epoch)
				w := getDepth(h, mode.query)
				if extra == 0 {
					if w.Code != http.StatusOK || w.Body.Len() != capBytes {
						t.Fatalf("exact cap: got %d with %d bytes", w.Code, w.Body.Len())
					}
				} else if w.Code != http.StatusBadGateway || w.Body.String() != "{\"error\":\"depth response exceeds 1 MiB\"}\n" {
					t.Fatalf("over cap: got %d with %d bytes", w.Code, w.Body.Len())
				}
			}
		})
	}
}

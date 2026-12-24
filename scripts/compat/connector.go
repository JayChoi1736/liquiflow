// Command connector calls the spot API with the official Go connector,
// github.com/binance/binance-connector-go/clients/spot.
//
//	go run . HOST:PORT
//
// The connector gets another address and is otherwise used as its documentation
// says. A call passes if the connector accepts the answer, and if the answer has
// every field that the connector knows, no other field, and the right symbols.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"net"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	spot "github.com/binance/binance-connector-go/clients/spot"
	restmodels "github.com/binance/binance-connector-go/clients/spot/src/restapi/models"
	apimodels "github.com/binance/binance-connector-go/clients/spot/src/websocketapi/models"
	"github.com/binance/binance-connector-go/clients/spot/src/websocketstreams/models"
	"github.com/binance/binance-connector-go/common/v2/common"
)

const symbol = "BTCUSDT"

var (
	symbols   = []string{"BTCUSDT", "ETHUSDT", "SOLUSDT"}
	intervals = strings.Fields("1s 1m 3m 5m 15m 30m 1h 2h 4h 6h 8h 12h 1d 3d 1w 1M")

	// The connector has these fields, but an answer about this market has none of
	// them: smart order routing, the count that only a WebSocket reply has in its
	// rate limits, and two fields of SBE filters.
	optional = []string{"sors", "count", "priceExponent", "qtyExponent"}
	// These are not in an answer of the type MINI. The second line is about ticker/24hr.
	notMini = []string{"priceChange", "priceChangePercent", "weightedAvgPrice",
		"prevClosePrice", "lastQty", "bidPrice", "bidQty", "askPrice", "askQty"}
)

func main() {
	if len(os.Args) != 2 {
		log.Fatal("usage: connector HOST:PORT")
	}
	address := os.Args[1]
	// The addresses of Binance are names. Without a resolver, no library can
	// reach one by mistake.
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(context.Context, string, string) (net.Conn, error) {
		return nil, errors.New("the check must not look up names")
	}}
	c := client(address, "")
	must(c.WebsocketAPI.Ws.Connect("liquiflow-compat"))
	rest(c)
	api(c)
	failures(c) // the connector opens a new connection after an error
	must(c.WebsocketAPI.Ws.CloseWebSocketConnection())
	must(c.WebsocketStreams.Connect(nil))
	streams(c)
	must(c.WebsocketStreams.CloseWebSocketStreamConnection())
	fromAddress(client(address, ""))
	microseconds(client(address, common.MICROSECOND))
	if _, err := net.LookupHost("example.com"); err == nil {
		report("Other", "no other host is reachable", "the name was looked up")
	} else {
		report("Other", "no other host is reachable")
	}
}

func client(address string, unit common.TimeUnit) *spot.BinanceSpotClient {
	return spot.NewBinanceSpotClient(
		spot.WithRestAPI(common.NewConfigurationRestAPI(common.WithBasePath("http://"+address),
			common.WithApiKey("ignored"), common.WithRetries(0), common.WithTimeUnit(unit))),
		spot.WithWebsocketAPI(common.NewConfigurationWebsocketApi(common.WithWsApiBasePath("ws://"+address+"/ws-api/v3"),
			common.WithWsApiKey("ignored"), common.WithWsTimeUnit(unit))),
		spot.WithWebsocketStreams(common.NewConfigurationWebsocketStreams(common.WithWsStreamsBasePath("ws://"+address+"/stream"),
			common.WithWsStreamsTimeUnit(unit))),
	)
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

// report prints one result for report.py.
func report(kind, name string, problems ...string) {
	reportLimit(kind, name, "", problems...)
}

// reportLimit also says why the connector cannot present a reply that it has
// received.
func reportLimit(kind, name, limit string, problems ...string) {
	result, more := "PASS", limit
	if limit != "" {
		result = "LIMIT"
	}
	if len(problems) > 0 {
		result, more = "FAIL", ""
	}
	if n := len(problems) - 3; n > 0 {
		problems, more = problems[:3], fmt.Sprintf("; and %d more", n)
	}
	for i, p := range problems {
		problems[i] = strings.Join(strings.Fields(p), " ")
	}
	fmt.Println(strings.Join([]string{result, "go", kind, name, strings.Join(problems, "; ") + more}, "\t"))
}

// An answer is what the connector has made of a reply.
type answer struct {
	value   any // pointer to a type of the connector
	err     error
	lacks   []string // fields that are not in the reply because of the request
	symbols []string // that the reply must be about, nil if it has none
}

func fromREST[T any](r *common.RestApiResponse[T], err error) answer {
	if err != nil {
		return answer{err: err}
	}
	return answer{value: &r.Data}
}

func fromAPI[T any](r *common.ResponseOrRaw[T], err error) answer {
	switch {
	case err != nil:
		return answer{err: err}
	case r.Typed == nil:
		return answer{err: fmt.Errorf("the connector could not decode %.200v", r.Raw)}
	}
	return answer{value: r.Typed}
}

func (a answer) mini() answer { a.lacks = notMini; return a }
func (a answer) one() answer  { a.symbols = symbols[:1]; return a }
func (a answer) all() answer  { a.symbols = symbols; return a }

func check(kind, name string, answers ...answer) {
	report(kind, name, problems(answers)...)
}

func problems(answers []answer) (problems []string) {
	for i, a := range answers {
		if a.err != nil {
			problems = append(problems, fmt.Sprintf("request %d: %v", i+1, a.err))
			continue
		}
		var got []string
		found := faults(reflect.ValueOf(a.value), "", append(optional, a.lacks...), &got)
		if a.symbols != nil && !slices.Equal(got, a.symbols) {
			found = append(found, fmt.Sprintf("the symbols are %v", got))
		}
		for _, f := range found {
			problems = append(problems, fmt.Sprintf("request %d: %s", i+1, f))
		}
	}
	return problems
}

// faults returns what is wrong with a value of the connector, and adds the
// symbols in it to names.
func faults(v reflect.Value, path string, lacks []string, names *[]string) (found []string) {
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if v.IsNil() {
			return []string{path + " is missing"}
		}
		if one, ok := v.Interface().(interface{ GetActualInstance() any }); ok { // one of several types
			return faults(reflect.ValueOf(one.GetActualInstance()), path, lacks, names)
		}
		return faults(v.Elem(), path, lacks, names)
	case reflect.Slice:
		if v.Len() == 0 && !strings.HasSuffix(path, "Filters") && !strings.HasSuffix(path, ".permissions") {
			found = append(found, path+" is empty")
		}
		for i := range v.Len() {
			found = append(found, faults(v.Index(i).Addr(), path+"[]", lacks, names)...)
		}
	case reflect.Struct:
		for i := range v.NumField() {
			field, name := v.Field(i), v.Type().Field(i).Name
			tag, _, _ := strings.Cut(v.Type().Field(i).Tag.Get("json"), ",")
			switch {
			case name == "AdditionalProperties":
				for _, key := range slices.Sorted(maps.Keys(field.Interface().(map[string]any))) {
					found = append(found, path+"."+key+" is unknown to the connector")
				}
			case field.Kind() != reflect.Struct && field.IsZero() && slices.Contains(lacks, tag):
			case (field.Kind() == reflect.Slice || field.Kind() == reflect.Pointer) && field.IsNil():
				found = append(found, path+"."+tag+" is missing")
			case tag == "":
				found = append(found, faults(field, path, lacks, names)...)
			default:
				if s, ok := field.Interface().(*string); ok && tag == "symbol" && !slices.Contains(*names, *s) {
					*names = append(*names, *s)
				}
				found = append(found, faults(field, path+"."+tag, lacks, names)...)
			}
		}
	}
	return found
}

func rest(c *spot.BinanceSpotClient) {
	ctx, general, market := context.Background(), c.RestApi.GeneralAPI, c.RestApi.MarketAPI
	const kind, path = "REST", "GET /api/v3/"

	trades, err := market.GetTrades(ctx).Symbol(symbol).Limit(100).Execute()
	must(err)
	aggregates, err := market.AggTrades(ctx).Symbol(symbol).Limit(100).Execute()
	must(err)
	trade, aggregate := trades.Data.Items[0], aggregates.Data.Items[0]
	from, to := *aggregate.T/60_000*60_000, *aggregate.T

	_, err = general.Ping(ctx).Execute()
	check(kind, path+"ping", answer{value: &struct{}{}, err: err})
	check(kind, path+"time", fromREST(general.Time(ctx).Execute()))
	check(kind, path+"exchangeInfo",
		fromREST(general.ExchangeInfo(ctx).Execute()).all(),
		fromREST(general.ExchangeInfo(ctx).Symbol(symbol).Execute()).one(),
		fromREST(general.ExchangeInfo(ctx).Symbols(symbols).Execute()).all())
	check(kind, path+"depth",
		fromREST(market.Depth(ctx).Symbol(symbol).Execute()),
		fromREST(market.Depth(ctx).Symbol(symbol).Limit(5000).Execute()))
	check(kind, path+"trades", fromREST(market.GetTrades(ctx).Symbol(symbol).Limit(1000).Execute()))
	check(kind, path+"historicalTrades",
		fromREST(market.HistoricalTrades(ctx).Symbol(symbol).Execute()),
		fromREST(market.HistoricalTrades(ctx).Symbol(symbol).FromId(*trade.Id).Limit(5).Execute()))
	check(kind, path+"aggTrades",
		fromREST(market.AggTrades(ctx).Symbol(symbol).FromId(*aggregate.Smalla).Limit(5).Execute()),
		fromREST(market.AggTrades(ctx).Symbol(symbol).StartTime(from).EndTime(to).Execute()))
	var klines, uiKlines []answer
	for _, i := range intervals {
		interval := restmodels.KlinesIntervalParameter(i)
		klines = append(klines, fromREST(market.Klines(ctx).Symbol(symbol).Interval(interval).Limit(5).Execute()))
		uiKlines = append(uiKlines, fromREST(market.UiKlines(ctx).Symbol(symbol).Interval(interval).Limit(5).Execute()))
	}
	check(kind, path+"klines", append(klines,
		fromREST(market.Klines(ctx).Symbol(symbol).Interval("1d").TimeZone("+08:00").Execute()))...)
	check(kind, path+"uiKlines", append(uiKlines,
		fromREST(market.UiKlines(ctx).Symbol(symbol).Interval("1d").TimeZone("+08:00").Execute()))...)
	check(kind, path+"avgPrice", fromREST(market.AvgPrice(ctx).Symbol(symbol).Execute()))
	check(kind, path+"ticker/24hr",
		fromREST(market.Ticker24hr(ctx).Execute()).all(),
		fromREST(market.Ticker24hr(ctx).Symbol(symbol).Execute()).one(),
		fromREST(market.Ticker24hr(ctx).Symbols(symbols).Type("MINI").Execute()).all().mini())
	check(kind, path+"ticker/tradingDay",
		fromREST(market.TickerTradingDay(ctx).Symbol(symbol).Execute()).one(),
		fromREST(market.TickerTradingDay(ctx).Symbols(symbols).TimeZone("8").Type("MINI").Execute()).all().mini())
	check(kind, path+"ticker/price",
		fromREST(market.TickerPrice(ctx).Execute()).all(),
		fromREST(market.TickerPrice(ctx).Symbol(symbol).Execute()).one())
	check(kind, path+"ticker/bookTicker",
		fromREST(market.TickerBookTicker(ctx).Execute()).all(),
		fromREST(market.TickerBookTicker(ctx).Symbol(symbol).Execute()).one())
	check(kind, path+"ticker",
		fromREST(market.Ticker(ctx).Symbol(symbol).Execute()).one(),
		fromREST(market.Ticker(ctx).Symbols(symbols).WindowSize("7d").Type("MINI").Execute()).all().mini())
}

func api(c *spot.BinanceSpotClient) {
	general, market := c.WebsocketAPI.GeneralAPI, c.WebsocketAPI.MarketAPI
	const kind = "WebSocket API"

	switch ping, err := general.Ping().Execute(); {
	case err != nil:
		report(kind, "ping", err.Error())
	case ping.Typed == nil:
		reportLimit(kind, "ping", "its type for this reply wants a list as result, where the documentation has an object")
	default:
		report(kind, "ping")
	}
	check(kind, "time", fromAPI(general.Time().Execute()))
	reportLimit(kind, "exchangeInfo", "its type for this reply lacks the frame (id, status, result)", problems([]answer{
		exchangeInfo(general.ExchangeInfo().Execute()).all(),
		exchangeInfo(general.ExchangeInfo().Symbols(symbols).Execute()).all(),
	})...)
	check(kind, "depth",
		fromAPI(market.Depth().Symbol(symbol).Execute()),
		fromAPI(market.Depth().Symbol(symbol).Limit(5000).Execute()))
	recent := fromAPI(market.TradesRecent().Symbol(symbol).Limit(1000).Execute())
	check(kind, "trades.recent", recent)
	must(recent.err)
	first := recent.value.(*apimodels.TradesRecentResponse).Result[0]
	check(kind, "trades.historical",
		fromAPI(market.TradesHistorical().Symbol(symbol).Execute()),
		fromAPI(market.TradesHistorical().Symbol(symbol).FromId(*first.Id).Limit(5).Execute()))
	check(kind, "trades.aggregate",
		fromAPI(market.TradesAggregate().Symbol(symbol).Execute()),
		fromAPI(market.TradesAggregate().Symbol(symbol).StartTime(*first.Time).EndTime(*first.Time+1000).Execute()))
	var klines, uiKlines []answer
	for _, i := range intervals {
		interval := apimodels.KlinesIntervalParameter(i)
		klines = append(klines, fromAPI(market.Klines().Symbol(symbol).Interval(interval).Limit(5).Execute()))
		uiKlines = append(uiKlines, fromAPI(market.UiKlines().Symbol(symbol).Interval(interval).Limit(5).Execute()))
	}
	check(kind, "klines", append(klines,
		fromAPI(market.Klines().Symbol(symbol).Interval("1d").TimeZone("+08:00").Execute()))...)
	check(kind, "uiKlines", append(uiKlines,
		fromAPI(market.UiKlines().Symbol(symbol).Interval("1d").TimeZone("+08:00").Execute()))...)
	check(kind, "avgPrice", fromAPI(market.AvgPrice().Symbol(symbol).Execute()))
	check(kind, "ticker.24hr",
		fromAPI(market.Ticker24hr().Execute()).all(),
		fromAPI(market.Ticker24hr().Symbol(symbol).Execute()).one(),
		fromAPI(market.Ticker24hr().Symbols(symbols).Type("MINI").Execute()).all().mini())
	check(kind, "ticker.tradingDay",
		fromAPI(market.TickerTradingDay().Symbol(symbol).Execute()).one(),
		fromAPI(market.TickerTradingDay().Symbols(symbols).TimeZone("8").Type("MINI").Execute()).all().mini())
	check(kind, "ticker",
		fromAPI(market.Ticker().Symbol(symbol).Execute()).one(),
		fromAPI(market.Ticker().Symbols(symbols).WindowSize("7d").Type("MINI").Execute()).all().mini())
	check(kind, "ticker.price",
		fromAPI(market.TickerPrice().Execute()).all(),
		fromAPI(market.TickerPrice().Symbol(symbol).Execute()).one())
	check(kind, "ticker.book",
		fromAPI(market.TickerBook().Execute()).all(),
		fromAPI(market.TickerBook().Symbol(symbol).Execute()).one())
}

// exchangeInfo takes the content of the reply out of a field that the connector
// does not know, because it describes this reply without its frame.
func exchangeInfo(r *common.ResponseOrRaw[apimodels.ExchangeInfoResponse], err error) answer {
	a := fromAPI(r, err)
	if a.err != nil {
		return a
	}
	content, err := json.Marshal(r.Typed.AdditionalProperties["result"])
	if err != nil {
		return answer{err: err}
	}
	info := new(restmodels.ExchangeInfoResponse)
	return answer{value: info, err: json.Unmarshal(content, info)}
}

// failures checks that an unknown symbol reaches the program as an error with
// the documented code.
func failures(c *spot.BinanceSpotClient) {
	_, err := c.RestApi.MarketAPI.Depth(context.Background()).Symbol("NOPE").Execute()
	reportCode("error -1121 in REST", err)
	_, err = c.WebsocketAPI.MarketAPI.Depth().Symbol("NOPE").Execute()
	reportCode("error -1121 in the WebSocket API", err)
}

func reportCode(name string, err error) {
	if err == nil || !strings.Contains(err.Error(), "-1121") {
		report("Other", name, fmt.Sprintf("the error is %v", err))
		return
	}
	report("Other", name)
}

// events collects the first message of each stream.
type events struct {
	mu    sync.Mutex
	found map[string][]string // faults by stream
	names []string            // in the order of the subscriptions
}

// listen takes the result of a method of the connector.
func listen[T any](e *events, h *common.StreamHandler[T], err error) {
	must(err)
	e.names = append(e.names, h.Stream)
	h.On("message", func(event T) {
		e.mu.Lock()
		defer e.mu.Unlock()
		if _, ok := e.found[h.Stream]; !ok {
			e.found[h.Stream] = faults(reflect.ValueOf(&event), "", nil, new([]string))
		}
	})
	time.Sleep(250 * time.Millisecond) // a connection may send 5 messages per second
}

// streams subscribes to every JSON stream, one request each, on one connection.
func streams(c *spot.BinanceSpotClient) {
	s, e := c.WebsocketStreams.DefaultAPI, &events{found: map[string][]string{}}
	aggTrade, err := s.AggTrade().Symbol(symbol).Execute()
	listen(e, aggTrade, err)
	trade, err := s.Trade().Symbol(symbol).Execute()
	listen(e, trade, err)
	bookTicker, err := s.BookTicker().Symbol(symbol).Execute()
	listen(e, bookTicker, err)
	for _, r := range []struct{ slow, fast bool }{{slow: true}, {fast: true}} {
		diff := s.DiffBookDepth().Symbol(symbol)
		if r.fast {
			diff = diff.UpdateSpeed("100ms")
		}
		h, err := diff.Execute()
		listen(e, h, err)
		for _, levels := range []models.PartialBookDepthLevelsParameter{"5", "10", "20"} {
			partial := s.PartialBookDepth().Symbol(symbol).Levels(levels)
			if r.fast {
				partial = partial.UpdateSpeed("100ms")
			}
			h, err := partial.Execute()
			listen(e, h, err)
		}
	}
	for _, i := range intervals {
		h, err := s.Kline().Symbol(symbol).Interval(models.KlineIntervalParameter(i)).Execute()
		listen(e, h, err)
		offset, err := s.KlineOffset().Symbol(symbol).Interval(models.KlineIntervalParameter(i)).Execute()
		listen(e, offset, err)
	}
	mini, err := s.MiniTicker().Symbol(symbol).Execute()
	listen(e, mini, err)
	ticker, err := s.Ticker().Symbol(symbol).Execute()
	listen(e, ticker, err)
	average, err := s.AvgPrice().Symbol(symbol).Execute()
	listen(e, average, err)
	allMini, err := s.AllMiniTicker().Execute()
	listen(e, allMini, err)
	for _, size := range []string{"1h", "4h", "1d"} {
		h, err := s.RollingWindowTicker().Symbol(symbol).WindowSize(models.AllMarketRollingWindowTickerWindowSizeParameter(size)).Execute()
		listen(e, h, err)
		all, err := s.AllMarketRollingWindowTicker().WindowSize(models.AllMarketRollingWindowTickerWindowSizeParameter(size)).Execute()
		listen(e, all, err)
	}

	for range 100 {
		e.mu.Lock()
		complete := len(e.found) == len(e.names)
		e.mu.Unlock()
		if complete {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	e.mu.Lock()
	for _, name := range e.names {
		problems, ok := e.found[name]
		if !ok {
			problems = []string{"no message within 10 s"}
		}
		report("Stream", strings.Replace(name, strings.ToLower(symbol), "<symbol>", 1), problems...)
	}
	e.mu.Unlock()

	const kind = "Connection"
	list := func() (names []string, err error) {
		reply, err := c.WebsocketStreams.ListSubscriptions("")
		if err != nil {
			return nil, err
		}
		result, _ := reply["result"].([]any)
		for _, name := range result {
			names = append(names, fmt.Sprint(name))
		}
		slices.Sort(names)
		return names, nil
	}
	compare := func(names []string, want ...string) {
		got, err := list()
		slices.Sort(want)
		for _, name := range names {
			if err != nil || !slices.Equal(got, want) {
				report(kind, name, fmt.Sprintf("the subscriptions are %v, error %v", got, err))
				continue
			}
			report(kind, name)
		}
	}
	compare([]string{"SUBSCRIBE", "LIST_SUBSCRIPTIONS"}, slices.Clone(e.names)...)
	time.Sleep(time.Second)
	aggTrade.Unsubscribe()
	compare([]string{"UNSUBSCRIBE"}, slices.Clone(e.names[1:])...)
}

// fromAddress gets two streams that only the address of the connection names. On
// sends nothing, it only tells the connector which function to call.
func fromAddress(c *spot.BinanceSpotClient) {
	want := map[string]string{"btcusdt@trade": "BTCUSDT", "ethusdt@bookTicker": "ETHUSDT"}
	must(c.WebsocketStreams.Connect(slices.Sorted(maps.Keys(want))))
	var problems []string
	for stream, symbol := range want {
		got := make(chan any, 1)
		must(c.WebsocketStreams.On(stream, func(message map[string]any) {
			data, _ := message["data"].(map[string]any)
			select {
			case got <- data["s"]:
			default:
			}
		}))
		select {
		case s := <-got:
			if s != symbol {
				problems = append(problems, fmt.Sprintf("%s: the symbol is %v", stream, s))
			}
		case <-time.After(10 * time.Second):
			problems = append(problems, stream+": no message within 10 s")
		}
	}
	must(c.WebsocketStreams.CloseWebSocketStreamConnection())
	report("Connection", "/stream?streams=", problems...)
}

func microseconds(c *spot.BinanceSpotClient) {
	var problems []string
	look := func(where string, t int64) {
		if t < 1e15 {
			problems = append(problems, fmt.Sprintf("%s: %d", where, t))
		}
	}
	now, err := c.RestApi.GeneralAPI.Time(context.Background()).Execute()
	must(err)
	look("REST", *now.Data.ServerTime)

	must(c.WebsocketAPI.Ws.Connect("liquiflow-compat"))
	reply, err := c.WebsocketAPI.GeneralAPI.Time().Execute()
	must(err)
	look("WebSocket API", *reply.Typed.Result.ServerTime)
	must(c.WebsocketAPI.Ws.CloseWebSocketConnection())

	must(c.WebsocketStreams.Connect(nil))
	h, err := c.WebsocketStreams.DefaultAPI.Trade().Symbol(symbol).Execute()
	must(err)
	event := make(chan int64, 1)
	h.On("message", func(t models.TradeResponse) {
		select {
		case event <- *t.T:
		default:
		}
	})
	select {
	case t := <-event:
		look("stream", t)
	case <-time.After(10 * time.Second):
		problems = append(problems, "stream: no message within 10 s")
	}
	must(c.WebsocketStreams.CloseWebSocketStreamConnection())
	report("Connection", "timeUnit=MICROSECOND", problems...)
}

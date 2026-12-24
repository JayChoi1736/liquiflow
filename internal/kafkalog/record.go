package kafkalog

import (
	"fmt"
	"strconv"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

// Headers of the records in the events topic. They are for readers of the
// log and not part of the event that /v1 clients get.
const (
	headerSource  = "source"  // every record of a log that has a source
	headerPrev    = "prev"    // trades: ID of the recorded trade before, 0 for none
	headerCluster = "cluster" // hello: the place of the log
	headerBroker  = "broker"
	headerTopic   = "topic"
)

// NewRecord returns the record for ev, whose Raw is stamped with the epoch.
func NewRecord(topic string, ev feed.Event) *kgo.Record {
	r := &kgo.Record{Topic: topic, Value: ev.Raw}
	if ev.Sym != "" {
		r.Key = []byte(ev.Sym)
	}
	add := func(key, value string) {
		r.Headers = append(r.Headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
	}
	if ev.LogSource != "" {
		add(headerSource, ev.LogSource)
	}
	switch {
	case ev.Type == feed.TypeTrade && ev.TradeID != 0:
		add(headerPrev, strconv.FormatInt(ev.Prev, 10))
	case ev.Type == feed.TypeHello && ev.LogPlace != feed.Place{}:
		add(headerCluster, ev.LogPlace.Cluster)
		add(headerBroker, strconv.Itoa(int(ev.LogPlace.Broker)))
		add(headerTopic, ev.LogPlace.Topic.String())
	}
	return r
}

// ParseRecord returns the event of a record in the events topic.
func ParseRecord(r *kgo.Record) (feed.Event, error) {
	ev, err := feed.Parse(r.Value)
	if err != nil {
		return ev, err
	}
	for _, h := range r.Headers {
		value := string(h.Value)
		switch h.Key {
		case headerSource:
			ev.LogSource = value
		case headerPrev:
			ev.Prev, err = strconv.ParseInt(value, 10, 64)
		case headerCluster:
			ev.LogPlace.Cluster = value
		case headerBroker:
			var id int64
			id, err = strconv.ParseInt(value, 10, 32)
			ev.LogPlace.Broker = int32(id)
		case headerTopic:
			err = ev.LogPlace.Topic.UnmarshalText(h.Value)
		}
		if err != nil {
			return feed.Event{}, fmt.Errorf("record header %s: %w", h.Key, err)
		}
	}
	return ev, nil
}

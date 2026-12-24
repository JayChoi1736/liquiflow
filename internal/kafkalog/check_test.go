package kafkalog

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

// broker answers the questions of a Check. A test changes its fields.
type broker struct {
	start, end int64
	meta       func(*kmsg.MetadataResponse)
	flush      string
	fail       map[int16]error // by request key
	code       map[int16]int16 // error code inside the answer, by request key
	asked      []int16
}

func (b *broker) Request(ctx context.Context, req kmsg.Request) (kmsg.Response, error) {
	b.asked = append(b.asked, req.Key())
	if err := b.fail[req.Key()]; err != nil {
		return nil, err
	}
	code := b.code[req.Key()]
	switch req := req.(type) {
	case *kmsg.ListOffsetsRequest:
		resp := kmsg.NewPtrListOffsetsResponse()
		p := kmsg.NewListOffsetsResponseTopicPartition()
		p.ErrorCode, p.Offset = code, b.end
		if req.Topics[0].Partitions[0].Timestamp == -2 {
			p.Offset = b.start
		}
		resp.Topics = []kmsg.ListOffsetsResponseTopic{{Topic: "e", Partitions: []kmsg.ListOffsetsResponseTopicPartition{p}}}
		return resp, nil
	case *kmsg.MetadataRequest:
		resp := kmsg.NewPtrMetadataResponse()
		resp.ClusterID = kmsg.StringPtr("cluster")
		resp.Brokers = []kmsg.MetadataResponseBroker{{NodeID: 1}}
		for i, name := range []string{"e", "c"} {
			p := kmsg.NewMetadataResponseTopicPartition()
			p.Leader, p.LeaderEpoch, p.Replicas = 1, 4, []int32{1}
			t := kmsg.NewMetadataResponseTopic()
			t.Topic, t.TopicID, t.ErrorCode = kmsg.StringPtr(name), [16]byte{byte(i + 1)}, code
			t.Partitions = []kmsg.MetadataResponseTopicPartition{p}
			resp.Topics = append(resp.Topics, t)
		}
		if b.meta != nil {
			b.meta(resp)
		}
		return resp, nil
	case *kmsg.DescribeConfigsRequest:
		resp := kmsg.NewPtrDescribeConfigsResponse()
		for _, r := range req.Resources {
			c := kmsg.NewDescribeConfigsResponseResourceConfig()
			c.Name, c.Value = "flush.messages", kmsg.StringPtr(b.flush)
			res := kmsg.NewDescribeConfigsResponseResource()
			res.ResourceName, res.ErrorCode = r.ResourceName, code
			res.Configs = []kmsg.DescribeConfigsResponseResourceConfig{c}
			resp.Resources = append(resp.Resources, res)
		}
		return resp, nil
	}
	return nil, errors.New("unexpected request")
}

func TestCheckAcceptsOneBroker(t *testing.T) {
	b := &broker{start: 3, end: 74, flush: "1"}
	c := &Check{Topic: "e", CheckpointTopic: "c"}
	c.Use(b)
	start, end, epoch, err := c.Bounds(context.Background())
	if start != 3 || end != 74 || epoch != 4 || err != nil {
		t.Fatalf("Bounds = %d, %d, %d, %v", start, end, epoch, err)
	}
	if want := (feed.Place{Cluster: "cluster", Broker: 1, Topic: feed.TopicID{1}}); c.Place() != want {
		t.Fatalf("place %+v, want %+v", c.Place(), want)
	}
	// The metadata must cover the answer about the end, so it comes after it.
	if len(b.asked) != 4 || b.asked[1] != int16(kmsg.ListOffsets) || b.asked[2] != int16(kmsg.Metadata) {
		t.Fatalf("asked %v", b.asked)
	}
}

// Whatever shows another log than one broker with the only replica stays
// until the program restarts, also when Kafka looks right again.
func TestCheckRefusesEveryOtherPlace(t *testing.T) {
	for name, change := range map[string]func(*broker, *kmsg.MetadataResponse){
		"two brokers": func(_ *broker, m *kmsg.MetadataResponse) {
			m.Brokers = append(m.Brokers, kmsg.MetadataResponseBroker{NodeID: 2})
		},
		"one broker, two replicas": func(_ *broker, m *kmsg.MetadataResponse) {
			m.Topics[0].Partitions[0].Replicas = []int32{1, 2}
		},
		"two replicas of the checkpoints": func(_ *broker, m *kmsg.MetadataResponse) {
			m.Topics[1].Partitions[0].Replicas = []int32{1, 2}
		},
		"the replica is on another broker": func(_ *broker, m *kmsg.MetadataResponse) {
			m.Topics[0].Partitions[0].Replicas = []int32{2}
		},
		"two partitions": func(_ *broker, m *kmsg.MetadataResponse) {
			m.Topics[0].Partitions = append(m.Topics[0].Partitions, m.Topics[0].Partitions[0])
		},
		"another cluster": func(_ *broker, m *kmsg.MetadataResponse) { m.ClusterID = kmsg.StringPtr("other") },
		"another broker": func(_ *broker, m *kmsg.MetadataResponse) {
			m.Brokers[0].NodeID = 5
			for i := range m.Topics {
				m.Topics[i].Partitions[0].Leader, m.Topics[i].Partitions[0].Replicas = 5, []int32{5}
			}
		},
		"the events topic was created again":      func(_ *broker, m *kmsg.MetadataResponse) { m.Topics[0].TopicID[5] = 9 },
		"the checkpoint topic was created again":  func(_ *broker, m *kmsg.MetadataResponse) { m.Topics[1].TopicID[5] = 9 },
		"flush.messages has another value":        func(b *broker, _ *kmsg.MetadataResponse) { b.flush = "2" },
		"flush.messages has the default of Kafka": func(b *broker, _ *kmsg.MetadataResponse) { b.flush = "9223372036854775807" },
	} {
		t.Run(name, func(t *testing.T) {
			b := &broker{end: 74, flush: "1"}
			c := &Check{Topic: "e", CheckpointTopic: "c"}
			c.Use(b)
			if _, _, _, err := c.Bounds(context.Background()); err != nil {
				t.Fatal(err)
			}
			place := c.Place()
			c.flushAt = c.flushAt.Add(-time.Second) // the next question reads the setting again
			b.meta = func(m *kmsg.MetadataResponse) { change(b, m) }
			_, end, _, err := c.Bounds(context.Background())
			if !errors.Is(err, ErrPlace) || end != 74 {
				t.Fatalf("Bounds = %d, %v; want the end and ErrPlace", end, err)
			}
			b.meta, b.flush = nil, "1"
			c.Use(b)
			if _, _, _, again := c.Bounds(context.Background()); !errors.Is(again, ErrPlace) || again.Error() != err.Error() {
				t.Fatalf("after the change was undone: %v, want %v", again, err)
			}
			if c.Place() != place {
				t.Fatalf("place %+v, want the first one", c.Place())
			}
		})
	}
}

// An incomplete answer, as during a normal stop of Kafka, is no change.
func TestCheckWaitsForACompleteAnswer(t *testing.T) {
	offsets, metadata, configs := int16(kmsg.ListOffsets), int16(kmsg.Metadata), int16(kmsg.DescribeConfigs)
	for name, change := range map[string]func(*broker){
		"no answer about the end":      func(b *broker) { b.fail = map[int16]error{offsets: errors.New("timeout")} },
		"no metadata":                  func(b *broker) { b.fail = map[int16]error{metadata: errors.New("timeout")} },
		"no settings":                  func(b *broker) { b.fail = map[int16]error{configs: errors.New("timeout")} },
		"an error about the end":       func(b *broker) { b.code = map[int16]int16{offsets: kerr.NotLeaderForPartition.Code} },
		"an error about the topics":    func(b *broker) { b.code = map[int16]int16{metadata: kerr.LeaderNotAvailable.Code} },
		"an error about the settings":  func(b *broker) { b.code = map[int16]int16{configs: kerr.CoordinatorNotAvailable.Code} },
		"no broker":                    func(b *broker) { b.meta = func(m *kmsg.MetadataResponse) { m.Brokers = nil } },
		"no leader":                    func(b *broker) { b.meta = func(m *kmsg.MetadataResponse) { m.Topics[0].Partitions[0].Leader = -1 } },
		"no leader of the checkpoints": func(b *broker) { b.meta = func(m *kmsg.MetadataResponse) { m.Topics[1].Partitions[0].Leader = -1 } },
		"an error about a partition": func(b *broker) {
			b.meta = func(m *kmsg.MetadataResponse) { m.Topics[0].Partitions[0].ErrorCode = kerr.LeaderNotAvailable.Code }
		},
		// The other broker of a cluster that is starting must not count yet.
		"two brokers and no leader": func(b *broker) {
			b.meta = func(m *kmsg.MetadataResponse) {
				m.Brokers = append(m.Brokers, kmsg.MetadataResponseBroker{NodeID: 2})
				m.Topics[0].Partitions[0].Leader = -1
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			b := &broker{end: 74, flush: "1"}
			c := &Check{Topic: "e", CheckpointTopic: "c"}
			c.Use(b)
			change(b)
			if _, _, _, err := c.Bounds(context.Background()); !errors.Is(err, ErrNoAnswer) || errors.Is(err, ErrPlace) {
				t.Fatalf("Bounds: %v, want ErrNoAnswer", err)
			}
			b.fail, b.code, b.meta = nil, nil, nil
			if _, end, _, err := c.Bounds(context.Background()); end != 74 || err != nil {
				t.Fatalf("after a complete answer: %d, %v", end, err)
			}
		})
	}
}

// The setting is read after each new connection and then once per second.
func TestCheckReadsTheSettingAgain(t *testing.T) {
	b := &broker{flush: "1"}
	c := &Check{Topic: "e", CheckpointTopic: "c"}
	c.Use(b)
	reads := func() (n int) {
		if _, _, _, err := c.Bounds(context.Background()); err != nil {
			t.Fatal(err)
		}
		for _, key := range b.asked {
			if key == int16(kmsg.DescribeConfigs) {
				n++
			}
		}
		return n
	}
	if a, b := reads(), reads(); a != 1 || b != 1 {
		t.Fatalf("%d and %d readings within a second, want 1", a, b)
	}
	if c.Use(b); reads() != 2 {
		t.Fatal("no reading after a new connection")
	}
	c.flushAt = c.flushAt.Add(-time.Second)
	b.flush = "100"
	if _, _, _, err := c.Bounds(context.Background()); err == nil || !strings.Contains(err.Error(), "is 100, want 1") {
		t.Fatalf("after a second: %v", err)
	}
}

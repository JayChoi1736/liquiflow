package kafkalog

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/JayChoi1736/liquiflow/internal/feed"
)

var (
	// ErrNoAnswer says that Kafka gave no complete answer in time. This is
	// normal while it restarts and ends with the next complete answer.
	ErrNoAnswer = errors.New("no complete answer from Kafka")
	// ErrPlace says that Kafka cannot prove the end of the log: it is not one
	// broker with the only replica, it is not the one of the first answer, or
	// it does not sync each record. It stays for the life of the Check.
	ErrPlace = errors.New("Kafka cannot prove the end of the log")
)

// AnswerTimeout is how long Kafka has for a complete answer.
const AnswerTimeout = time.Second

// settingAge is how long a reading of flush.messages is used. It is a bit
// less than a second, so whoever asks once per second reads it each time.
const settingAge = 900 * time.Millisecond

const flushSetting = "flush.messages"

// Check asks Kafka for the ends of the log and whether it can prove them, see
// "One Kafka broker" in docs/spot-api-architecture.md. It lives as long as
// the program, because it compares each answer with the first one. It is safe
// for concurrent use.
type Check struct {
	Topic, CheckpointTopic string

	mu      sync.Mutex
	kafka   kmsg.Requestor
	flush   string // last reading of flush.messages, "" if it is 1
	flushAt time.Time
	first   *identity
	broken  error // the first ErrPlace
}

type identity struct {
	place       feed.Place
	checkpoints feed.TopicID
}

// Use asks through cl from now on. Call it for each new connection to Kafka.
// A *kgo.Client asks the broker itself for each request that Check sends.
func (c *Check) Use(cl kmsg.Requestor) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.kafka, c.flushAt = cl, time.Time{}
}

// Place returns where the log was in the first complete answer.
func (c *Check) Place() feed.Place {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.first == nil {
		return feed.Place{}
	}
	return c.first.place
}

// Bounds returns the log start offset, the end (the offset after the last
// record) and the present leader epoch of the events partition. With
// ErrPlace, the values are those that Kafka reports.
func (c *Check) Bounds(ctx context.Context) (start, end int64, epoch int32, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, AnswerTimeout)
	defer cancel()
	noAnswer := func(err error) (int64, int64, int32, error) {
		return 0, 0, 0, fmt.Errorf("%w: %w", ErrNoAnswer, err)
	}
	if start, err = c.offset(ctx, -2); err != nil {
		return noAnswer(err)
	}
	if end, err = c.offset(ctx, -1); err != nil {
		return noAnswer(err)
	}
	// The metadata comes after the end, so it covers the broker that gave it.
	id, epoch, problem, err := c.metadata(ctx)
	if err != nil {
		return noAnswer(err)
	}
	if time.Since(c.flushAt) >= settingAge {
		if c.flush, err = c.setting(ctx); err != nil {
			return noAnswer(err)
		}
		c.flushAt = time.Now()
	}
	if c.first == nil {
		c.first = &id
	}
	if problem == "" && id != *c.first {
		problem = fmt.Sprintf("the log was at %+v and is now at %+v", *c.first, id)
	}
	if problem == "" {
		problem = c.flush
	}
	if c.broken == nil && problem != "" {
		c.broken = fmt.Errorf("%w: %s", ErrPlace, problem)
	}
	return start, end, epoch, c.broken
}

// offset asks for the start (-2) or the end (-1) of the events partition.
func (c *Check) offset(ctx context.Context, timestamp int64) (int64, error) {
	req := kmsg.NewPtrListOffsetsRequest()
	req.ReplicaID = -1
	t := kmsg.NewListOffsetsRequestTopic()
	t.Topic = c.Topic
	p := kmsg.NewListOffsetsRequestTopicPartition()
	p.Partition, p.Timestamp = Partition, timestamp
	t.Partitions = append(t.Partitions, p)
	req.Topics = append(req.Topics, t)
	resp, err := req.RequestWith(ctx, c.kafka)
	if err != nil {
		return 0, err
	}
	for _, t := range resp.Topics {
		for _, p := range t.Partitions {
			return p.Offset, kerr.ErrorForCode(p.ErrorCode)
		}
	}
	return 0, errors.New("no offset in the answer")
}

// metadata returns who holds the two topics. problem says what differs from
// one broker with the only replica, "" if nothing does.
func (c *Check) metadata(ctx context.Context) (id identity, epoch int32, problem string, err error) {
	req := kmsg.NewPtrMetadataRequest()
	for _, name := range []string{c.Topic, c.CheckpointTopic} {
		t := kmsg.NewMetadataRequestTopic()
		t.Topic = kmsg.StringPtr(name)
		req.Topics = append(req.Topics, t)
	}
	resp, err := req.RequestWith(ctx, c.kafka)
	if err != nil {
		return id, 0, "", err
	}
	if len(resp.Brokers) == 0 || resp.ClusterID == nil || len(resp.Topics) != 2 {
		return id, 0, "", errors.New("metadata without a broker, a cluster or a topic")
	}
	id.place.Cluster, id.place.Broker = *resp.ClusterID, resp.Brokers[0].NodeID
	if n := len(resp.Brokers); n != 1 {
		problem = fmt.Sprintf("%d brokers", n)
	}
	for _, t := range resp.Topics {
		if err := kerr.ErrorForCode(t.ErrorCode); err != nil {
			return id, 0, "", err
		}
		if t.Topic == nil || len(t.Partitions) == 0 {
			return id, 0, "", errors.New("metadata without a partition")
		}
		for _, p := range t.Partitions {
			if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
				return id, 0, "", err
			}
			if p.Leader < 0 {
				return id, 0, "", fmt.Errorf("topic %s has no leader", *t.Topic)
			}
			if problem == "" && (len(p.Replicas) != 1 || p.Replicas[0] != id.place.Broker) {
				problem = fmt.Sprintf("topic %s has replicas on %v, want only broker %d", *t.Topic, p.Replicas, id.place.Broker)
			}
		}
		if n := len(t.Partitions); problem == "" && n != 1 {
			problem = fmt.Sprintf("topic %s has %d partitions", *t.Topic, n)
		}
		if *t.Topic == c.Topic {
			id.place.Topic, epoch = t.TopicID, t.Partitions[0].LeaderEpoch
		} else {
			id.checkpoints = t.TopicID
		}
	}
	return id, epoch, problem, nil
}

// setting returns "" if flush.messages is 1 for both topics, else what is wrong.
func (c *Check) setting(ctx context.Context) (string, error) {
	req := kmsg.NewPtrDescribeConfigsRequest()
	for _, name := range []string{c.Topic, c.CheckpointTopic} {
		r := kmsg.NewDescribeConfigsRequestResource()
		r.ResourceType, r.ResourceName = kmsg.ConfigResourceTypeTopic, name
		r.ConfigNames = []string{flushSetting}
		req.Resources = append(req.Resources, r)
	}
	resp, err := req.RequestWith(ctx, c.kafka)
	if err != nil {
		return "", err
	}
	if len(resp.Resources) != 2 {
		return "", errors.New("settings of a topic are missing in the answer")
	}
	for _, r := range resp.Resources {
		if err := kerr.ErrorForCode(r.ErrorCode); err != nil {
			return "", err
		}
		value := "not set"
		for _, cfg := range r.Configs {
			if cfg.Name == flushSetting && cfg.Value != nil {
				value = *cfg.Value
			}
		}
		if value != "1" {
			return fmt.Sprintf("%s of topic %s is %s, want 1", flushSetting, r.ResourceName, value), nil
		}
	}
	return "", nil
}

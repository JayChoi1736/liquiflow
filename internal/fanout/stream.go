package fanout

import (
	"sync"

	"github.com/gobwas/ws"
)

// Mode says what happens to a stream when a client does not read fast enough.
type Mode uint8

const (
	// Ordered streams deliver every frame, or the connection closes with 1013.
	Ordered Mode = iota
	// Latest streams replace an unsent frame by a newer one while the client
	// blocks the connection. Each frame must contain the complete value.
	Latest
)

// Stream is a named sequence of messages and the connections that receive it.
type Stream struct {
	reg  *Registry
	name string
	id   uint32 // orders the subscriptions of a connection
	mode Mode

	mu     sync.Mutex
	size   int     // subscriptions in all groups
	groups []group // one for each variant that somebody has asked for
}

type group struct {
	variant Variant
	subs    []*subscription
}

// subscription is one stream of one connection. A connection can have 1,024 of
// them, so its size counts.
type subscription struct {
	conn    *Conn
	stream  *Stream
	index   uint32  // in its group, guarded by stream.mu
	variant Variant // written under conn.subMu and stream.mu
}

// Name returns the name that the stream was created with.
func (s *Stream) Name() string { return s.name }

// Publish sends one message to the subscribers of the stream. It calls encode
// once for each variant that has a subscriber, and sends nothing for a variant
// if encode returns nil. It never waits for a socket. encode must not use this
// stream.
func (s *Stream) Publish(encode func(Variant) *Frame) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, g := range s.groups {
		if len(g.subs) == 0 {
			continue
		}
		f := encode(g.variant)
		if f == nil {
			continue
		}
		for _, sub := range g.subs {
			sub.conn.push(f, sub)
		}
	}
}

// HasSubscribers reports whether anybody subscribes to the stream, so that a
// caller can leave out a value that nobody gets.
func (s *Stream) HasSubscribers() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.size > 0
}

// Close closes every connection that subscribes to the stream.
func (s *Stream) Close(code ws.StatusCode, reason string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, g := range s.groups {
		for _, sub := range g.subs {
			sub.conn.Close(code, reason)
		}
	}
}

func (s *Stream) add(sub *subscription, v Variant) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.joinLocked(sub, v)
	if s.size++; s.size == 1 {
		s.reg.activeStreams.Add(1)
	}
	s.reg.subscriptions.Add(1)
}

func (s *Stream) remove(sub *subscription) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.quitLocked(sub)
	if s.size--; s.size == 0 {
		s.reg.activeStreams.Add(-1)
	}
	s.reg.subscriptions.Add(-1)
}

// change moves the subscription to another variant. No message is lost or sent
// twice, because Publish needs the same lock.
func (s *Stream) change(sub *subscription, v Variant) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.quitLocked(sub)
	s.joinLocked(sub, v)
	sub.conn.detach(sub)
}

func (s *Stream) joinLocked(sub *subscription, v Variant) {
	g := s.groupLocked(v)
	sub.variant, sub.index = v, uint32(len(g.subs))
	g.subs = append(g.subs, sub)
}

func (s *Stream) quitLocked(sub *subscription) {
	g := s.groupLocked(sub.variant)
	last := len(g.subs) - 1
	moved := g.subs[last]
	g.subs[sub.index], moved.index = moved, sub.index
	g.subs[last] = nil
	g.subs = g.subs[:last]
}

func (s *Stream) groupLocked(v Variant) *group {
	for i := range s.groups {
		if s.groups[i].variant == v {
			return &s.groups[i]
		}
	}
	s.groups = append(s.groups, group{variant: v})
	return &s.groups[len(s.groups)-1]
}
